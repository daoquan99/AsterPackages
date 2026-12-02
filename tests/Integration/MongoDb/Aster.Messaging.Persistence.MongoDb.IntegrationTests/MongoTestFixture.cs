using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.ConformanceTests;
using Aster.Messaging.Persistence.MongoDb;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using MongoDB.Bson;
using MongoDB.Driver;
using MongoDB.Driver.Core.Events;
using Testcontainers.MongoDb;
using Xunit;

namespace Aster.Messaging.Persistence.MongoDb.IntegrationTests;

[CollectionDefinition("MongoDb")]
public sealed class MongoDbTestGroup : ICollectionFixture<MongoTestFixture>;

public sealed class MongoTestFixture : IAsyncLifetime
{
    // Includes exact §8 privacy sentinel so connection password, payload, header, and tenant leak checks share one token.
    public const string PasswordSentinel = "ASTER-SECRET-SENTINEL";

    // Pinned image tag matching tech-design-p10 §0.2 and Spike S5 (mongo:8.0 replica set 1 node).
    private readonly MongoDbContainer _replicaSetContainer = new MongoDbBuilder("mongo:8.0")
        .WithUsername("aster_user")
        .WithPassword(PasswordSentinel)
        .WithReplicaSet("rs0")
        .WithCreateParameterModifier(p =>
        {
            p.Cmd ??= new List<string>();
            p.Cmd.Add("--setParameter");
            p.Cmd.Add("enableTestCommands=1");
        })
        .Build();

    public string ConnectionString { get; private set; } = string.Empty;

    public async Task InitializeAsync()
    {
        await _replicaSetContainer.StartAsync().ConfigureAwait(false);
        ConnectionString = _replicaSetContainer.GetConnectionString();
    }

    public async Task DisposeAsync()
    {
        await _replicaSetContainer.DisposeAsync().ConfigureAwait(false);
    }

    public string CreateDatabaseName(string prefix = "aster_it_")
        => $"{prefix}{Guid.NewGuid().ToString("N")[..16]}";

    public IMongoClient CreateClient()
        => new MongoClient(ConnectionString);

    public IMongoClient CreateObservedClient(out ConcurrentQueue<BsonDocument> capturedCommands)
    {
        var queue = new ConcurrentQueue<BsonDocument>();
        var settings = MongoClientSettings.FromConnectionString(ConnectionString);
        settings.ClusterConfigurator = cb =>
        {
            cb.Subscribe<CommandStartedEvent>(e =>
            {
                // Clone RawBsonDocument synchronously inside callback before driver disposes the buffer (Spike S5).
                queue.Enqueue(BsonDocument.Parse(e.Command.ToJson()));
            });
        };
        capturedCommands = queue;
        return new MongoClient(settings);
    }

    public static MongoDbContainer CreateStandaloneContainer()
        => new MongoDbBuilder("mongo:8.0")
            .WithUsername("aster_user")
            .WithPassword(PasswordSentinel)
            .Build();

    public static async Task SeedOutboxAsync(
        IMongoClient client,
        string databaseName,
        string collectionPrefix,
        IReadOnlyList<OutboxSeed> seeds,
        CancellationToken cancellationToken = default)
    {
        if (seeds.Count == 0)
        {
            return;
        }

        var coll = client.GetDatabase(databaseName)
            .GetCollection<RawBsonDocument>(collectionPrefix + "outbox")
            .WithWriteConcern(WriteConcern.WMajority);

        var docs = new List<BsonDocument>(seeds.Count);
        foreach (var seed in seeds)
        {
            var headersDoc = new BsonDocument();
            if (!string.IsNullOrWhiteSpace(seed.HeadersJson) && seed.HeadersJson != "{}")
            {
                using var jdoc = JsonDocument.Parse(seed.HeadersJson);
                if (jdoc.RootElement.ValueKind == JsonValueKind.Object)
                {
                    foreach (var prop in jdoc.RootElement.EnumerateObject())
                    {
                        if (prop.Value.ValueKind == JsonValueKind.String)
                        {
                            headersDoc[prop.Name] = prop.Value.GetString()!;
                        }
                    }
                }
            }

            var envDoc = new BsonDocument
            {
                ["id"] = seed.MessageId,
                ["type"] = seed.MessageType,
                ["ver"] = seed.SchemaVersion,
                ["ct"] = seed.ContentType,
                ["created"] = new BsonDateTime(EnsureUtc(seed.CreatedAtUtc)),
                ["corr"] = seed.CorrelationId is null ? BsonNull.Value : (BsonValue)seed.CorrelationId,
                ["cause"] = seed.CausationId is null ? BsonNull.Value : (BsonValue)seed.CausationId,
                ["tp"] = seed.TraceParent is null ? BsonNull.Value : (BsonValue)seed.TraceParent,
                ["tenant"] = seed.TenantId is null ? BsonNull.Value : (BsonValue)seed.TenantId,
                ["pk"] = seed.PartitionKey is null ? BsonNull.Value : (BsonValue)seed.PartitionKey,
                ["h"] = headersDoc,
                ["body"] = new BsonBinaryData(Encoding.UTF8.GetBytes(seed.Payload), BsonBinarySubType.Binary)
            };

            docs.Add(new BsonDocument
            {
                ["_id"] = new BsonBinaryData(seed.DeliveryId, GuidRepresentation.Standard),
                ["outboxMessageId"] = new BsonBinaryData(seed.OutboxMessageId, GuidRepresentation.Standard),
                ["status"] = (int)seed.Status,
                ["transportName"] = seed.TransportName,
                ["destination"] = seed.Destination,
                ["routingKey"] = seed.RoutingKey is null ? BsonNull.Value : (BsonValue)seed.RoutingKey,
                ["attemptCount"] = seed.AttemptCount,
                ["nextAttemptAtUtc"] = new BsonDateTime(EnsureUtc(seed.NextAttemptAtUtc)),
                ["leaseToken"] = seed.LeaseToken is { } lt
                    ? new BsonBinaryData(lt, GuidRepresentation.Standard)
                    : BsonNull.Value,
                ["leaseUntilUtc"] = seed.LeaseUntilUtc is { } lu
                    ? new BsonDateTime(EnsureUtc(lu))
                    : BsonNull.Value,
                ["createdAtUtc"] = new BsonDateTime(EnsureUtc(seed.CreatedAtUtc)),
                ["publishedAtUtc"] = seed.PublishedAtUtc is { } pu
                    ? new BsonDateTime(EnsureUtc(pu))
                    : BsonNull.Value,
                ["deadLetteredAtUtc"] = seed.DeadLetteredAtUtc is { } du
                    ? new BsonDateTime(EnsureUtc(du))
                    : BsonNull.Value,
                ["lastError"] = seed.LastError is null ? BsonNull.Value : (BsonValue)seed.LastError,
                ["env"] = envDoc
            });
        }

        var rawDocs = docs.ConvertAll(static d => new RawBsonDocument(d.ToBson()));
        try
        {
            await coll.InsertManyAsync(rawDocs, cancellationToken: cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            foreach (var raw in rawDocs)
            {
                raw.Dispose();
            }
        }
    }

    public static async Task<DeliverySnapshot?> ReadDeliveryAsync(
        IMongoClient client,
        string databaseName,
        string collectionPrefix,
        Guid deliveryId,
        CancellationToken cancellationToken = default)
    {
        var coll = client.GetDatabase(databaseName)
            .GetCollection<BsonDocument>(collectionPrefix + "outbox")
            .WithReadConcern(ReadConcern.Majority)
            .WithReadPreference(ReadPreference.Primary);

        var doc = await coll.Find(new BsonDocument("_id", new BsonBinaryData(deliveryId, GuidRepresentation.Standard)))
            .FirstOrDefaultAsync(cancellationToken)
            .ConfigureAwait(false);

        if (doc is null)
        {
            return null;
        }

        return new DeliverySnapshot(
            Id: ReadGuid(doc["_id"]),
            OutboxMessageId: doc.TryGetValue("outboxMessageId", out var om) && !om.IsBsonNull ? ReadGuid(om) : Guid.Empty,
            Status: (OutboxDeliveryStatus)doc["status"].ToInt32(),
            AttemptCount: doc["attemptCount"].ToInt32(),
            NextAttemptAtUtc: DateTime.SpecifyKind(doc["nextAttemptAtUtc"].ToUniversalTime(), DateTimeKind.Utc),
            LeaseToken: doc.TryGetValue("leaseToken", out var lt) && !lt.IsBsonNull ? ReadGuid(lt) : null,
            LeaseUntilUtc: doc.TryGetValue("leaseUntilUtc", out var lu) && lu.IsValidDateTime
                ? DateTime.SpecifyKind(lu.ToUniversalTime(), DateTimeKind.Utc)
                : null,
            PublishedAtUtc: doc.TryGetValue("publishedAtUtc", out var pu) && pu.IsValidDateTime
                ? DateTime.SpecifyKind(pu.ToUniversalTime(), DateTimeKind.Utc)
                : null,
            DeadLetteredAtUtc: doc.TryGetValue("deadLetteredAtUtc", out var du) && du.IsValidDateTime
                ? DateTime.SpecifyKind(du.ToUniversalTime(), DateTimeKind.Utc)
                : null,
            LastError: doc.TryGetValue("lastError", out var le) && le.IsString ? le.AsString : null);
    }

    public static async Task AdvanceClockAsync(
        IMongoClient client,
        string databaseName,
        string collectionPrefix,
        TimeSpan delta,
        IReadOnlyCollection<Guid>? deliveryIds = null,
        CancellationToken cancellationToken = default)
    {
        if (delta == TimeSpan.Zero)
        {
            return;
        }

        long deltaMs = (long)Math.Round(delta.TotalMilliseconds);
        var outbox = client.GetDatabase(databaseName)
            .GetCollection<BsonDocument>(collectionPrefix + "outbox")
            .WithWriteConcern(WriteConcern.WMajority);

        var filter = deliveryIds is { Count: > 0 }
            ? Builders<BsonDocument>.Filter.In(
                "_id",
                deliveryIds.Select(id => (BsonValue)new BsonBinaryData(id, GuidRepresentation.Standard)))
            : Builders<BsonDocument>.Filter.Empty;

        var updateOutbox = new EmptyPipelineDefinition<BsonDocument>()
            .AppendStage<BsonDocument, BsonDocument, BsonDocument>(new BsonDocument("$set", new BsonDocument
            {
                ["createdAtUtc"] = SubtractDateIfPresent("createdAtUtc", deltaMs),
                ["nextAttemptAtUtc"] = SubtractDateIfPresent("nextAttemptAtUtc", deltaMs),
                ["leaseUntilUtc"] = SubtractDateIfPresent("leaseUntilUtc", deltaMs),
                ["publishedAtUtc"] = SubtractDateIfPresent("publishedAtUtc", deltaMs),
                ["deadLetteredAtUtc"] = SubtractDateIfPresent("deadLetteredAtUtc", deltaMs)
            }));

        await outbox.UpdateManyAsync(filter, updateOutbox, cancellationToken: cancellationToken).ConfigureAwait(false);
    }

    private static BsonDocument SubtractDateIfPresent(string fieldName, long deltaMs)
    {
        var fieldRef = "$" + fieldName;
        return new BsonDocument("$cond", new BsonDocument
        {
            ["if"] = new BsonDocument("$eq", new BsonArray { new BsonDocument("$type", fieldRef), "date" }),
            ["then"] = new BsonDocument("$dateSubtract", new BsonDocument
            {
                ["startDate"] = fieldRef,
                ["unit"] = "millisecond",
                ["amount"] = deltaMs
            }),
            ["else"] = fieldRef
        });
    }

    private static Guid ReadGuid(BsonValue val)
    {
        var bin = val.AsBsonBinaryData;
        return bin.SubType == BsonBinarySubType.UuidStandard
            ? bin.ToGuid(GuidRepresentation.Standard)
            : bin.ToGuid(GuidRepresentation.CSharpLegacy);
    }

    private static DateTime EnsureUtc(DateTime dt) =>
        dt.Kind == DateTimeKind.Utc ? dt : dt.ToUniversalTime();

    public ServiceProvider BuildServiceProvider(
        string databaseName,
        Action<AsterMongoMessagingOptions>? configureMongo = null,
        Action<IServiceCollection>? configureServices = null,
        IMongoClient? client = null,
        CapturingLoggerProvider? loggerProvider = null,
        Action<AsterMessagingBuilder>? configureMessaging = null)
    {
        var services = new ServiceCollection();
        services.AddLogging(b =>
        {
            b.SetMinimumLevel(LogLevel.Trace);
            if (loggerProvider is not null)
            {
                b.AddProvider(loggerProvider);
            }
        });

        services.AddSingleton(client ?? CreateClient());
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("inmemory");
            configureMessaging?.Invoke(m);
        });
        services.AddAsterMongoMessaging(o =>
        {
            o.DatabaseName = databaseName;
            o.DefaultTransport = "inmemory";
            configureMongo?.Invoke(o);
        });

        configureServices?.Invoke(services);
        return services.BuildServiceProvider();
    }

    public static async Task StartHostedServicesAsync(IServiceProvider services, CancellationToken ct = default)
    {
        foreach (var hosted in services.GetServices<IHostedService>())
        {
            await hosted.StartAsync(ct).ConfigureAwait(false);
        }
    }

    public static async Task StopHostedServicesAsync(IServiceProvider services, CancellationToken ct = default)
    {
        foreach (var hosted in services.GetServices<IHostedService>().Reverse())
        {
            await hosted.StopAsync(ct).ConfigureAwait(false);
        }
    }
}

public sealed class CapturingLoggerProvider : ILoggerProvider
{
    public ConcurrentQueue<CapturedLogEntry> Entries { get; } = new();

    public ILogger CreateLogger(string categoryName) => new CapturingLogger(categoryName, Entries);

    public void Dispose() { }

    private sealed class CapturingLogger(string category, ConcurrentQueue<CapturedLogEntry> entries) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull
        {
            entries.Enqueue(new CapturedLogEntry(
                category,
                LogLevel.Trace,
                new EventId(0, "Scope"),
                state?.ToString() ?? string.Empty,
                null));
            return null;
        }

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            entries.Enqueue(new CapturedLogEntry(
                category,
                logLevel,
                eventId,
                formatter(state, exception),
                exception?.ToString()));
        }
    }
}

public sealed record CapturedLogEntry(
    string Category,
    LogLevel Level,
    EventId EventId,
    string Message,
    string? ExceptionText);
