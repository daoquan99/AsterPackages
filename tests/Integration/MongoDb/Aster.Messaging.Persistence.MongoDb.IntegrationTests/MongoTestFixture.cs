using System.Collections.Concurrent;
using System.Diagnostics;
using Aster.Messaging;
using Aster.Messaging.Persistence.MongoDb;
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
public sealed class MongoDbCollection : ICollectionFixture<MongoTestFixture>;

public sealed class MongoTestFixture : IAsyncLifetime
{
    public const string PasswordSentinel = "M0ng0_S3nt1n3l_Secret!";

    private readonly MongoDbContainer _replicaSetContainer = new MongoDbBuilder("mongo:8.0")
        .WithUsername("aster_user")
        .WithPassword(PasswordSentinel)
        .WithReplicaSet("rs0")
        .Build();

    public string ConnectionString { get; private set; } = string.Empty;

    public async ValueTask InitializeAsync()
    {
        await _replicaSetContainer.StartAsync().ConfigureAwait(false);
        ConnectionString = _replicaSetContainer.GetConnectionString();
    }

    public async ValueTask DisposeAsync()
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

    public static async Task AdvanceClockAsync(IMongoClient client, string databaseName, string collectionPrefix, TimeSpan delta)
    {
        if (delta == TimeSpan.Zero)
        {
            return;
        }

        var db = client.GetDatabase(databaseName);
        long deltaMs = (long)Math.Round(delta.TotalMilliseconds);

        var outbox = db.GetCollection<BsonDocument>(collectionPrefix + "outbox_deliveries")
            .WithWriteConcern(WriteConcern.WMajority);

        var updateOutbox = new EmptyPipelineDefinition<BsonDocument>()
            .AppendStage<BsonDocument, BsonDocument, BsonDocument>(new BsonDocument("$set", new BsonDocument
            {
                ["createdAtUtc"] = SubtractDateIfPresent("createdAtUtc", deltaMs),
                ["nextAttemptAtUtc"] = SubtractDateIfPresent("nextAttemptAtUtc", deltaMs),
                ["leaseUntilUtc"] = SubtractDateIfPresent("leaseUntilUtc", deltaMs),
                ["publishedAtUtc"] = SubtractDateIfPresent("publishedAtUtc", deltaMs),
                ["deadLetteredAtUtc"] = SubtractDateIfPresent("deadLetteredAtUtc", deltaMs)
            }));

        await outbox.UpdateManyAsync(
            Builders<BsonDocument>.Filter.Empty,
            updateOutbox).ConfigureAwait(false);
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

    public ServiceProvider BuildServiceProvider(
        string databaseName,
        Action<AsterMongoMessagingOptions>? configureMongo = null,
        Action<IServiceCollection>? configureServices = null,
        IMongoClient? client = null,
        CapturingLoggerProvider? loggerProvider = null)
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
        services.AddAsterMessaging();
        services.AddAsterMongoMessaging(o =>
        {
            o.DatabaseName = databaseName;
            o.DefaultTransport = "inmemory";
            configureMongo?.Invoke(o);
        });

        configureServices?.Invoke(services);
        return services.BuildServiceProvider();
    }

    public static async Task StartHostedServicesAsync(IServiceProvider services, CancellationToken ct)
    {
        foreach (var hosted in services.GetServices<IHostedService>())
        {
            await hosted.StartAsync(ct).ConfigureAwait(false);
        }
    }

    public static async Task StopHostedServicesAsync(IServiceProvider services, CancellationToken ct)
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
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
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
