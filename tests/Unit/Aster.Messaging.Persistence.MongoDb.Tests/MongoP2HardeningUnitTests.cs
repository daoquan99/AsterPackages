using System.Collections.Concurrent;
using System.Reflection;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.MongoDb;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using MongoDB.Bson;
using MongoDB.Driver;
using Xunit;

namespace Aster.Messaging.Persistence.MongoDb.Tests;

public sealed class MongoP2HardeningUnitTests
{
    [Fact]
    public async Task Claim_NonUuidPoisonId_LogsRateLimitedWarning3613_WithoutLeakingIdOrPayload()
    {
        const string poisonSecretMarker = "poison-bin-id-secret-token";
        var poisonBinaryId = new BsonBinaryData(
            System.Text.Encoding.UTF8.GetBytes(poisonSecretMarker),
            BsonBinarySubType.Binary);
        const string validPayloadSecret = "secret-payload-body-xyz";

        var validId = Guid.NewGuid();
        var outboxMsgId = Guid.NewGuid();
        var nowUtc = new DateTime(2026, 12, 3, 12, 0, 0, DateTimeKind.Utc);
        var envDoc = MongoDocumentMapper.ToBsonEnvelope(new MessageEnvelope(
            MessageId: "msg-valid-1",
            MessageType: "orders.created.v1",
            SchemaVersion: 1,
            ContentType: "application/json",
            CreatedAtUtc: nowUtc,
            CorrelationId: null,
            CausationId: null,
            TraceParent: null,
            TenantId: null,
            PartitionKey: null,
            Headers: new Dictionary<string, string>(StringComparer.Ordinal),
            Body: System.Text.Encoding.UTF8.GetBytes(validPayloadSecret)));

        var poisonStep1 = new BsonDocument
        {
            ["_id"] = poisonBinaryId,
            ["nextAttemptAtUtc"] = nowUtc.AddSeconds(-5),
            ["createdAtUtc"] = nowUtc.AddSeconds(-5)
        };
        var validStep1 = new BsonDocument
        {
            ["_id"] = MongoDocumentMapper.GuidToBson(validId),
            ["nextAttemptAtUtc"] = nowUtc.AddSeconds(-4),
            ["createdAtUtc"] = nowUtc.AddSeconds(-4)
        };

        var fakeTime = new FakeTimeProvider(new DateTimeOffset(nowUtc));
        var logger = new CapturingLogger<MongoOutboxStore>();

        var fakeMongo = new FakeMongoState();
        fakeMongo.FindAsyncHandler = (filterDoc, _) =>
        {
            // Step 3 query filters on leaseToken; Step 1 query filters on status < Published.
            if (filterDoc.TryGetValue("leaseToken", out var leaseTokenVal))
            {
                return
                [
                    new BsonDocument
                    {
                        ["_id"] = MongoDocumentMapper.GuidToBson(validId),
                        ["outboxMessageId"] = MongoDocumentMapper.GuidToBson(outboxMsgId),
                        ["leaseToken"] = leaseTokenVal,
                        ["attemptCount"] = 1,
                        ["transportName"] = "inmemory",
                        ["destination"] = "publish:orders.created.v1/v1",
                        ["routingKey"] = BsonNull.Value,
                        ["env"] = envDoc
                    }
                ];
            }

            BsonDocument? idDoc = null;
            Assert.True(
                filterDoc.TryGetValue("_id", out var idFilter)
                && (idDoc = idFilter as BsonDocument) is not null
                && idDoc.TryGetValue("$type", out var typeVal)
                && typeVal == "binData",
                "Step 1 filter must restrict _id to $type: binData.");

            BsonArray? excluded = null;
            if (idDoc!.TryGetValue("$nin", out var ninVal) && ninVal is BsonArray arr)
            {
                excluded = arr;
            }

            var results = new List<BsonDocument>();
            foreach (var candidate in new[] { poisonStep1, validStep1 })
            {
                if (excluded is not null && excluded.Contains(candidate["_id"]))
                {
                    continue;
                }

                results.Add(candidate);
            }

            return results;
        };
        fakeMongo.UpdateManyAsyncHandler = _ => new UpdateResult.Acknowledged(1, 1, null);

        var client = fakeMongo.CreateClient();
        var options = Options.Create(new AsterMongoMessagingOptions
        {
            DatabaseName = "aster_p2b_unit",
            CollectionPrefix = "aster_",
            DefaultTransport = "inmemory"
        });
        var store = new MongoOutboxStore(client, options, fakeTime, logger, hooks: null);

        // Initial skip -> logs Warning 3613 once.
        var round1 = await store.Claim(10, TimeSpan.FromSeconds(30), ["inmemory"], CancellationToken.None);
        Assert.Single(round1);
        Assert.Equal(validId, round1[0].DeliveryId);

        var warnings = logger.Entries.Where(e => e.Level == LogLevel.Warning && e.EventId.Id == 3613).ToList();
        Assert.Single(warnings);
        Assert.Contains("aster_outbox", warnings[0].Message, StringComparison.Ordinal);
        Assert.Contains("Recorded 1 non-UUID", warnings[0].Message, StringComparison.Ordinal);
        Assert.DoesNotContain(poisonSecretMarker, warnings[0].Message, StringComparison.Ordinal);
        Assert.DoesNotContain(validPayloadSecret, warnings[0].Message, StringComparison.Ordinal);

        // Within 30s cooldown -> suppressed.
        fakeTime.Advance(TimeSpan.FromSeconds(10));
        await store.Claim(10, TimeSpan.FromSeconds(30), ["inmemory"], CancellationToken.None);
        warnings = logger.Entries.Where(e => e.Level == LogLevel.Warning && e.EventId.Id == 3613).ToList();
        Assert.Single(warnings);

        // Past 30s cooldown (10s + 25s = 35s) -> logs again with accumulated skip-event count (2).
        fakeTime.Advance(TimeSpan.FromSeconds(25));
        await store.Claim(10, TimeSpan.FromSeconds(30), ["inmemory"], CancellationToken.None);
        warnings = logger.Entries.Where(e => e.Level == LogLevel.Warning && e.EventId.Id == 3613).ToList();
        Assert.Equal(2, warnings.Count);
        Assert.Contains("aster_outbox", warnings[1].Message, StringComparison.Ordinal);
        Assert.Contains("Recorded 2 non-UUID", warnings[1].Message, StringComparison.Ordinal);
        Assert.DoesNotContain(poisonSecretMarker, warnings[1].Message, StringComparison.Ordinal);
        Assert.DoesNotContain(validPayloadSecret, warnings[1].Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Claim_300NonBinDataPoisonDocs_FilteredByStep1_DoesNotBlockValidClaim()
    {
        var nowUtc = new DateTime(2026, 12, 5, 0, 0, 0, DateTimeKind.Utc);
        var validIds = Enumerable.Range(0, 5).Select(_ => Guid.NewGuid()).ToArray();
        var envDoc = MongoDocumentMapper.ToBsonEnvelope(new MessageEnvelope(
            MessageId: "msg-valid-300",
            MessageType: "orders.created.v1",
            SchemaVersion: 1,
            ContentType: "application/json",
            CreatedAtUtc: nowUtc,
            CorrelationId: null,
            CausationId: null,
            TraceParent: null,
            TenantId: null,
            PartitionKey: null,
            Headers: new Dictionary<string, string>(StringComparer.Ordinal),
            Body: "{}"u8.ToArray()));

        var allDocs = new List<BsonDocument>(305);
        for (var i = 0; i < 300; i++)
        {
            allDocs.Add(new BsonDocument
            {
                ["_id"] = i % 2 == 0 ? (BsonValue)$"poison-str-{i}" : ObjectId.GenerateNewId(),
                ["nextAttemptAtUtc"] = nowUtc.AddMinutes(-10).AddMilliseconds(i),
                ["createdAtUtc"] = nowUtc.AddMinutes(-10).AddMilliseconds(i)
            });
        }

        for (var i = 0; i < validIds.Length; i++)
        {
            allDocs.Add(new BsonDocument
            {
                ["_id"] = MongoDocumentMapper.GuidToBson(validIds[i]),
                ["nextAttemptAtUtc"] = nowUtc.AddSeconds(-5 + i),
                ["createdAtUtc"] = nowUtc.AddSeconds(-5 + i)
            });
        }

        var fakeTime = new FakeTimeProvider(new DateTimeOffset(nowUtc));
        var logger = new CapturingLogger<MongoOutboxStore>();
        var fakeMongo = new FakeMongoState();
        fakeMongo.FindAsyncHandler = (filterDoc, _) =>
        {
            if (filterDoc.TryGetValue("leaseToken", out var leaseTokenVal))
            {
                return validIds.Select(id => new BsonDocument
                {
                    ["_id"] = MongoDocumentMapper.GuidToBson(id),
                    ["outboxMessageId"] = MongoDocumentMapper.GuidToBson(Guid.NewGuid()),
                    ["leaseToken"] = leaseTokenVal,
                    ["attemptCount"] = 1,
                    ["transportName"] = "inmemory",
                    ["destination"] = "publish:orders.created.v1/v1",
                    ["routingKey"] = BsonNull.Value,
                    ["env"] = envDoc
                }).ToList();
            }

            var requireBinData = filterDoc.TryGetValue("_id", out var idFilter)
                && idFilter is BsonDocument idDoc
                && idDoc.TryGetValue("$type", out var typeVal)
                && typeVal == "binData";

            BsonArray? excluded = null;
            if (idFilter is BsonDocument d && d.TryGetValue("$nin", out var ninVal) && ninVal is BsonArray arr)
            {
                excluded = arr;
            }

            return allDocs
                .Where(doc => !requireBinData || doc["_id"].BsonType == BsonType.Binary)
                .Where(doc => excluded is null || !excluded.Contains(doc["_id"]))
                .Take(10)
                .ToList();
        };
        fakeMongo.UpdateManyAsyncHandler = _ => new UpdateResult.Acknowledged(5, 5, null);

        var client = fakeMongo.CreateClient();
        var options = Options.Create(new AsterMongoMessagingOptions
        {
            DatabaseName = "aster_p2b_300_unit",
            CollectionPrefix = "aster_",
            DefaultTransport = "inmemory"
        });
        var store = new MongoOutboxStore(client, options, fakeTime, logger, hooks: null);

        var claimed = await store.Claim(10, TimeSpan.FromSeconds(30), ["inmemory"], CancellationToken.None);
        Assert.Equal(5, claimed.Count);
        Assert.Equal(validIds, claimed.Select(c => c.DeliveryId).ToArray());
        Assert.DoesNotContain(logger.Entries, e => e.EventId.Id == 3613);
    }

    [Fact]
    public void TryBsonToGuid_NonUuidBinarySubTypes_ReturnsFalseWithoutThrowing()
    {
        var generic16 = new BsonBinaryData(new byte[16], BsonBinarySubType.Binary);
        var generic4 = new BsonBinaryData([1, 2, 3, 4], BsonBinarySubType.Binary);
        var userDefined = new BsonBinaryData(new byte[16], BsonBinarySubType.UserDefined);

        Assert.False(MongoDocumentMapper.TryBsonToGuid(generic16, out var g1));
        Assert.Equal(Guid.Empty, g1);
        Assert.False(MongoDocumentMapper.TryBsonToGuid(generic4, out var g2));
        Assert.Equal(Guid.Empty, g2);
        Assert.False(MongoDocumentMapper.TryBsonToGuid(userDefined, out var g3));
        Assert.Equal(Guid.Empty, g3);
        Assert.False(MongoDocumentMapper.TryBsonToGuid(BsonNull.Value, out var g4));
        Assert.Equal(Guid.Empty, g4);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task StartupValidator_TtlIndexMismatch_CreateIndexesTrue_ThrowsAndLogs3609_WithoutCollMod(
        bool mismatchPartialFilter)
    {
        var fakeMongo = new FakeMongoState
        {
            CollectionNames = ["aster_outbox"]
        };

        var ttlIndexDoc = mismatchPartialFilter
            ? new BsonDocument
            {
                ["name"] = "ix_ttl_published",
                ["key"] = new BsonDocument("publishedAtUtc", 1),
                ["expireAfterSeconds"] = 3600L
            }
            : new BsonDocument
            {
                ["name"] = "ix_ttl_published",
                ["key"] = new BsonDocument("createdAtUtc", 1),
                ["partialFilterExpression"] = new BsonDocument("status", 2),
                ["expireAfterSeconds"] = 3600L
            };

        fakeMongo.IndexesByCollection["aster_outbox"] =
        [
            CreateExpectedClaimIndex(),
            new BsonDocument { ["name"] = "ix_msg", ["key"] = new BsonDocument("outboxMessageId", 1) },
            new BsonDocument { ["name"] = "ix_env_id", ["key"] = new BsonDocument("env.id", 1) },
            new BsonDocument { ["name"] = "ix_dlq", ["key"] = new BsonDocument { ["status"] = 1, ["deadLetteredAtUtc"] = 1 } },
            ttlIndexDoc
        ];

        var collModCalled = false;
        fakeMongo.RunCommandHandler = (dbName, cmd) =>
        {
            if (dbName == "admin" && cmd.Contains("hello"))
            {
                return new BsonDocument("setName", "rs0");
            }

            if (cmd.Contains("collMod"))
            {
                collModCalled = true;
            }

            return new BsonDocument("ok", 1);
        };

        var validatorLogger = new CapturingLogger<MongoMessagingStartupValidator>();
        using var sp = BuildValidatorServiceProvider(
            fakeMongo.CreateClient(),
            validatorLogger,
            o =>
            {
                o.DatabaseName = "aster_p2c_unit";
                o.CreateIndexes = true;
                o.PublishedOutboxRetention = TimeSpan.FromHours(2);
            });

        var validator = sp.GetServices<IHostedService>().OfType<MongoMessagingStartupValidator>().Single();
        var ex = await Assert.ThrowsAsync<MessagingConfigurationException>(() => validator.StartAsync(CancellationToken.None));

        Assert.Contains("ix_ttl_published", ex.Message, StringComparison.Ordinal);
        Assert.False(collModCalled);
        Assert.Contains(
            validatorLogger.Entries,
            e => e.Level == LogLevel.Error &&
                 e.EventId.Id == 3609 &&
                 e.Message.Contains("ix_ttl_published", StringComparison.Ordinal));
    }

    [Fact]
    public async Task StartupValidator_NonTtlSecondaryIndexMismatch_CreateIndexesTrue_LogsWarning3607AndDoesNotThrow()
    {
        var fakeMongo = new FakeMongoState
        {
            CollectionNames = ["aster_outbox"]
        };

        fakeMongo.IndexesByCollection["aster_outbox"] =
        [
            CreateExpectedClaimIndex(),
            new BsonDocument { ["name"] = "ix_msg", ["key"] = new BsonDocument("outboxMessageId", 1) },
            new BsonDocument { ["name"] = "ix_env_id", ["key"] = new BsonDocument("env.id", 1) },
            // Mismatched non-TTL secondary index ix_dlq.
            new BsonDocument { ["name"] = "ix_dlq", ["key"] = new BsonDocument("deadLetteredAtUtc", 1) }
        ];

        fakeMongo.RunCommandHandler = (dbName, cmd) =>
            dbName == "admin" && cmd.Contains("hello")
                ? new BsonDocument("setName", "rs0")
                : new BsonDocument("ok", 1);

        var validatorLogger = new CapturingLogger<MongoMessagingStartupValidator>();
        using var sp = BuildValidatorServiceProvider(
            fakeMongo.CreateClient(),
            validatorLogger,
            o =>
            {
                o.DatabaseName = "aster_p2c_sec_unit";
                o.CreateIndexes = true;
            });

        var validator = sp.GetServices<IHostedService>().OfType<MongoMessagingStartupValidator>().Single();
        await validator.StartAsync(CancellationToken.None);

        Assert.Contains(
            validatorLogger.Entries,
            e => e.Level == LogLevel.Warning &&
                 e.EventId.Id == 3607 &&
                 e.Message.Contains("ix_dlq", StringComparison.Ordinal));
        Assert.DoesNotContain(validatorLogger.Entries, e => e.Level == LogLevel.Error);
    }

    private static BsonDocument CreateExpectedClaimIndex()
        => new()
        {
            ["name"] = "ix_claim_v2",
            ["key"] = new BsonDocument
            {
                ["nextAttemptAtUtc"] = 1,
                ["createdAtUtc"] = 1,
                ["transportName"] = 1,
                ["_id"] = 1
            },
            ["partialFilterExpression"] = new BsonDocument("status", new BsonDocument("$lt", 2))
        };

    private static ServiceProvider BuildValidatorServiceProvider(
        IMongoClient client,
        ILogger<MongoMessagingStartupValidator> validatorLogger,
        Action<AsterMongoMessagingOptions> configure)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m => m.AddTransport<UnitDummyTransport>("inmemory"));
        services.AddSingleton(client);
        services.AddSingleton(validatorLogger);
        services.AddAsterMongoMessaging(configure);
        return services.BuildServiceProvider();
    }

    private sealed class CapturingLogger<T> : ILogger<T>
    {
        public ConcurrentQueue<CapturedEntry> Entries { get; } = new();

        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(
            LogLevel logLevel,
            EventId eventId,
            TState state,
            Exception? exception,
            Func<TState, Exception?, string> formatter)
        {
            Entries.Enqueue(new CapturedEntry(logLevel, eventId, formatter(state, exception)));
        }

        public sealed record CapturedEntry(LogLevel Level, EventId EventId, string Message);
    }

    private sealed class FakeMongoState
    {
        public List<string> CollectionNames { get; set; } = [];
        public Dictionary<string, List<BsonDocument>> IndexesByCollection { get; } = new(StringComparer.Ordinal);
        public Func<string, BsonDocument, BsonDocument>? RunCommandHandler { get; set; }
        public Func<BsonDocument, FindOptions<BsonDocument, BsonDocument>?, List<BsonDocument>>? FindAsyncHandler { get; set; }
        public Func<BsonDocument, UpdateResult>? UpdateManyAsyncHandler { get; set; }

        public IMongoClient CreateClient()
        {
            var proxy = DispatchProxy.Create<IMongoClient, ClientProxy>();
            ((ClientProxy)(object)proxy).State = this;
            return proxy;
        }

        internal IMongoDatabase CreateDatabase(string databaseName)
        {
            var proxy = DispatchProxy.Create<IMongoDatabase, DatabaseProxy>();
            var p = (DatabaseProxy)(object)proxy;
            p.State = this;
            p.DatabaseName = databaseName;
            return proxy;
        }

        internal IMongoCollection<BsonDocument> CreateCollection(string databaseName, string collectionName)
        {
            var proxy = DispatchProxy.Create<IMongoCollection<BsonDocument>, CollectionProxy>();
            var p = (CollectionProxy)(object)proxy;
            p.State = this;
            p.DatabaseName = databaseName;
            p.CollectionName = collectionName;
            return proxy;
        }

        internal IMongoIndexManager<BsonDocument> CreateIndexManager(string collectionName)
        {
            var proxy = DispatchProxy.Create<IMongoIndexManager<BsonDocument>, IndexManagerProxy>();
            var p = (IndexManagerProxy)(object)proxy;
            p.State = this;
            p.CollectionName = collectionName;
            return proxy;
        }

#pragma warning disable CA1852 // DispatchProxy requires non-sealed proxy base types.
        public class ClientProxy : DispatchProxy
        {
            public FakeMongoState State { get; set; } = null!;

            protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
            {
                ArgumentNullException.ThrowIfNull(targetMethod);
                return targetMethod.Name switch
                {
                    nameof(IMongoClient.GetDatabase) => State.CreateDatabase((string)args![0]!),
                    nameof(IMongoClient.StartSessionAsync) =>
                        Task.FromResult<IClientSessionHandle>(new StubClientSessionHandle((IMongoClient)(object)this, isInTransaction: false)),
                    _ => throw new NotSupportedException($"IMongoClient.{targetMethod.Name} is not stubbed.")
                };
            }
        }

        public class DatabaseProxy : DispatchProxy
        {
            public FakeMongoState State { get; set; } = null!;
            public string DatabaseName { get; set; } = string.Empty;

            protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
            {
                ArgumentNullException.ThrowIfNull(targetMethod);
                switch (targetMethod.Name)
                {
                    case nameof(IMongoDatabase.GetCollection):
                        return State.CreateCollection(DatabaseName, (string)args![0]!);

                    case nameof(IMongoDatabase.ListCollectionNamesAsync):
                        return Task.FromResult<IAsyncCursor<string>>(new SingleBatchCursor<string>(State.CollectionNames));

                    case nameof(IMongoDatabase.CreateCollectionAsync):
                        return Task.CompletedTask;

                    case nameof(IMongoDatabase.RunCommandAsync):
                        var cmdArg = args![0];
                        var cmdDoc = cmdArg switch
                        {
                            BsonDocumentCommand<BsonDocument> bdc => bdc.Document,
                            _ => new BsonDocument()
                        };
                        var result = State.RunCommandHandler?.Invoke(DatabaseName, cmdDoc) ?? new BsonDocument("ok", 1);
                        return Task.FromResult(result);

                    default:
                        throw new NotSupportedException($"IMongoDatabase.{targetMethod.Name} is not stubbed.");
                }
            }
        }

        public class CollectionProxy : DispatchProxy
        {
            public FakeMongoState State { get; set; } = null!;
            public string DatabaseName { get; set; } = string.Empty;
            public string CollectionName { get; set; } = string.Empty;

            protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
            {
                ArgumentNullException.ThrowIfNull(targetMethod);
                switch (targetMethod.Name)
                {
                    case "get_" + nameof(IMongoCollection<BsonDocument>.CollectionNamespace):
                        return new CollectionNamespace(DatabaseName, CollectionName);

                    case "get_" + nameof(IMongoCollection<BsonDocument>.Indexes):
                        return State.CreateIndexManager(CollectionName);

                    case nameof(IMongoCollection<BsonDocument>.WithReadConcern):
                    case nameof(IMongoCollection<BsonDocument>.WithWriteConcern):
                    case nameof(IMongoCollection<BsonDocument>.WithReadPreference):
                        return (IMongoCollection<BsonDocument>)(object)this;

                    case nameof(IMongoCollection<BsonDocument>.FindAsync):
                    {
                        var filterIndex = args![0] is IClientSessionHandle ? 1 : 0;
                        var filter = args[filterIndex] as FilterDefinition<BsonDocument>;
                        var findOpts = args[filterIndex + 1] as FindOptions<BsonDocument, BsonDocument>;
                        var filterDoc = RenderFilter(filter);
                        var docs = State.FindAsyncHandler?.Invoke(filterDoc, findOpts) ?? [];
                        return Task.FromResult<IAsyncCursor<BsonDocument>>(new SingleBatchCursor<BsonDocument>(docs));
                    }

                    case nameof(IMongoCollection<BsonDocument>.UpdateManyAsync):
                    {
                        var filterIndex = args![0] is IClientSessionHandle ? 1 : 0;
                        var filter = args[filterIndex] as FilterDefinition<BsonDocument>;
                        var filterDoc = RenderFilter(filter);
                        var res = State.UpdateManyAsyncHandler?.Invoke(filterDoc) ?? new UpdateResult.Acknowledged(0, 0, null);
                        return Task.FromResult(res);
                    }

                    default:
                        throw new NotSupportedException($"IMongoCollection.{targetMethod.Name} is not stubbed.");
                }
            }

            private static BsonDocument RenderFilter(FilterDefinition<BsonDocument>? filter)
                => filter switch
                {
                    BsonDocumentFilterDefinition<BsonDocument> bdf => bdf.Document,
                    _ => new BsonDocument()
                };
        }

        public class IndexManagerProxy : DispatchProxy
        {
            public FakeMongoState State { get; set; } = null!;
            public string CollectionName { get; set; } = string.Empty;

            protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
            {
                ArgumentNullException.ThrowIfNull(targetMethod);
                switch (targetMethod.Name)
                {
                    case nameof(IMongoIndexManager<BsonDocument>.ListAsync):
                    {
                        var list = State.IndexesByCollection.TryGetValue(CollectionName, out var docs)
                            ? docs
                            : [];
                        return Task.FromResult<IAsyncCursor<BsonDocument>>(new SingleBatchCursor<BsonDocument>(list));
                    }

                    case nameof(IMongoIndexManager<BsonDocument>.CreateOneAsync):
                    {
                        var model = (CreateIndexModel<BsonDocument>)args![0]!;
                        return Task.FromResult(model.Options?.Name ?? "idx");
                    }

                    case nameof(IMongoIndexManager<BsonDocument>.DropOneAsync):
                        return Task.CompletedTask;

                    default:
                        throw new NotSupportedException($"IMongoIndexManager.{targetMethod.Name} is not stubbed.");
                }
            }
        }
#pragma warning restore CA1852
    }

    private sealed class SingleBatchCursor<T>(IReadOnlyList<T> items) : IAsyncCursor<T>
    {
        private int _state;

        public IEnumerable<T> Current => _state == 1 ? items : [];

        public bool MoveNext(CancellationToken cancellationToken = default)
        {
            if (_state != 0)
            {
                _state = 2;
                return false;
            }

            _state = 1;
            return items.Count > 0;
        }

        public Task<bool> MoveNextAsync(CancellationToken cancellationToken = default)
            => Task.FromResult(MoveNext(cancellationToken));

        public void Dispose() { }
    }
}
