using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.MongoDb;
using Aster.Messaging.Sagas;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using MongoDB.Bson;
using MongoDB.Driver;
using Xunit;

namespace Aster.Messaging.Persistence.MongoDb.IntegrationTests;

[Collection("MongoDb")]
public sealed class MongoIntegrationTests(MongoTestFixture fixture)
{
    [Fact]
    public async Task Startup_Standalone_FailsFast()
    {
        await using var standalone = MongoTestFixture.CreateStandaloneContainer();
        await standalone.StartAsync(TestContext.Current.CancellationToken);

        var connStr = standalone.GetConnectionString();
        var logs = new CapturingLoggerProvider();
        using var client = new MongoClient(connStr);
        using var sp = fixture.BuildServiceProvider(
            fixture.CreateDatabaseName("aster_standalone_"),
            client: client,
            loggerProvider: logs);

        var validator = sp.GetServices<IHostedService>().OfType<MongoMessagingStartupValidator>().Single();

        var ex = await Assert.ThrowsAsync<MessagingConfigurationException>(() =>
            validator.StartAsync(TestContext.Current.CancellationToken));

        Assert.Contains(logs.Entries, e => e.Level == LogLevel.Error && e.EventId.Id == 3601);
        Assert.DoesNotContain(MongoTestFixture.PasswordSentinel, ex.ToString(), StringComparison.Ordinal);
        Assert.All(logs.Entries, e =>
        {
            Assert.DoesNotContain(MongoTestFixture.PasswordSentinel, e.Message, StringComparison.Ordinal);
            if (e.ExceptionText is not null)
            {
                Assert.DoesNotContain(MongoTestFixture.PasswordSentinel, e.ExceptionText, StringComparison.Ordinal);
            }
        });
    }

    [Fact]
    public async Task Enqueue_AbortedTransaction_NoOutboxDocument()
    {
        var dbName = fixture.CreateDatabaseName();
        using var client = fixture.CreateClient();
        using var sp = fixture.BuildServiceProvider(dbName, client: client);
        await MongoTestFixture.StartHostedServicesAsync(sp, TestContext.Current.CancellationToken);

        var db = client.GetDatabase(dbName);
        var biz = db.GetCollection<BsonDocument>("orders");
        var outbox = db.GetCollection<BsonDocument>("aster_outbox_deliveries");

        using (var scope = sp.CreateScope())
        {
            var publisher = scope.ServiceProvider.GetRequiredService<IMongoOutboxPublisher>();
            using var session = await client.StartSessionAsync(cancellationToken: TestContext.Current.CancellationToken);
            session.StartTransaction();

            await biz.InsertOneAsync(session, new BsonDocument("_id", "order-abort-1"), cancellationToken: TestContext.Current.CancellationToken);
            await publisher.EnqueueAsync(session, new ItOrderCreated("order-abort-1"), cancellationToken: TestContext.Current.CancellationToken);

            await session.AbortTransactionAsync(TestContext.Current.CancellationToken);
        }

        Assert.Equal(0, await biz.CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty, cancellationToken: TestContext.Current.CancellationToken));
        Assert.Equal(0, await outbox.CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty, cancellationToken: TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task Enqueue_Committed_AtomicWithBusinessDocument()
    {
        var dbName = fixture.CreateDatabaseName();
        using var client = fixture.CreateClient();
        using var sp = fixture.BuildServiceProvider(dbName, client: client);
        await MongoTestFixture.StartHostedServicesAsync(sp, TestContext.Current.CancellationToken);

        var db = client.GetDatabase(dbName);
        var biz = db.GetCollection<BsonDocument>("orders");
        var outbox = db.GetCollection<BsonDocument>("aster_outbox_deliveries");

        using (var scope = sp.CreateScope())
        {
            var publisher = scope.ServiceProvider.GetRequiredService<IMongoOutboxPublisher>();
            using var session = await client.StartSessionAsync(cancellationToken: TestContext.Current.CancellationToken);
            session.StartTransaction();

            await biz.InsertOneAsync(session, new BsonDocument("_id", "order-commit-1"), cancellationToken: TestContext.Current.CancellationToken);
            await publisher.EnqueueAsync(session, new ItOrderCreated("order-commit-1"), cancellationToken: TestContext.Current.CancellationToken);

            await session.CommitTransactionAsync(TestContext.Current.CancellationToken);
        }

        Assert.Equal(1, await biz.CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty, cancellationToken: TestContext.Current.CancellationToken));
        var doc = await outbox.Find(FilterDefinition<BsonDocument>.Empty).SingleAsync(TestContext.Current.CancellationToken);
        Assert.Equal(0, doc["status"].AsInt32);
        Assert.Equal("inmemory", doc["transportName"].AsString);
        Assert.Equal(BsonBinarySubType.UuidStandard, doc["_id"].AsBsonBinaryData.SubType);
        Assert.Equal(BsonType.DateTime, doc["createdAtUtc"].BsonType);
        Assert.Equal(BsonType.DateTime, doc["nextAttemptAtUtc"].BsonType);
    }

    [Fact]
    public async Task Claim_TwoDispatchers_NoDoubleClaim_SharedTokenPerBatch()
    {
        var dbName = fixture.CreateDatabaseName();
        using var client = fixture.CreateClient();
        using var sp = fixture.BuildServiceProvider(dbName, client: client);
        await MongoTestFixture.StartHostedServicesAsync(sp, TestContext.Current.CancellationToken);

        using (var scope = sp.CreateScope())
        {
            var publisher = scope.ServiceProvider.GetRequiredService<IMongoOutboxPublisher>();
            using var session = await client.StartSessionAsync(cancellationToken: TestContext.Current.CancellationToken);
            session.StartTransaction();
            for (var i = 0; i < 20; i++)
            {
                await publisher.EnqueueAsync(session, new ItOrderCreated($"batch-{i}"), cancellationToken: TestContext.Current.CancellationToken);
            }
            await session.CommitTransactionAsync(TestContext.Current.CancellationToken);
        }

        var store = sp.GetRequiredService<IOutboxStore>();
        var claimedByWorker1 = new ConcurrentBag<IReadOnlyList<ClaimedOutboxDelivery>>();
        var claimedByWorker2 = new ConcurrentBag<IReadOnlyList<ClaimedOutboxDelivery>>();
        var startGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        async Task DrainAsync(ConcurrentBag<IReadOnlyList<ClaimedOutboxDelivery>> sink)
        {
            await startGate.Task;
            while (true)
            {
                var batch = await store.Claim(5, TimeSpan.FromSeconds(30), ["inmemory"], TestContext.Current.CancellationToken);
                if (batch.Count == 0)
                {
                    break;
                }
                Assert.Single(batch.Select(d => d.LeaseToken).Distinct());
                sink.Add(batch);
            }
        }

        var t1 = DrainAsync(claimedByWorker1);
        var t2 = DrainAsync(claimedByWorker2);
        startGate.SetResult();
        await Task.WhenAll(t1, t2);

        var allClaimed = claimedByWorker1.SelectMany(b => b).Concat(claimedByWorker2.SelectMany(b => b)).ToList();
        Assert.Equal(20, allClaimed.Count);
        Assert.Equal(20, allClaimed.Select(c => c.DeliveryId).Distinct().Count());
    }

    [Fact]
    public async Task Claim_Contention_UpToThreeRounds()
    {
        var dbName = fixture.CreateDatabaseName();
        using var client = fixture.CreateClient();
        var hooks = new MongoTestHooks();
        using var sp = fixture.BuildServiceProvider(
            dbName,
            configureServices: s => s.AddSingleton(hooks),
            client: client);
        await MongoTestFixture.StartHostedServicesAsync(sp, TestContext.Current.CancellationToken);

        using (var scope = sp.CreateScope())
        {
            var publisher = scope.ServiceProvider.GetRequiredService<IMongoOutboxPublisher>();
            using var session = await client.StartSessionAsync(cancellationToken: TestContext.Current.CancellationToken);
            session.StartTransaction();
            for (var i = 0; i < 6; i++)
            {
                await publisher.EnqueueAsync(session, new ItOrderCreated($"round-{i}"), cancellationToken: TestContext.Current.CancellationToken);
            }
            await session.CommitTransactionAsync(TestContext.Current.CancellationToken);
        }

        var roundsSeen = new List<int>();
        var outbox = client.GetDatabase(dbName).GetCollection<BsonDocument>("aster_outbox_deliveries")
            .WithWriteConcern(WriteConcern.WMajority);
        var thiefToken = new BsonBinaryData(Guid.NewGuid(), GuidRepresentation.Standard);

        hooks.OnClaimRound = round =>
        {
            roundsSeen.Add(round);
            if (round is 1 or 2)
            {
                // Synchronously steal the next 2 pending docs so worker's Step 2 updateMany loses them and loops up to round 3.
                for (var k = 0; k < 2; k++)
                {
                    outbox.FindOneAndUpdate(
                        Builders<BsonDocument>.Filter.Eq("status", 0),
                        Builders<BsonDocument>.Update
                            .Set("status", 1)
                            .Set("leaseToken", thiefToken));
                }
            }
        };

        var store = sp.GetRequiredService<IOutboxStore>();
        var claimed = await store.Claim(2, TimeSpan.FromSeconds(30), ["inmemory"], TestContext.Current.CancellationToken);

        Assert.Equal([1, 2, 3], roundsSeen);
        Assert.Equal(2, claimed.Count);

        // Now all remaining docs are claimed -> another contended claim with 0 winners must stop at <= 3 rounds cleanly.
        roundsSeen.Clear();
        var noneLeft = await store.Claim(2, TimeSpan.FromSeconds(30), ["inmemory"], TestContext.Current.CancellationToken);
        Assert.Empty(noneLeft);
        Assert.True(roundsSeen.Count <= 3);
    }

    [Fact]
    public async Task Inbox_Duplicate11000_Suppressed()
    {
        var dbName = fixture.CreateDatabaseName();
        var logs = new CapturingLoggerProvider();
        var counter = new AtomicCounter();
        using var client = fixture.CreateClient();
        using var sp = fixture.BuildServiceProvider(
            dbName,
            configureServices: s =>
            {
                s.AddSingleton(counter);
                s.AddAsterMongoInbox(o =>
                {
                    o.DuplicateCheck = InboxDuplicateCheck.InsertFirst;
                    o.Consumers.Add(typeof(CountingOrderConsumer));
                });
            },
            client: client,
            loggerProvider: logs);
        await MongoTestFixture.StartHostedServicesAsync(sp, TestContext.Current.CancellationToken);

        var env = CreateEnvelope("dup-msg-1", new ItOrderCreated("ord-dup"));

        await InvokeInboxMiddlewareAsync(sp, typeof(CountingOrderConsumer), env, TestContext.Current.CancellationToken);
        await InvokeInboxMiddlewareAsync(sp, typeof(CountingOrderConsumer), env, TestContext.Current.CancellationToken);

        Assert.Equal(1, counter.Value);
        Assert.Contains(logs.Entries, e => e.Level == LogLevel.Debug && e.EventId.Id == 3610);
        var inboxCount = await client.GetDatabase(dbName).GetCollection<BsonDocument>("aster_inbox")
            .CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty, cancellationToken: TestContext.Current.CancellationToken);
        Assert.Equal(1, inboxCount);
    }

    [Fact]
    public async Task Inbox_ConsumerThrows_Aborted_NoInboxDocument()
    {
        var dbName = fixture.CreateDatabaseName();
        using var client = fixture.CreateClient();
        using var sp = fixture.BuildServiceProvider(
            dbName,
            configureServices: s =>
            {
                s.AddAsterMongoInbox(o => o.Consumers.Add(typeof(ThrowingOrderConsumer)));
            },
            client: client);
        await MongoTestFixture.StartHostedServicesAsync(sp, TestContext.Current.CancellationToken);

        var env = CreateEnvelope("abort-msg-1", new ItOrderCreated("ord-throw"));

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            InvokeInboxMiddlewareAsync(sp, typeof(ThrowingOrderConsumer), env, TestContext.Current.CancellationToken));

        var db = client.GetDatabase(dbName);
        Assert.Equal(0, await db.GetCollection<BsonDocument>("aster_inbox").CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty, cancellationToken: TestContext.Current.CancellationToken));
        Assert.Equal(0, await db.GetCollection<BsonDocument>("biz_throws").CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty, cancellationToken: TestContext.Current.CancellationToken));
        Assert.Equal(0, await db.GetCollection<BsonDocument>("aster_outbox_deliveries").CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty, cancellationToken: TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task Inbox_CheckFirst_Mongo_UsesMajorityPrimary()
    {
        var dbName = fixture.CreateDatabaseName();
        using var observedClient = fixture.CreateObservedClient(out var commands);
        var counter = new AtomicCounter();
        using var sp = fixture.BuildServiceProvider(
            dbName,
            configureServices: s =>
            {
                s.AddSingleton(counter);
                s.AddAsterMongoInbox(o =>
                {
                    o.DuplicateCheck = InboxDuplicateCheck.CheckFirst;
                    o.Consumers.Add(typeof(CountingOrderConsumer));
                });
            },
            client: observedClient);
        await MongoTestFixture.StartHostedServicesAsync(sp, TestContext.Current.CancellationToken);

        while (commands.TryDequeue(out _)) { }

        var env = CreateEnvelope("cf-msg-1", new ItOrderCreated("ord-cf"));
        await InvokeInboxMiddlewareAsync(sp, typeof(CountingOrderConsumer), env, TestContext.Current.CancellationToken);
        await InvokeInboxMiddlewareAsync(sp, typeof(CountingOrderConsumer), env, TestContext.Current.CancellationToken);

        Assert.Equal(1, counter.Value);

        var inboxFinds = commands
            .Where(c => c.TryGetValue("find", out var coll) && coll.AsString == "aster_inbox")
            .ToList();

        Assert.True(inboxFinds.Count >= 2);
        Assert.All(inboxFinds, cmd =>
        {
            Assert.True(cmd.TryGetValue("readConcern", out var rc));
            Assert.Equal("majority", rc.AsBsonDocument["level"].AsString);
            if (cmd.TryGetValue("$readPreference", out var rp))
            {
                Assert.Equal("primary", rp.AsBsonDocument["mode"].AsString);
            }
        });
    }

    [Fact]
    public async Task Inbox_CheckFirst_Mongo_RaceBothPass_InsertDecides()
    {
        var dbName = fixture.CreateDatabaseName();
        var counter = new AtomicCounter();
        var hooks = new MongoTestHooks();
        var enteredCommit = 0;
        var bothReadyForInsertOrCommit = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        hooks.BeforeCommit = async () =>
        {
            if (Interlocked.Increment(ref enteredCommit) == 2)
            {
                bothReadyForInsertOrCommit.TrySetResult();
            }
            await bothReadyForInsertOrCommit.Task.ConfigureAwait(false);
        };

        using var client = fixture.CreateClient();
        using var sp = fixture.BuildServiceProvider(
            dbName,
            configureServices: s =>
            {
                s.AddSingleton(counter);
                s.AddSingleton(hooks);
                s.AddAsterMongoInbox(o =>
                {
                    o.DuplicateCheck = InboxDuplicateCheck.CheckFirst;
                    o.Consumers.Add(typeof(CountingOrderConsumer));
                });
            },
            client: client);
        await MongoTestFixture.StartHostedServicesAsync(sp, TestContext.Current.CancellationToken);

        var env = CreateEnvelope("race-msg-1", new ItOrderCreated("ord-race"));

        // Note: on WiredTiger, if both insert the same _id concurrently inside transactions, the loser either hits 11000
        // (immediately suppressed) or 112 WriteConflict (classified Transient -> runtime retries, then hits CheckFirst/11000).
        async Task RunWithTransientRetryAsync()
        {
            for (var attempt = 0; attempt < 5; attempt++)
            {
                try
                {
                    await InvokeInboxMiddlewareAsync(sp, typeof(CountingOrderConsumer), env, TestContext.Current.CancellationToken);
                    return;
                }
                catch (MongoException ex) when (ex.HasErrorLabel("TransientTransactionError"))
                {
                    bothReadyForInsertOrCommit.TrySetResult();
                }
            }
        }

        // Release any waiting hook after short fail-safe if one loser throws before BeforeCommit
        _ = Task.Run(async () =>
        {
            await Task.Delay(500);
            bothReadyForInsertOrCommit.TrySetResult();
        }, TestContext.Current.CancellationToken);

        await Task.WhenAll(RunWithTransientRetryAsync(), RunWithTransientRetryAsync());

        Assert.Equal(1, counter.Value);
        Assert.Equal(1, await client.GetDatabase(dbName).GetCollection<BsonDocument>("aster_inbox")
            .CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty, cancellationToken: TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task Inbox_CommitUnknownResult_Retried()
    {
        var dbName = fixture.CreateDatabaseName();
        var logs = new CapturingLoggerProvider();
        var counter = new AtomicCounter();
        using var client = fixture.CreateClient();
        using var sp = fixture.BuildServiceProvider(
            dbName,
            configureServices: s =>
            {
                s.AddSingleton(counter);
                s.AddAsterMongoInbox(o => o.Consumers.Add(typeof(CountingOrderConsumer)));
            },
            client: client,
            loggerProvider: logs);
        await MongoTestFixture.StartHostedServicesAsync(sp, TestContext.Current.CancellationToken);

        var adminDb = client.GetDatabase("admin");
        var enableFailPoint = new BsonDocument
        {
            ["configureFailPoint"] = "failCommand",
            ["mode"] = new BsonDocument("times", 2),
            ["data"] = new BsonDocument
            {
                ["failCommands"] = new BsonArray { "commitTransaction" },
                ["errorCode"] = 91,
                ["errorLabels"] = new BsonArray { "UnknownTransactionCommitResult" }
            }
        };

        await adminDb.RunCommandAsync<BsonDocument>(enableFailPoint, cancellationToken: TestContext.Current.CancellationToken);
        try
        {
            var env = CreateEnvelope("commit-retry-1", new ItOrderCreated("ord-commit-retry"));
            await InvokeInboxMiddlewareAsync(sp, typeof(CountingOrderConsumer), env, TestContext.Current.CancellationToken);
        }
        finally
        {
            await adminDb.RunCommandAsync<BsonDocument>(
                new BsonDocument { ["configureFailPoint"] = "failCommand", ["mode"] = "off" },
                cancellationToken: CancellationToken.None);
        }

        Assert.Equal(1, counter.Value);
        Assert.Equal(2, logs.Entries.Count(e => e.Level == LogLevel.Warning && e.EventId.Id == 3611));
        Assert.Equal(1, await client.GetDatabase(dbName).GetCollection<BsonDocument>("aster_inbox")
            .CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty, cancellationToken: TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task Saga_SameTransactionAsInbox()
    {
        var dbName = fixture.CreateDatabaseName();
        using var client = fixture.CreateClient();
        var hooks = new MongoTestHooks();
        var db = client.GetDatabase(dbName);
        var sawUncommittedBeforeCommit = false;

        hooks.BeforeCommit = async () =>
        {
            var countOutsideTx = await db.GetCollection<BsonDocument>("aster_sagas")
                .CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty, cancellationToken: CancellationToken.None);
            sawUncommittedBeforeCommit = countOutsideTx > 0;
        };

        using var sp = fixture.BuildServiceProvider(
            dbName,
            configureServices: s =>
            {
                s.AddSingleton(hooks);
                s.AddAsterMongoInbox(o => o.Consumers.Add(typeof(SagaMutatingConsumer)));
                s.AddAsterMongoSagaStore(o => o.Sagas.Add(typeof(ItSagaState)));
            },
            client: client);
        await MongoTestFixture.StartHostedServicesAsync(sp, TestContext.Current.CancellationToken);

        var okEnv = CreateEnvelope("saga-tx-ok", new ItOrderCreated("saga-corr-1"));
        await InvokeInboxMiddlewareAsync(sp, typeof(SagaMutatingConsumer), okEnv, TestContext.Current.CancellationToken);

        Assert.False(sawUncommittedBeforeCommit);
        Assert.Equal(1, await db.GetCollection<BsonDocument>("aster_sagas").CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty, cancellationToken: TestContext.Current.CancellationToken));

        var failEnv = CreateEnvelope("saga-tx-abort", new ItOrderCreated("ABORT"));
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            InvokeInboxMiddlewareAsync(sp, typeof(SagaMutatingConsumer), failEnv, TestContext.Current.CancellationToken));

        // Second saga "ABORT" must have rolled back with the inbox transaction.
        Assert.Equal(1, await db.GetCollection<BsonDocument>("aster_sagas").CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty, cancellationToken: TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task Saga_VersionConflict_ConcurrencyException()
    {
        var dbName = fixture.CreateDatabaseName();
        using var client = fixture.CreateClient();
        using var sp = fixture.BuildServiceProvider(
            dbName,
            configureServices: s => s.AddAsterMongoSagaStore(o => o.Sagas.Add(typeof(ItSagaState))),
            client: client);
        await MongoTestFixture.StartHostedServicesAsync(sp, TestContext.Current.CancellationToken);

        using var scope1 = sp.CreateScope();
        using var scope2 = sp.CreateScope();
        var store1 = scope1.ServiceProvider.GetRequiredService<ISagaStore>();
        var store2 = scope2.ServiceProvider.GetRequiredService<ISagaStore>();

        var initial = new SagaInstance<ItSagaState>
        {
            CorrelationKey = "corr-conflict",
            Data = new ItSagaState { Step = "init" }
        };
        await store1.Insert(initial, TestContext.Current.CancellationToken);

        // Duplicate insert must throw SagaConcurrencyException
        await Assert.ThrowsAsync<SagaConcurrencyException>(() =>
            store2.Insert(new SagaInstance<ItSagaState>
            {
                CorrelationKey = "corr-conflict",
                Data = new ItSagaState { Step = "dup" }
            }, TestContext.Current.CancellationToken));

        var copy1 = await store1.Load<ItSagaState>("corr-conflict", "t1", TestContext.Current.CancellationToken);
        var copy2 = await store2.Load<ItSagaState>("corr-conflict", "t1", TestContext.Current.CancellationToken);
        Assert.NotNull(copy1);
        Assert.NotNull(copy2);

        copy1.Data.Step = "winner";
        await store1.Update(copy1, TestContext.Current.CancellationToken);

        copy2.Data.Step = "stale";
        await Assert.ThrowsAsync<SagaConcurrencyException>(() =>
            store2.Update(copy2, TestContext.Current.CancellationToken));
    }

    [Fact]
    public async Task Ttl_PartialPublishedOnly_IndexSpec()
    {
        var dbName = fixture.CreateDatabaseName();
        using var client = fixture.CreateClient();
        using var sp = fixture.BuildServiceProvider(
            dbName,
            configureMongo: o =>
            {
                o.PublishedOutboxRetention = TimeSpan.FromHours(2);
                o.ProcessedInboxRetention = TimeSpan.FromHours(4);
                o.CompletedSagaRetention = TimeSpan.FromHours(6);
                o.ReplayHorizon = TimeSpan.FromHours(1);
            },
            client: client);
        await MongoTestFixture.StartHostedServicesAsync(sp, TestContext.Current.CancellationToken);

        var db = client.GetDatabase(dbName);
        var outboxIndexes = await (await db.GetCollection<BsonDocument>("aster_outbox_deliveries").Indexes.ListAsync(TestContext.Current.CancellationToken))
            .ToListAsync(TestContext.Current.CancellationToken);

        var ttlOutbox = outboxIndexes.Single(i => i["name"] == "ix_ttl_published");
        Assert.Equal(7200L, ttlOutbox["expireAfterSeconds"].ToInt64());
        Assert.Equal(1, ttlOutbox["key"].AsBsonDocument["publishedAtUtc"].AsInt32);
        Assert.Equal(2, ttlOutbox["partialFilterExpression"].AsBsonDocument["status"].AsInt32);

        var inboxIndexes = await (await db.GetCollection<BsonDocument>("aster_inbox").Indexes.ListAsync(TestContext.Current.CancellationToken))
            .ToListAsync(TestContext.Current.CancellationToken);
        var ttlInbox = inboxIndexes.Single(i => i["name"] == "ix_ttl_inbox");
        Assert.Equal(14400L, ttlInbox["expireAfterSeconds"].ToInt64());
        Assert.Equal(1, ttlInbox["key"].AsBsonDocument["processedAtUtc"].AsInt32);

        var sagaIndexes = await (await db.GetCollection<BsonDocument>("aster_sagas").Indexes.ListAsync(TestContext.Current.CancellationToken))
            .ToListAsync(TestContext.Current.CancellationToken);
        var ttlSaga = sagaIndexes.Single(i => i["name"] == "ix_ttl_sagas");
        Assert.Equal(21600L, ttlSaga["expireAfterSeconds"].ToInt64());
        Assert.Equal(1, ttlSaga["key"].AsBsonDocument["completedAtUtc"].AsInt32);
    }

    [Fact]
    public async Task Ttl_RetentionChanged_CollMod()
    {
        var dbName = fixture.CreateDatabaseName();
        using var client = fixture.CreateClient();

        using (var sp1 = fixture.BuildServiceProvider(
            dbName,
            configureMongo: o =>
            {
                o.PublishedOutboxRetention = TimeSpan.FromHours(2);
                o.ProcessedInboxRetention = TimeSpan.FromHours(2);
                o.CompletedSagaRetention = TimeSpan.FromHours(2);
                o.ReplayHorizon = TimeSpan.FromHours(1);
            },
            client: client))
        {
            await MongoTestFixture.StartHostedServicesAsync(sp1, TestContext.Current.CancellationToken);
        }

        var logs = new CapturingLoggerProvider();
        using (var sp2 = fixture.BuildServiceProvider(
            dbName,
            configureMongo: o =>
            {
                o.PublishedOutboxRetention = TimeSpan.FromHours(5);
                o.ProcessedInboxRetention = TimeSpan.FromHours(6);
                o.CompletedSagaRetention = TimeSpan.FromHours(7);
                o.ReplayHorizon = TimeSpan.FromHours(1);
            },
            client: client,
            loggerProvider: logs))
        {
            await MongoTestFixture.StartHostedServicesAsync(sp2, TestContext.Current.CancellationToken);
        }

        Assert.Contains(logs.Entries, e => e.Level == LogLevel.Warning && e.EventId.Id == 3602);

        var outboxIndexes = await (await client.GetDatabase(dbName).GetCollection<BsonDocument>("aster_outbox_deliveries").Indexes.ListAsync(TestContext.Current.CancellationToken))
            .ToListAsync(TestContext.Current.CancellationToken);
        var ttlOutbox = outboxIndexes.Single(i => i["name"] == "ix_ttl_published");
        Assert.Equal(18000L, ttlOutbox["expireAfterSeconds"].ToInt64());
    }

    [Fact]
    public async Task Indexes_Missing_CreateIndexesFalse_StartFails()
    {
        var dbName = fixture.CreateDatabaseName();
        var logs = new CapturingLoggerProvider();
        using var client = fixture.CreateClient();
        using var sp = fixture.BuildServiceProvider(
            dbName,
            configureMongo: o => o.CreateIndexes = false,
            client: client,
            loggerProvider: logs);

        var validator = sp.GetServices<IHostedService>().OfType<MongoMessagingStartupValidator>().Single();
        await Assert.ThrowsAsync<MessagingConfigurationException>(() =>
            validator.StartAsync(TestContext.Current.CancellationToken));

        Assert.Contains(logs.Entries, e => e.Level == LogLevel.Error && e.EventId.Id == 3603);
    }

    [Fact]
    public async Task Statistics_NoCollScan_Explain()
    {
        var dbName = fixture.CreateDatabaseName();
        using var client = fixture.CreateObservedClient(out var commands);
        using var sp = fixture.BuildServiceProvider(dbName, client: client);
        await MongoTestFixture.StartHostedServicesAsync(sp, TestContext.Current.CancellationToken);

        using (var scope = sp.CreateScope())
        {
            var publisher = scope.ServiceProvider.GetRequiredService<IMongoOutboxPublisher>();
            using var session = await client.StartSessionAsync(cancellationToken: TestContext.Current.CancellationToken);
            session.StartTransaction();
            await publisher.EnqueueAsync(session, new ItOrderCreated("stats-1"), cancellationToken: TestContext.Current.CancellationToken);
            await session.CommitTransactionAsync(TestContext.Current.CancellationToken);
        }

        while (commands.TryDequeue(out _)) { }

        var admin = sp.GetRequiredService<IOutboxAdmin>();
        var stats = await admin.GetStatistics(TestContext.Current.CancellationToken);
        Assert.Equal(1, stats.PendingCount);

        var statsCmds = commands
            .Where(c => c.Contains("count") || c.Contains("aggregate") || c.Contains("find"))
            .ToList();
        Assert.NotEmpty(statsCmds);

        var db = client.GetDatabase(dbName);
        foreach (var cmd in statsCmds)
        {
            var explainable = new BsonDocument(cmd);
            explainable.Remove("$db");
            explainable.Remove("lsid");
            explainable.Remove("$clusterTime");
            explainable.Remove("readConcern");
            explainable.Remove("$readPreference");

            var explainRes = await db.RunCommandAsync<BsonDocument>(
                new BsonDocument { ["explain"] = explainable, ["verbosity"] = "executionStats" },
                cancellationToken: TestContext.Current.CancellationToken);

            var explainJson = explainRes.ToJson();
            Assert.DoesNotContain("\"COLLSCAN\"", explainJson, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task LogPrivacy_Mongo_NoSentinel()
    {
        var dbName = fixture.CreateDatabaseName();
        var logs = new CapturingLoggerProvider();
        using var client = fixture.CreateClient();
        using var sp = fixture.BuildServiceProvider(
            dbName,
            configureMongo: o =>
            {
                o.PublishedOutboxRetention = TimeSpan.FromHours(1);
                o.ProcessedInboxRetention = TimeSpan.FromHours(1);
                o.ReplayHorizon = TimeSpan.FromDays(3);
            },
            configureServices: s => s.AddAsterMongoInbox(o =>
            {
                o.Consumers.Add(typeof(CountingOrderConsumer));
            }),
            client: client,
            loggerProvider: logs);
        await MongoTestFixture.StartHostedServicesAsync(sp, TestContext.Current.CancellationToken);

        const string secretPayload = "SECRET_PAYLOAD_DO_NOT_LOG_9876";
        using (var scope = sp.CreateScope())
        {
            var publisher = scope.ServiceProvider.GetRequiredService<IMongoOutboxPublisher>();
            using var session = await client.StartSessionAsync(cancellationToken: TestContext.Current.CancellationToken);
            session.StartTransaction();
            await publisher.EnqueueAsync(session, new ItOrderCreated(secretPayload), cancellationToken: TestContext.Current.CancellationToken);
            await session.CommitTransactionAsync(TestContext.Current.CancellationToken);
        }

        var store = sp.GetRequiredService<IOutboxStore>();
        var claimed = await store.Claim(1, TimeSpan.FromSeconds(30), ["inmemory"], TestContext.Current.CancellationToken);
        Assert.Single(claimed);
        await store.Reschedule(claimed[0].DeliveryId, claimed[0].LeaseToken, TimeSpan.FromSeconds(1), "SENSITIVE_ERROR_SENTINEL", TestContext.Current.CancellationToken);

        var env = CreateEnvelope("privacy-msg-1", new ItOrderCreated(secretPayload));
        await InvokeInboxMiddlewareAsync(sp, typeof(CountingOrderConsumer), env, TestContext.Current.CancellationToken);
        await InvokeInboxMiddlewareAsync(sp, typeof(CountingOrderConsumer), env, TestContext.Current.CancellationToken);

        Assert.Contains(logs.Entries, e => e.EventId.Id == 3201);
        Assert.All(logs.Entries, entry =>
        {
            Assert.DoesNotContain(MongoTestFixture.PasswordSentinel, entry.Message, StringComparison.Ordinal);
            Assert.DoesNotContain(secretPayload, entry.Message, StringComparison.Ordinal);
            Assert.DoesNotContain("SENSITIVE_ERROR_SENTINEL", entry.Message, StringComparison.Ordinal);
            if (entry.ExceptionText is not null)
            {
                Assert.DoesNotContain(MongoTestFixture.PasswordSentinel, entry.ExceptionText, StringComparison.Ordinal);
                Assert.DoesNotContain(secretPayload, entry.ExceptionText, StringComparison.Ordinal);
            }
        });
    }

    [Fact]
    public async Task Startup_AttemptTimeoutOver50s_LogsWarning3604()
    {
        var dbName = fixture.CreateDatabaseName();
        var logs = new CapturingLoggerProvider();
        using var client = fixture.CreateClient();

        var services = new ServiceCollection();
        services.AddLogging(b => { b.SetMinimumLevel(LogLevel.Trace); b.AddProvider(logs); });
        services.AddSingleton(client);
        services.AddAsterMessaging(m =>
        {
            m.AddConsumer<CountingOrderConsumer>(c => c.AttemptTimeout = TimeSpan.FromSeconds(55));
        });
        services.AddAsterMongoMessaging(o =>
        {
            o.DatabaseName = dbName;
            o.DefaultTransport = "inmemory";
        });
        services.AddAsterMongoInbox(o => o.Consumers.Add(typeof(CountingOrderConsumer)));

        using var sp = services.BuildServiceProvider();
        await MongoTestFixture.StartHostedServicesAsync(sp, TestContext.Current.CancellationToken);

        Assert.Contains(logs.Entries, e => e.Level == LogLevel.Warning && e.EventId.Id == 3604);
    }

    [Fact]
    public async Task Startup_InboxOrSagaWithoutMessaging_FailsFast()
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging();
        services.AddSingleton(fixture.CreateClient());
        services.AddAsterMongoInbox(o => o.Consumers.Add(typeof(CountingOrderConsumer)));

        using var sp = services.BuildServiceProvider();
        var validator = sp.GetServices<IHostedService>().OfType<MongoMessagingStartupValidator>().Single();
        await Assert.ThrowsAsync<MessagingConfigurationException>(() =>
            validator.StartAsync(TestContext.Current.CancellationToken));
    }

    private static async Task InvokeInboxMiddlewareAsync(
        IServiceProvider rootServices,
        Type consumerType,
        MessageEnvelope envelope,
        CancellationToken ct)
    {
        using var scope = rootServices.CreateScope();
        var middlewares = scope.ServiceProvider.GetServices<IConsumeMiddleware>().ToList();
        var consumeCtx = new ConsumeMiddlewareContext(envelope, consumerType, ct, scope.ServiceProvider);

        Func<Task> terminal = () =>
        {
            if (consumerType == typeof(CountingOrderConsumer))
            {
                return scope.ServiceProvider.GetRequiredService<AtomicCounter>().IncrementAsync();
            }
            if (consumerType == typeof(ThrowingOrderConsumer))
            {
                return scope.ServiceProvider.GetRequiredService<ThrowingOrderConsumer>().Consume(
                    JsonSerializer.Deserialize<ItOrderCreated>(envelope.Payload.Span)!,
                    null!);
            }
            if (consumerType == typeof(SagaMutatingConsumer))
            {
                return scope.ServiceProvider.GetRequiredService<SagaMutatingConsumer>().HandleAsync(
                    JsonSerializer.Deserialize<ItOrderCreated>(envelope.Payload.Span)!,
                    ct);
            }
            return Task.CompletedTask;
        };

        // Wait: register concrete consumer helpers via DI or run terminal directly for CountingOrderConsumer!
        Func<Task> next = terminal;
        for (var i = middlewares.Count - 1; i >= 0; i--)
        {
            var mw = middlewares[i];
            var capturedNext = next;
            next = () => mw.Invoke(consumeCtx, capturedNext);
        }
        await next().ConfigureAwait(false);
    }

    private static MessageEnvelope CreateEnvelope<T>(string messageId, T message)
        => new(
            messageId: messageId,
            messageType: typeof(T).FullName!,
            payload: JsonSerializer.SerializeToUtf8Bytes(message),
            timestamp: DateTimeOffset.UtcNow);

    public sealed class AtomicCounter
    {
        private int _value;
        public int Value => Volatile.Read(ref _value);
        public Task IncrementAsync()
        {
            Interlocked.Increment(ref _value);
            return Task.CompletedTask;
        }
    }

    [AsterMessage("it.order.created.v1")]
    private sealed record ItOrderCreated(string OrderId);

    private sealed class ItSagaState
    {
        public string? Step { get; set; }
    }

    private sealed class CountingOrderConsumer : IConsume<ItOrderCreated>
    {
        public Task Consume(ItOrderCreated message, ConsumeContext context) => Task.CompletedTask;
    }

    private sealed class ThrowingOrderConsumer(
        IMongoConsumeSession mongoSession,
        IMongoClient client,
        IOptions<AsterMongoMessagingOptions> options,
        IMongoOutboxPublisher outbox) : IConsume<ItOrderCreated>
    {
        public async Task Consume(ItOrderCreated message, ConsumeContext context)
        {
            var session = mongoSession.Session;
            var db = client.GetDatabase(options.Value.DatabaseName!);
            await db.GetCollection<BsonDocument>("biz_throws").InsertOneAsync(
                session,
                new BsonDocument("_id", message.OrderId),
                cancellationToken: CancellationToken.None);
            await outbox.EnqueueAsync(session, message);
            throw new InvalidOperationException("Simulated consumer failure after DB + outbox writes.");
        }
    }

    private sealed class SagaMutatingConsumer(ISagaStore sagaStore)
    {
        public async Task HandleAsync(ItOrderCreated message, CancellationToken ct)
        {
            await sagaStore.Insert(new SagaInstance<ItSagaState>
            {
                CorrelationKey = message.OrderId,
                Data = new ItSagaState { Step = "started" }
            }, ct).ConfigureAwait(false);

            if (message.OrderId == "ABORT")
            {
                throw new InvalidOperationException("Abort saga + inbox transaction");
            }
        }
    }
}
