using System.Collections.Concurrent;
using System.Collections.ObjectModel;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Text.Json;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.MongoDb;
using Aster.Messaging.Sagas;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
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
        await standalone.StartAsync(CancellationToken.None);

        var connStr = standalone.GetConnectionString();
        var logs = new CapturingLoggerProvider();
        using var client = new MongoClient(connStr);
        using var sp = fixture.BuildServiceProvider(
            fixture.CreateDatabaseName("aster_standalone_"),
            client: client,
            loggerProvider: logs);

        var validator = sp.GetServices<IHostedService>().OfType<MongoMessagingStartupValidator>().Single();

        var ex = await Assert.ThrowsAsync<MessagingConfigurationException>(() =>
            validator.StartAsync(CancellationToken.None));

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
        using var sp = fixture.BuildServiceProvider(
            dbName,
            client: client,
            configureMessaging: m => m.AddMessageContract<ItOrderCreated>());
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        var db = client.GetDatabase(dbName);
        var biz = db.GetCollection<BsonDocument>("orders");
        var outbox = db.GetCollection<BsonDocument>("aster_outbox");

        using (var scope = sp.CreateScope())
        {
            var publisher = scope.ServiceProvider.GetRequiredService<IMongoOutboxPublisher>();
            using var session = await client.StartSessionAsync(cancellationToken: CancellationToken.None);
            session.StartTransaction();

            await biz.InsertOneAsync(session, new BsonDocument("_id", "order-abort-1"), cancellationToken: CancellationToken.None);
            await publisher.EnqueueAsync(session, new ItOrderCreated("order-abort-1"), cancellationToken: CancellationToken.None);

            await session.AbortTransactionAsync(CancellationToken.None);
        }

        Assert.Equal(0, await biz.CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty, cancellationToken: CancellationToken.None));
        Assert.Equal(0, await outbox.CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty, cancellationToken: CancellationToken.None));
    }

    [Fact]
    public async Task Enqueue_Committed_AtomicWithBusinessDocument()
    {
        var dbName = fixture.CreateDatabaseName();
        using var client = fixture.CreateClient();
        using var sp = fixture.BuildServiceProvider(
            dbName,
            client: client,
            configureMessaging: m => m.AddMessageContract<ItOrderCreated>());
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        var db = client.GetDatabase(dbName);
        var biz = db.GetCollection<BsonDocument>("orders");
        var outbox = db.GetCollection<BsonDocument>("aster_outbox");

        using (var scope = sp.CreateScope())
        {
            var publisher = scope.ServiceProvider.GetRequiredService<IMongoOutboxPublisher>();
            using var session = await client.StartSessionAsync(cancellationToken: CancellationToken.None);
            session.StartTransaction();

            await biz.InsertOneAsync(session, new BsonDocument("_id", "order-commit-1"), cancellationToken: CancellationToken.None);
            await publisher.EnqueueAsync(
                session,
                new ItOrderCreated("order-commit-1"),
                new MongoOutboxPublishOptions
                {
                    Headers = { ["$dollarKey"] = "$NOW" }
                },
                CancellationToken.None);

            await session.CommitTransactionAsync(CancellationToken.None);
        }

        Assert.Equal(1, await biz.CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty, cancellationToken: CancellationToken.None));
        var doc = await outbox.Find(FilterDefinition<BsonDocument>.Empty).SingleAsync(CancellationToken.None);
        Assert.Equal(0, doc["status"].AsInt32);
        Assert.Equal("inmemory", doc["transportName"].AsString);
        Assert.Equal("publish:it.order.created.v1/v1", doc["destination"].AsString);
        Assert.Equal(BsonBinarySubType.UuidStandard, doc["_id"].AsBsonBinaryData.SubType);
        Assert.Equal(BsonBinarySubType.UuidStandard, doc["outboxMessageId"].AsBsonBinaryData.SubType);
        Assert.Equal(BsonType.DateTime, doc["createdAtUtc"].BsonType);
        Assert.Equal(BsonType.DateTime, doc["nextAttemptAtUtc"].BsonType);
        Assert.Equal("$NOW", doc["env"]["h"]["$dollarKey"].AsString);
    }

    [Fact]
    public async Task Claim_TwoDispatchers_NoDoubleClaim_SharedTokenPerBatch()
    {
        var dbName = fixture.CreateDatabaseName();
        using var client = fixture.CreateClient();
        using var sp = fixture.BuildServiceProvider(
            dbName,
            client: client,
            configureMessaging: m => m.AddMessageContract<ItOrderCreated>());
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        using (var scope = sp.CreateScope())
        {
            var publisher = scope.ServiceProvider.GetRequiredService<IMongoOutboxPublisher>();
            using var session = await client.StartSessionAsync(cancellationToken: CancellationToken.None);
            session.StartTransaction();
            for (var i = 0; i < 20; i++)
            {
                await publisher.EnqueueAsync(session, new ItOrderCreated($"batch-{i}"), cancellationToken: CancellationToken.None);
            }
            await session.CommitTransactionAsync(CancellationToken.None);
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
                var batch = await store.Claim(5, TimeSpan.FromSeconds(30), ["inmemory"], CancellationToken.None);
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
    public async Task Claim_Concurrent8_NoDoubleClaim_SharedTokenPerBatch()
    {
        const int workerCount = 8;
        const int totalRows = 160;
        var dbName = fixture.CreateDatabaseName();
        using var client = fixture.CreateClient();
        using var sp = fixture.BuildServiceProvider(
            dbName,
            client: client,
            configureMessaging: m => m.AddMessageContract<ItOrderCreated>());
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        using (var scope = sp.CreateScope())
        {
            var publisher = scope.ServiceProvider.GetRequiredService<IMongoOutboxPublisher>();
            using var session = await client.StartSessionAsync(cancellationToken: CancellationToken.None);
            session.StartTransaction();
            for (var i = 0; i < totalRows; i++)
            {
                await publisher.EnqueueAsync(session, new ItOrderCreated($"conc8-{i}"), cancellationToken: CancellationToken.None);
            }
            await session.CommitTransactionAsync(CancellationToken.None);
        }

        var store = sp.GetRequiredService<IOutboxStore>();
        var claimed = new ConcurrentBag<(Guid DeliveryId, Guid LeaseToken)>();
        using var barrier = new Barrier(workerCount);

        var workers = Enumerable.Range(0, workerCount).Select(_ => Task.Run(async () =>
        {
            Assert.True(barrier.SignalAndWait(TimeSpan.FromSeconds(15)));
            while (true)
            {
                var batch = await store.Claim(10, TimeSpan.FromMinutes(5), ["inmemory"], CancellationToken.None);
                if (batch.Count == 0)
                {
                    break;
                }

                Assert.Single(batch.Select(x => x.LeaseToken).Distinct());
                foreach (var item in batch)
                {
                    claimed.Add((item.DeliveryId, item.LeaseToken));
                }
            }
        }));

        await Task.WhenAll(workers);

        Assert.Equal(totalRows, claimed.Count);
        Assert.Equal(totalRows, claimed.Select(x => x.DeliveryId).Distinct().Count());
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
            client: client,
            configureMessaging: m => m.AddMessageContract<ItOrderCreated>());
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        using (var scope = sp.CreateScope())
        {
            var publisher = scope.ServiceProvider.GetRequiredService<IMongoOutboxPublisher>();
            using var session = await client.StartSessionAsync(cancellationToken: CancellationToken.None);
            session.StartTransaction();
            for (var i = 0; i < 6; i++)
            {
                await publisher.EnqueueAsync(session, new ItOrderCreated($"round-{i}"), cancellationToken: CancellationToken.None);
            }
            await session.CommitTransactionAsync(CancellationToken.None);
        }

        var roundsSeen = new List<int>();
        var outbox = client.GetDatabase(dbName).GetCollection<BsonDocument>("aster_outbox")
            .WithWriteConcern(WriteConcern.WMajority);
        var thiefToken = new BsonBinaryData(Guid.NewGuid(), GuidRepresentation.Standard);
        var futureLease = new BsonDateTime(DateTime.UtcNow.AddMinutes(5));

        hooks.OnClaimRound = round =>
        {
            roundsSeen.Add(round);
            if (round is 1 or 2)
            {
                // Synchronously claim the next 2 due docs with a competing worker's token and future lease deadline.
                for (var k = 0; k < 2; k++)
                {
                    outbox.FindOneAndUpdate(
                        Builders<BsonDocument>.Filter.Eq("status", 0),
                        Builders<BsonDocument>.Update
                            .Set("status", 1)
                            .Set("leaseToken", thiefToken)
                            .Set("leaseUntilUtc", futureLease)
                            .Set("nextAttemptAtUtc", futureLease));
                }
            }
        };

        var store = sp.GetRequiredService<IOutboxStore>();
        var claimed = await store.Claim(2, TimeSpan.FromSeconds(30), ["inmemory"], CancellationToken.None);

        Assert.Equal([1, 2, 3], roundsSeen);
        Assert.Equal(2, claimed.Count);

        // Now all remaining docs are leased into the future -> next Claim returns empty without extra rounds.
        roundsSeen.Clear();
        var noneLeft = await store.Claim(2, TimeSpan.FromSeconds(30), ["inmemory"], CancellationToken.None);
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
                s.AddScoped<CountingOrderConsumer>();
                s.AddAsterMongoInbox(o =>
                {
                    o.DuplicateCheck = InboxDuplicateCheck.InsertFirst;
                    o.Consumers.Add(typeof(CountingOrderConsumer));
                });
            },
            client: client,
            loggerProvider: logs);
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        var env = CreateEnvelope("dup-msg-1", new ItOrderCreated("ord-dup"));

        await InvokeInboxMiddlewareAsync(sp, typeof(CountingOrderConsumer), "orders-ep", env, CancellationToken.None);
        await InvokeInboxMiddlewareAsync(sp, typeof(CountingOrderConsumer), "orders-ep", env, CancellationToken.None);

        Assert.Equal(1, counter.Value);
        Assert.Contains(logs.Entries, e => e.Level == LogLevel.Debug && e.EventId.Id == 3610);
        var inboxCount = await client.GetDatabase(dbName).GetCollection<BsonDocument>("aster_inbox")
            .CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty, cancellationToken: CancellationToken.None);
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
                s.AddScoped<ThrowingOrderConsumer>();
                s.AddAsterMongoInbox(o => o.Consumers.Add(typeof(ThrowingOrderConsumer)));
            },
            client: client,
            configureMessaging: m => m.AddMessageContract<ItOrderCreated>());
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        var env = CreateEnvelope("abort-msg-1", new ItOrderCreated("ord-throw"));

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            InvokeInboxMiddlewareAsync(sp, typeof(ThrowingOrderConsumer), "throw-ep", env, CancellationToken.None));

        var db = client.GetDatabase(dbName);
        Assert.Equal(0, await db.GetCollection<BsonDocument>("aster_inbox").CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty, cancellationToken: CancellationToken.None));
        Assert.Equal(0, await db.GetCollection<BsonDocument>("biz_throws").CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty, cancellationToken: CancellationToken.None));
        Assert.Equal(0, await db.GetCollection<BsonDocument>("aster_outbox").CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty, cancellationToken: CancellationToken.None));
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
                s.AddScoped<CountingOrderConsumer>();
                s.AddAsterMongoInbox(o =>
                {
                    o.DuplicateCheck = InboxDuplicateCheck.CheckFirst;
                    o.Consumers.Add(typeof(CountingOrderConsumer));
                });
            },
            client: observedClient);
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        while (commands.TryDequeue(out _)) { }

        var env = CreateEnvelope("cf-msg-1", new ItOrderCreated("ord-cf"));
        await InvokeInboxMiddlewareAsync(sp, typeof(CountingOrderConsumer), "cf-ep", env, CancellationToken.None);
        await InvokeInboxMiddlewareAsync(sp, typeof(CountingOrderConsumer), "cf-ep", env, CancellationToken.None);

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
                s.AddScoped<CountingOrderConsumer>();
                s.AddAsterMongoInbox(o =>
                {
                    o.DuplicateCheck = InboxDuplicateCheck.CheckFirst;
                    o.Consumers.Add(typeof(CountingOrderConsumer));
                });
            },
            client: client);
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        var env = CreateEnvelope("race-msg-1", new ItOrderCreated("ord-race"));

        // On WiredTiger, concurrent insert of the same _id inside transactions throws either 11000 (suppressed)
        // or 112 WriteConflict (TransientTransactionError -> runtime retries and hits CheckFirst/11000).
        async Task RunWithTransientRetryAsync()
        {
            for (var attempt = 0; attempt < 5; attempt++)
            {
                try
                {
                    await InvokeInboxMiddlewareAsync(sp, typeof(CountingOrderConsumer), "race-ep", env, CancellationToken.None);
                    return;
                }
                catch (MongoException ex) when (ex.HasErrorLabel("TransientTransactionError"))
                {
                    bothReadyForInsertOrCommit.TrySetResult();
                }
            }
        }

        _ = Task.Run(async () =>
        {
            await Task.Delay(500);
            bothReadyForInsertOrCommit.TrySetResult();
        });

        await Task.WhenAll(RunWithTransientRetryAsync(), RunWithTransientRetryAsync());

        Assert.Equal(1, counter.Value);
        Assert.Equal(1, await client.GetDatabase(dbName).GetCollection<BsonDocument>("aster_inbox")
            .CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty, cancellationToken: CancellationToken.None));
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
                s.AddScoped<CountingOrderConsumer>();
                s.AddAsterMongoInbox(o => o.Consumers.Add(typeof(CountingOrderConsumer)));
            },
            client: client,
            loggerProvider: logs);
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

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

        await adminDb.RunCommandAsync<BsonDocument>(enableFailPoint, cancellationToken: CancellationToken.None);
        try
        {
            var env = CreateEnvelope("commit-retry-1", new ItOrderCreated("ord-commit-retry"));
            await InvokeInboxMiddlewareAsync(sp, typeof(CountingOrderConsumer), "retry-ep", env, CancellationToken.None);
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
            .CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty, cancellationToken: CancellationToken.None));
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
                s.AddScoped<SagaMutatingConsumer>();
                s.AddAsterMongoInbox(o => o.Consumers.Add(typeof(SagaMutatingConsumer)));
                s.AddAsterMongoSagaStore(o => o.Sagas.Add(typeof(SagaMutatingConsumer)));
            },
            client: client);
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        var okEnv = CreateEnvelope("saga-tx-ok", new ItOrderCreated("saga-corr-1"));
        await InvokeInboxMiddlewareAsync(sp, typeof(SagaMutatingConsumer), "saga-ep", okEnv, CancellationToken.None);

        Assert.False(sawUncommittedBeforeCommit);
        var sagaDoc = await db.GetCollection<BsonDocument>("aster_sagas").Find(FilterDefinition<BsonDocument>.Empty).SingleAsync(CancellationToken.None);
        Assert.Equal("order-saga", sagaDoc["_id"]["s"].AsString);
        Assert.Equal("saga-corr-1", sagaDoc["_id"]["c"].AsString);
        Assert.Equal(BsonType.String, sagaDoc["data"].BsonType);

        var failEnv = CreateEnvelope("saga-tx-abort", new ItOrderCreated("ABORT"));
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            InvokeInboxMiddlewareAsync(sp, typeof(SagaMutatingConsumer), "saga-ep", failEnv, CancellationToken.None));

        // Second saga "ABORT" must have rolled back with the inbox transaction.
        Assert.Equal(1, await db.GetCollection<BsonDocument>("aster_sagas").CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty, cancellationToken: CancellationToken.None));
    }

    [Fact]
    public async Task Saga_VersionConflict_ConcurrencyException()
    {
        var dbName = fixture.CreateDatabaseName();
        using var client = fixture.CreateClient();
        using var sp = fixture.BuildServiceProvider(
            dbName,
            configureServices: s => s.AddAsterMongoSagaStore(o => o.Sagas.Add(typeof(ItSagaMarker))),
            client: client);
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        using var scope1 = sp.CreateScope();
        using var scope2 = sp.CreateScope();
        var store1 = scope1.ServiceProvider.GetRequiredService<ISagaStore>();
        var store2 = scope2.ServiceProvider.GetRequiredService<ISagaStore>();

        var initial = new SagaInstance<ItSagaState>(
            "it-saga",
            "corr-conflict",
            "active",
            new ItSagaState { Step = "init" },
            completedAtUtc: null,
            concurrencyToken: null,
            tenantId: "t1");
        await store1.Insert(initial, CancellationToken.None);

        // Duplicate insert must throw SagaConcurrencyException
        await Assert.ThrowsAsync<SagaConcurrencyException>(() =>
            store2.Insert(new SagaInstance<ItSagaState>(
                "it-saga",
                "corr-conflict",
                "active",
                new ItSagaState { Step = "dup" },
                completedAtUtc: null,
                concurrencyToken: null,
                tenantId: "t1"), CancellationToken.None));

        var copy1 = await store1.Load<ItSagaState>("it-saga", "corr-conflict", CancellationToken.None);
        var copy2 = await store2.Load<ItSagaState>("it-saga", "corr-conflict", CancellationToken.None);
        Assert.NotNull(copy1);
        Assert.NotNull(copy2);

        copy1.Data.Step = "winner";
        await store1.Update(copy1, CancellationToken.None);

        copy2.Data.Step = "stale";
        await Assert.ThrowsAsync<SagaConcurrencyException>(() =>
            store2.Update(copy2, CancellationToken.None));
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
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        var db = client.GetDatabase(dbName);
        var outboxIndexes = await (await db.GetCollection<BsonDocument>("aster_outbox").Indexes.ListAsync(CancellationToken.None))
            .ToListAsync(CancellationToken.None);

        var ttlOutbox = outboxIndexes.Single(i => i["name"] == "ix_ttl_published");
        Assert.Equal(7200L, ttlOutbox["expireAfterSeconds"].ToInt64());
        Assert.Equal(1, ttlOutbox["key"].AsBsonDocument["publishedAtUtc"].AsInt32);
        Assert.Equal(2, ttlOutbox["partialFilterExpression"].AsBsonDocument["status"].AsInt32);

        var claimIdx = outboxIndexes.Single(i => i["name"] == "ix_claim_v2");
        Assert.Equal(
            new BsonDocument
            {
                ["nextAttemptAtUtc"] = 1,
                ["createdAtUtc"] = 1,
                ["transportName"] = 1,
                ["_id"] = 1
            },
            claimIdx["key"].AsBsonDocument);
        Assert.Equal(new BsonDocument("status", new BsonDocument("$lt", 2)), claimIdx["partialFilterExpression"].AsBsonDocument);

        var envIdIdx = outboxIndexes.Single(i => i["name"] == "ix_env_id");
        Assert.Equal(1, envIdIdx["key"].AsBsonDocument["env.id"].AsInt32);
        Assert.False(envIdIdx.Contains("partialFilterExpression"));

        var inboxIndexes = await (await db.GetCollection<BsonDocument>("aster_inbox").Indexes.ListAsync(CancellationToken.None))
            .ToListAsync(CancellationToken.None);
        var ttlInbox = inboxIndexes.Single(i => i["name"] == "ix_ttl_processed");
        Assert.Equal(14400L, ttlInbox["expireAfterSeconds"].ToInt64());
        Assert.Equal(1, ttlInbox["key"].AsBsonDocument["processedAtUtc"].AsInt32);

        var sagaIndexes = await (await db.GetCollection<BsonDocument>("aster_sagas").Indexes.ListAsync(CancellationToken.None))
            .ToListAsync(CancellationToken.None);
        var ttlSaga = sagaIndexes.Single(i => i["name"] == "ix_ttl_completed");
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
            await MongoTestFixture.StartHostedServicesAsync(sp1, CancellationToken.None);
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
            await MongoTestFixture.StartHostedServicesAsync(sp2, CancellationToken.None);
        }

        Assert.Contains(logs.Entries, e => e.Level == LogLevel.Warning && e.EventId.Id == 3602);

        var outboxIndexes = await (await client.GetDatabase(dbName).GetCollection<BsonDocument>("aster_outbox").Indexes.ListAsync(CancellationToken.None))
            .ToListAsync(CancellationToken.None);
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
            validator.StartAsync(CancellationToken.None));

        Assert.Contains(logs.Entries, e => e.Level == LogLevel.Error && e.EventId.Id == 3603);
    }

    [Fact]
    public async Task Statistics_NoCollScan_Explain()
    {
        var dbName = fixture.CreateDatabaseName();
        using var client = fixture.CreateObservedClient(out var commands);
        using var sp = fixture.BuildServiceProvider(dbName, client: client);
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        // Seed 600 deliveries across Pending/Leased/Published/DeadLettered (Spike S5).
        var now = DateTime.UtcNow;
        var seeds = new List<Aster.Messaging.Persistence.ConformanceTests.OutboxSeed>(600);
        for (var i = 0; i < 600; i++)
        {
            var status = i switch
            {
                < 200 => OutboxDeliveryStatus.Published,
                < 250 => OutboxDeliveryStatus.Pending,
                < 550 => OutboxDeliveryStatus.Pending,
                < 580 => OutboxDeliveryStatus.Leased,
                _ => OutboxDeliveryStatus.DeadLettered
            };
            seeds.Add(new Aster.Messaging.Persistence.ConformanceTests.OutboxSeed
            {
                MessageId = $"stats-{i:D4}-{Guid.NewGuid():N}",
                Status = status,
                NextAttemptAtUtc = i is >= 200 and < 250 ? now.AddSeconds(-30) : now.AddMinutes(30),
                LeaseToken = status == OutboxDeliveryStatus.Leased ? Guid.NewGuid() : null,
                LeaseUntilUtc = status == OutboxDeliveryStatus.Leased ? now.AddMinutes(5) : null,
                PublishedAtUtc = status == OutboxDeliveryStatus.Published ? now.AddMinutes(-5) : null,
                DeadLetteredAtUtc = status == OutboxDeliveryStatus.DeadLettered ? now.AddMinutes(-2) : null
            });
        }

        await MongoTestFixture.SeedOutboxAsync(client, dbName, "aster_", seeds, CancellationToken.None);

        while (commands.TryDequeue(out _)) { }

        var admin = sp.GetRequiredService<IOutboxAdmin>();
        var stats = await admin.GetStatistics(CancellationToken.None);
        Assert.Equal(350, stats.Pending);
        Assert.Equal(30, stats.Leased);
        Assert.Equal(20, stats.DeadLettered);
        Assert.NotNull(stats.OldestPendingAge);

        var statsCmds = commands
            .Where(c => c.Contains("count") || c.Contains("aggregate") || c.Contains("find"))
            .ToList();
        Assert.Equal(4, statsCmds.Count);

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
                cancellationToken: CancellationToken.None);

            var explainJson = explainRes.ToJson();
            Assert.DoesNotContain("\"COLLSCAN\"", explainJson, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task LogPrivacy_Mongo_NoSentinel()
    {
        var dbName = fixture.CreateDatabaseName();
        var logs = new CapturingLoggerProvider();
        var recordedTagsAndErrors = new ConcurrentBag<string>();

        using var activityListener = new ActivityListener
        {
            ShouldListenTo = s => s.Name is "Aster.Messaging" or "Aster.Messaging.Persistence",
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity =>
            {
                recordedTagsAndErrors.Add(activity.DisplayName);
                foreach (var tag in activity.TagObjects)
                {
                    recordedTagsAndErrors.Add($"{tag.Key}={tag.Value}");
                }
            }
        };
        ActivitySource.AddActivityListener(activityListener);

        using var meterListener = new MeterListener
        {
            InstrumentPublished = (instrument, listener) =>
            {
                if (instrument.Meter.Name is "Aster.Messaging" or "Aster.Messaging.Persistence")
                {
                    listener.EnableMeasurementEvents(instrument);
                }
            }
        };
        meterListener.SetMeasurementEventCallback<long>((_, _, tags, _) =>
        {
            foreach (var kv in tags)
            {
                recordedTagsAndErrors.Add($"{kv.Key}={kv.Value}");
            }
        });
        meterListener.SetMeasurementEventCallback<int>((_, _, tags, _) =>
        {
            foreach (var kv in tags)
            {
                recordedTagsAndErrors.Add($"{kv.Key}={kv.Value}");
            }
        });
        meterListener.Start();

        using var client = fixture.CreateClient();
        using var sp = fixture.BuildServiceProvider(
            dbName,
            configureMongo: o =>
            {
                o.PublishedOutboxRetention = TimeSpan.FromHours(1);
                o.ProcessedInboxRetention = TimeSpan.FromHours(1);
                o.ReplayHorizon = TimeSpan.FromDays(3);
            },
            configureServices: s =>
            {
                s.AddSingleton(new AtomicCounter());
                s.AddScoped<CountingOrderConsumer>();
                s.AddAsterMongoInbox(o => o.Consumers.Add(typeof(CountingOrderConsumer)));
            },
            client: client,
            loggerProvider: logs,
            configureMessaging: m => m.AddMessageContract<ItOrderCreated>());
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        const string sentinel = MongoTestFixture.PasswordSentinel;
        using (var scope = sp.CreateScope())
        {
            var publisher = scope.ServiceProvider.GetRequiredService<IMongoOutboxPublisher>();
            using var session = await client.StartSessionAsync(cancellationToken: CancellationToken.None);
            session.StartTransaction();
            await publisher.EnqueueAsync(
                session,
                new ItOrderCreated(sentinel),
                new MongoOutboxPublishOptions
                {
                    TenantId = sentinel,
                    Headers = { ["x-secret"] = sentinel }
                },
                CancellationToken.None);
            await session.CommitTransactionAsync(CancellationToken.None);
        }

        var store = sp.GetRequiredService<IOutboxStore>();
        var admin = sp.GetRequiredService<IOutboxAdmin>();
        var claimed = await store.Claim(1, TimeSpan.FromSeconds(30), ["inmemory"], CancellationToken.None);
        Assert.Single(claimed);
        await store.MarkDeadLettered(claimed[0].DeliveryId, claimed[0].LeaseToken, "SimulatedPermanentFailure", CancellationToken.None);
        var dlq = await admin.GetDeadLettered(10, CancellationToken.None);
        Assert.Single(dlq);
        Assert.DoesNotContain(sentinel, dlq[0].LastError ?? string.Empty, StringComparison.Ordinal);

        var env = CreateEnvelope("privacy-msg-1", new ItOrderCreated(sentinel), tenantId: sentinel, headerValue: sentinel);
        await InvokeInboxMiddlewareAsync(sp, typeof(CountingOrderConsumer), "privacy-ep", env, CancellationToken.None);
        await InvokeInboxMiddlewareAsync(sp, typeof(CountingOrderConsumer), "privacy-ep", env, CancellationToken.None);

        Assert.Contains(logs.Entries, e => e.EventId.Id == 3201);
        Assert.All(logs.Entries, entry =>
        {
            Assert.DoesNotContain(sentinel, entry.Message, StringComparison.Ordinal);
            if (entry.ExceptionText is not null)
            {
                Assert.DoesNotContain(sentinel, entry.ExceptionText, StringComparison.Ordinal);
            }
        });
        Assert.All(recordedTagsAndErrors, item => Assert.DoesNotContain(sentinel, item, StringComparison.Ordinal));
    }

    [Fact]
    public async Task Startup_AttemptTimeoutOver50s_LogsWarning3604()
    {
        var dbName = fixture.CreateDatabaseName();
        var logs = new CapturingLoggerProvider();
        using var client = fixture.CreateClient();

        using var sp = fixture.BuildServiceProvider(
            dbName,
            configureServices: s => s.AddAsterMongoInbox(o => o.Consumers.Add(typeof(CountingOrderConsumer))),
            client: client,
            loggerProvider: logs,
            configureMessaging: m =>
            {
                m.AddConsumer<CountingOrderConsumer>();
                m.ConfigureEndpoint<CountingOrderConsumer>(e =>
                    e.Retry = new RetryPolicyOptions { AttemptTimeout = TimeSpan.FromSeconds(55) });
            });
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        Assert.Contains(logs.Entries, e => e.Level == LogLevel.Warning && e.EventId.Id == 3604);
    }

    [Fact]
    public async Task Startup_InboxOrSagaWithoutMessaging_FailsFast()
    {
        using var client = fixture.CreateClient();
        var inboxServices = new ServiceCollection();
        inboxServices.AddLogging();
        inboxServices.AddAsterMessaging(m => m.AddTransport<InMemoryTransport>("inmemory"));
        inboxServices.AddSingleton(client);
        inboxServices.AddAsterMongoInbox(o => o.Consumers.Add(typeof(CountingOrderConsumer)));

        using (var sp1 = inboxServices.BuildServiceProvider())
        {
            var validator = sp1.GetServices<IHostedService>().OfType<MongoMessagingStartupValidator>().Single();
            await Assert.ThrowsAsync<MessagingConfigurationException>(() =>
                validator.StartAsync(CancellationToken.None));
        }

        var sagaServices = new ServiceCollection();
        sagaServices.AddLogging();
        sagaServices.AddAsterMessaging(m => m.AddTransport<InMemoryTransport>("inmemory"));
        sagaServices.AddSingleton(client);
        sagaServices.AddAsterMongoSagaStore(o => o.Sagas.Add(typeof(ItSagaMarker)));

        using var sp2 = sagaServices.BuildServiceProvider();
        var validator2 = sp2.GetServices<IHostedService>().OfType<MongoMessagingStartupValidator>().Single();
        await Assert.ThrowsAsync<MessagingConfigurationException>(() =>
            validator2.StartAsync(CancellationToken.None));
    }

    [Fact]
    public async Task Admin_GetDeadLettered_OrderedOldestFirst_And_Replay()
    {
        var dbName = fixture.CreateDatabaseName();
        using var client = fixture.CreateClient();
        using var sp = fixture.BuildServiceProvider(dbName, client: client);
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        var now = DateTime.UtcNow;
        var older = new Aster.Messaging.Persistence.ConformanceTests.OutboxSeed
        {
            MessageId = $"dlq-old-{Guid.NewGuid():N}",
            Status = OutboxDeliveryStatus.DeadLettered,
            AttemptCount = 5,
            DeadLetteredAtUtc = now.AddMinutes(-10),
            LastError = "err-old"
        };
        var newer = new Aster.Messaging.Persistence.ConformanceTests.OutboxSeed
        {
            MessageId = $"dlq-new-{Guid.NewGuid():N}",
            Status = OutboxDeliveryStatus.DeadLettered,
            AttemptCount = 3,
            DeadLetteredAtUtc = now.AddMinutes(-2),
            LastError = "err-new"
        };
        await MongoTestFixture.SeedOutboxAsync(client, dbName, "aster_", [newer, older], CancellationToken.None);

        var admin = sp.GetRequiredService<IOutboxAdmin>();
        var items = await admin.GetDeadLettered(10, CancellationToken.None);
        Assert.Equal([older.DeliveryId, newer.DeliveryId], items.Select(i => i.DeliveryId).ToArray());

        Assert.Equal(1, await admin.Replay([older.DeliveryId], CancellationToken.None));
        var replayed = await MongoTestFixture.ReadDeliveryAsync(client, dbName, "aster_", older.DeliveryId, CancellationToken.None);
        Assert.NotNull(replayed);
        Assert.Equal(OutboxDeliveryStatus.Pending, replayed.Status);
        Assert.Equal(0, replayed.AttemptCount);
        Assert.Null(replayed.LastError);
        Assert.Null(replayed.DeadLetteredAtUtc);
    }

    [Fact]
    public async Task MarkPublishedBatch_ConcurrentReclaimAndPublish_ExactLostIndependentOfTime()
    {
        var dbName = fixture.CreateDatabaseName();
        using var client = fixture.CreateClient();
        using var sp = fixture.BuildServiceProvider(dbName, client: client);
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        var store = sp.GetRequiredService<IOutboxStore>();
        var batchStore = sp.GetRequiredService<IOutboxBatchStore>();
        var outboxColl = client.GetDatabase(dbName).GetCollection<BsonDocument>("aster_outbox")
            .WithReadConcern(ReadConcern.Majority)
            .WithWriteConcern(WriteConcern.WMajority)
            .WithReadPreference(ReadPreference.Primary);

        // Case A: A claims X, Y (TA) -> lease expires -> B claims X (TB) -> A MarkPublishedBatch([X, Y]) -> B MarkPublished(X).
        var t0 = DateTime.UtcNow.AddMinutes(-30);
        var seedX = new Aster.Messaging.Persistence.ConformanceTests.OutboxSeed
        {
            MessageId = $"mpb-x-{Guid.NewGuid():N}",
            TransportName = "inmemory",
            NextAttemptAtUtc = t0,
            CreatedAtUtc = t0
        };
        var seedY = new Aster.Messaging.Persistence.ConformanceTests.OutboxSeed
        {
            MessageId = $"mpb-y-{Guid.NewGuid():N}",
            TransportName = "inmemory",
            NextAttemptAtUtc = t0,
            CreatedAtUtc = t0.AddSeconds(1)
        };
        await MongoTestFixture.SeedOutboxAsync(client, dbName, "aster_", [seedX, seedY], CancellationToken.None);

        var claimA = await store.Claim(2, TimeSpan.FromMinutes(5), ["inmemory"], CancellationToken.None);
        Assert.Equal(2, claimA.Count);
        var tokenA = claimA[0].LeaseToken;

        await MongoTestFixture.AdvanceClockAsync(client, dbName, "aster_", TimeSpan.FromMinutes(10), [seedX.DeliveryId, seedY.DeliveryId], CancellationToken.None);

        var claimB = await store.Claim(1, TimeSpan.FromMinutes(5), ["inmemory"], CancellationToken.None);
        var bItem = Assert.Single(claimB);
        Assert.Equal(seedX.DeliveryId, bItem.DeliveryId);
        Assert.NotEqual(tokenA, bItem.LeaseToken);

        var lostA = await batchStore.MarkPublishedBatch(
            [new OutboxLeaseRef(seedX.DeliveryId, tokenA), new OutboxLeaseRef(seedY.DeliveryId, tokenA)],
            CancellationToken.None);
        Assert.Equal([seedX.DeliveryId], lostA.ToArray());

        Assert.True(await store.MarkPublished(seedX.DeliveryId, bItem.LeaseToken, CancellationToken.None));

        var docX = await outboxColl.Find(new BsonDocument("_id", new BsonBinaryData(seedX.DeliveryId, GuidRepresentation.Standard)))
            .SingleAsync(CancellationToken.None);
        var docY = await outboxColl.Find(new BsonDocument("_id", new BsonBinaryData(seedY.DeliveryId, GuidRepresentation.Standard)))
            .SingleAsync(CancellationToken.None);
        Assert.Equal((int)OutboxDeliveryStatus.Published, docX["status"].AsInt32);
        Assert.Equal((int)OutboxDeliveryStatus.Published, docY["status"].AsInt32);
        Assert.Equal(bItem.LeaseToken, docX["publishedLeaseToken"].AsBsonBinaryData.ToGuid(GuidRepresentation.Standard));
        Assert.Equal(tokenA, docY["publishedLeaseToken"].AsBsonBinaryData.ToGuid(GuidRepresentation.Standard));

        // Case B: B finishes publishing X2 (with newer publishedAtUtc) before A calls MarkPublishedBatch([X2, Y2]).
        // Timestamp-based guessing would pick X2 as newer and falsely report Y2 as lost; publishedLeaseToken identifies Y2 accurately.
        var seedX2 = new Aster.Messaging.Persistence.ConformanceTests.OutboxSeed
        {
            MessageId = $"mpb-x2-{Guid.NewGuid():N}",
            TransportName = "inmemory",
            NextAttemptAtUtc = t0,
            CreatedAtUtc = t0
        };
        var seedY2 = new Aster.Messaging.Persistence.ConformanceTests.OutboxSeed
        {
            MessageId = $"mpb-y2-{Guid.NewGuid():N}",
            TransportName = "inmemory",
            NextAttemptAtUtc = t0,
            CreatedAtUtc = t0.AddSeconds(1)
        };
        await MongoTestFixture.SeedOutboxAsync(client, dbName, "aster_", [seedX2, seedY2], CancellationToken.None);

        var claimA2 = await store.Claim(2, TimeSpan.FromMinutes(5), ["inmemory"], CancellationToken.None);
        Assert.Equal(2, claimA2.Count);
        var tokenA2 = claimA2[0].LeaseToken;

        await MongoTestFixture.AdvanceClockAsync(client, dbName, "aster_", TimeSpan.FromMinutes(10), [seedX2.DeliveryId, seedY2.DeliveryId], CancellationToken.None);

        var claimB2 = await store.Claim(1, TimeSpan.FromMinutes(5), ["inmemory"], CancellationToken.None);
        var bItem2 = Assert.Single(claimB2);
        Assert.Equal(seedX2.DeliveryId, bItem2.DeliveryId);

        Assert.True(await store.MarkPublished(seedX2.DeliveryId, bItem2.LeaseToken, CancellationToken.None));
        await outboxColl.UpdateOneAsync(
            new BsonDocument("_id", new BsonBinaryData(seedX2.DeliveryId, GuidRepresentation.Standard)),
            new BsonDocument("$set", new BsonDocument("publishedAtUtc", new BsonDateTime(DateTime.UtcNow.AddMinutes(5)))),
            cancellationToken: CancellationToken.None);

        var lostA2 = await batchStore.MarkPublishedBatch(
            [new OutboxLeaseRef(seedX2.DeliveryId, tokenA2), new OutboxLeaseRef(seedY2.DeliveryId, tokenA2)],
            CancellationToken.None);
        Assert.Equal([seedX2.DeliveryId], lostA2.ToArray());

        var snapY2 = await MongoTestFixture.ReadDeliveryAsync(client, dbName, "aster_", seedY2.DeliveryId, CancellationToken.None);
        Assert.NotNull(snapY2);
        Assert.Equal(OutboxDeliveryStatus.Published, snapY2.Status);
    }

    [Fact]
    public async Task Claim_Step2AndStep3_UseCausalConsistentSessionAndMajorityRead()
    {
        var dbName = fixture.CreateDatabaseName();
        using var observedClient = fixture.CreateObservedClient(out var commands);
        using var sp = fixture.BuildServiceProvider(dbName, client: observedClient);
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        var seeds = new[]
        {
            new Aster.Messaging.Persistence.ConformanceTests.OutboxSeed
            {
                MessageId = $"causal-1-{Guid.NewGuid():N}",
                TransportName = "inmemory",
                NextAttemptAtUtc = DateTime.UtcNow.AddSeconds(-5)
            },
            new Aster.Messaging.Persistence.ConformanceTests.OutboxSeed
            {
                MessageId = $"causal-2-{Guid.NewGuid():N}",
                TransportName = "inmemory",
                NextAttemptAtUtc = DateTime.UtcNow.AddSeconds(-5)
            }
        };
        await MongoTestFixture.SeedOutboxAsync(observedClient, dbName, "aster_", seeds, CancellationToken.None);

        while (commands.TryDequeue(out _)) { }

        var store = sp.GetRequiredService<IOutboxStore>();
        var claimed = await store.Claim(10, TimeSpan.FromMinutes(5), ["inmemory"], CancellationToken.None);
        Assert.Equal(2, claimed.Count);

        var captured = commands.ToList();
        var updateCmd = captured.FirstOrDefault(c => c.Contains("update") && c["update"].AsString == "aster_outbox");
        var step3FindCmd = captured.FirstOrDefault(c =>
            c.Contains("find") &&
            c["find"].AsString == "aster_outbox" &&
            c.TryGetValue("filter", out var f) &&
            f is BsonDocument fd &&
            fd.Contains("leaseToken"));

        Assert.NotNull(updateCmd);
        Assert.NotNull(step3FindCmd);
        Assert.True(updateCmd.TryGetValue("lsid", out var updateLsid));
        Assert.True(step3FindCmd.TryGetValue("lsid", out var findLsid));
        Assert.Equal(updateLsid, findLsid);

        Assert.True(step3FindCmd.TryGetValue("readConcern", out var rc));
        var rcDoc = rc.AsBsonDocument;
        Assert.Equal("majority", rcDoc["level"].AsString);
        Assert.True(rcDoc.Contains("afterClusterTime"));
    }

    [Fact]
    public async Task Claim_PoisonPill_DoesNotBreakBatchAndDeadLetters()
    {
        var dbName = fixture.CreateDatabaseName();
        using var client = fixture.CreateClient();
        var counter = new AtomicCounter();
        var allDelivered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(client);
        services.AddSingleton(counter);
        services.AddSingleton(allDelivered);
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("inmemory");
            m.AddMessageContract<ItOrderCreated>();
            m.AddConsumer<PoisonPillValidConsumer>();
            m.ConfigureEndpoint<PoisonPillValidConsumer>(e => e.Name = "poison-pill-ep");
        });
        services.AddAsterMongoMessaging(o =>
        {
            o.DatabaseName = dbName;
            o.DefaultTransport = "inmemory";
        });
        services.AddAsterOutboxDispatcher(o =>
        {
            o.BatchSize = 20;
            o.PollInterval = TimeSpan.FromMilliseconds(20);
        });

        using (var spSetup = fixture.BuildServiceProvider(
            dbName,
            client: client,
            configureMessaging: m => m.AddMessageContract<ItOrderCreated>()))
        {
            await MongoTestFixture.StartHostedServicesAsync(spSetup, CancellationToken.None);

            var outboxColl = client.GetDatabase(dbName)
                .GetCollection<RawBsonDocument>("aster_outbox")
                .WithWriteConcern(WriteConcern.WMajority);

            var now = DateTime.UtcNow.AddSeconds(-30);
            var idMissingTransport = Guid.NewGuid();
            var idIntTransport = Guid.NewGuid();
            var idArrayTransport = Guid.NewGuid();
            var idBadDest = Guid.NewGuid();

            var poisonDocs = new[]
            {
                new BsonDocument
                {
                    ["_id"] = new BsonBinaryData(idMissingTransport, GuidRepresentation.Standard),
                    ["outboxMessageId"] = new BsonBinaryData(Guid.NewGuid(), GuidRepresentation.Standard),
                    ["status"] = 0,
                    ["destination"] = "publish:it.order.created.v1/v1",
                    ["attemptCount"] = 0,
                    ["nextAttemptAtUtc"] = new BsonDateTime(now.AddSeconds(-4)),
                    ["createdAtUtc"] = new BsonDateTime(now.AddSeconds(-4))
                },
                new BsonDocument
                {
                    ["_id"] = new BsonBinaryData(idIntTransport, GuidRepresentation.Standard),
                    ["outboxMessageId"] = new BsonBinaryData(Guid.NewGuid(), GuidRepresentation.Standard),
                    ["status"] = 0,
                    ["transportName"] = 123,
                    ["destination"] = "publish:it.order.created.v1/v1",
                    ["attemptCount"] = 0,
                    ["nextAttemptAtUtc"] = new BsonDateTime(now.AddSeconds(-3)),
                    ["createdAtUtc"] = new BsonDateTime(now.AddSeconds(-3))
                },
                new BsonDocument
                {
                    ["_id"] = new BsonBinaryData(idArrayTransport, GuidRepresentation.Standard),
                    ["outboxMessageId"] = new BsonBinaryData(Guid.NewGuid(), GuidRepresentation.Standard),
                    ["status"] = 0,
                    ["transportName"] = new BsonArray { "inmemory" },
                    ["destination"] = "publish:it.order.created.v1/v1",
                    ["attemptCount"] = 0,
                    ["nextAttemptAtUtc"] = new BsonDateTime(now.AddSeconds(-2)),
                    ["createdAtUtc"] = new BsonDateTime(now.AddSeconds(-2))
                },
                new BsonDocument
                {
                    ["_id"] = new BsonBinaryData(idBadDest, GuidRepresentation.Standard),
                    ["outboxMessageId"] = new BsonBinaryData(Guid.NewGuid(), GuidRepresentation.Standard),
                    ["status"] = 0,
                    ["transportName"] = "inmemory",
                    ["destination"] = 456,
                    ["attemptCount"] = "bad",
                    ["nextAttemptAtUtc"] = new BsonDateTime(now.AddSeconds(-1)),
                    ["createdAtUtc"] = new BsonDateTime(now.AddSeconds(-1)),
                    ["env"] = "not-a-document"
                }
            };

            var rawDocs = poisonDocs.Select(d => new RawBsonDocument(d.ToBson())).ToList();
            try
            {
                await outboxColl.InsertManyAsync(rawDocs, cancellationToken: CancellationToken.None);
            }
            finally
            {
                foreach (var raw in rawDocs)
                {
                    raw.Dispose();
                }
            }

            using (var scope = spSetup.CreateScope())
            {
                var publisher = scope.ServiceProvider.GetRequiredService<IMongoOutboxPublisher>();
                using var session = await client.StartSessionAsync(cancellationToken: CancellationToken.None);
                session.StartTransaction();
                await publisher.EnqueueAsync(session, new ItOrderCreated("valid-after-poison"), cancellationToken: CancellationToken.None);
                await session.CommitTransactionAsync(CancellationToken.None);
            }

            // Direct Claim must not throw and must return the valid doc alongside the corrupt-destination doc (as sentinel).
            var store = spSetup.GetRequiredService<IOutboxStore>();
            var claimed = await store.Claim(10, TimeSpan.FromSeconds(30), ["inmemory"], CancellationToken.None);
            Assert.Contains(claimed, c => c.Envelope.MessageType == "it.order.created.v1");
            Assert.DoesNotContain(claimed, c => c.DeliveryId == idArrayTransport);
            var poisonClaim = claimed.Single(c => c.DeliveryId == idBadDest);
            Assert.Equal(string.Empty, poisonClaim.Destination);
            Assert.Equal(string.Empty, poisonClaim.Envelope.MessageId);

            foreach (var c in claimed)
            {
                Assert.True(await store.ReleaseLease(c.DeliveryId, c.LeaseToken, CancellationToken.None));
            }

            await MongoTestFixture.StopHostedServicesAsync(spSetup, CancellationToken.None);

            // End-to-end dispatcher dead-letters poison doc and publishes valid doc without blocking.
            await using var sp = services.BuildServiceProvider();
            await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);
            try
            {
                await allDelivered.Task.WaitAsync(TimeSpan.FromSeconds(15));
                Assert.Equal(1, counter.Value);

                var deadline = DateTime.UtcNow.AddSeconds(10);
                Aster.Messaging.Persistence.ConformanceTests.DeliverySnapshot? badDestSnap = null;
                while (DateTime.UtcNow < deadline)
                {
                    badDestSnap = await MongoTestFixture.ReadDeliveryAsync(client, dbName, "aster_", idBadDest, CancellationToken.None);
                    if (badDestSnap?.Status == OutboxDeliveryStatus.DeadLettered)
                    {
                        break;
                    }
                    await Task.Delay(25);
                }

                Assert.NotNull(badDestSnap);
                Assert.Equal(OutboxDeliveryStatus.DeadLettered, badDestSnap.Status);
                Assert.Equal("invalid-envelope", badDestSnap.LastError);

                var validSnap = await client.GetDatabase(dbName).GetCollection<BsonDocument>("aster_outbox")
                    .Find(new BsonDocument { ["env.type"] = "it.order.created.v1", ["status"] = (int)OutboxDeliveryStatus.Published })
                    .FirstOrDefaultAsync(CancellationToken.None);
                Assert.NotNull(validSnap);

                var arrayTransportDoc = await client.GetDatabase(dbName).GetCollection<RawBsonDocument>("aster_outbox")
                    .Find(new BsonDocument("_id", new BsonBinaryData(idArrayTransport, GuidRepresentation.Standard)))
                    .FirstOrDefaultAsync(CancellationToken.None);
                Assert.NotNull(arrayTransportDoc);
                using (arrayTransportDoc)
                {
                    Assert.Equal((int)OutboxDeliveryStatus.Pending, arrayTransportDoc["status"].AsInt32);
                    Assert.Equal(0, arrayTransportDoc["attemptCount"].AsInt32);
                }
            }
            finally
            {
                await MongoTestFixture.StopHostedServicesAsync(sp, CancellationToken.None);
            }
        }
    }

    [Fact]
    public async Task CancelScheduled_UsesIxEnvId_NoCollScan()
    {
        var dbName = fixture.CreateDatabaseName();
        using var observedClient = fixture.CreateObservedClient(out var commands);
        using var sp = fixture.BuildServiceProvider(
            dbName,
            client: observedClient,
            configureMessaging: m => m.AddMessageContract<ItOrderCreated>());
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        var targetMsgId = $"cancel-ix-{Guid.NewGuid():N}";
        using (var scope = sp.CreateScope())
        {
            var publisher = scope.ServiceProvider.GetRequiredService<IMongoOutboxPublisher>();
            using var session = await observedClient.StartSessionAsync(cancellationToken: CancellationToken.None);
            session.StartTransaction();
            await publisher.EnqueueAsync(
                session,
                new ItOrderCreated("sched-1"),
                new MongoOutboxPublishOptions
                {
                    MessageId = targetMsgId,
                    NotBefore = DateTimeOffset.UtcNow.AddMinutes(10)
                },
                CancellationToken.None);
            for (var i = 0; i < 25; i++)
            {
                await publisher.EnqueueAsync(
                    session,
                    new ItOrderCreated($"other-{i}"),
                    new MongoOutboxPublishOptions { NotBefore = DateTimeOffset.UtcNow.AddMinutes(10) },
                    CancellationToken.None);
            }
            await session.CommitTransactionAsync(CancellationToken.None);
        }

        while (commands.TryDequeue(out _)) { }

        var admin = sp.GetRequiredService<IOutboxAdmin>();
        Assert.True(await admin.CancelScheduled(targetMsgId, CancellationToken.None));

        var findByEnvIdCmd = commands.FirstOrDefault(c =>
            c.Contains("find") &&
            c["find"].AsString == "aster_outbox" &&
            c.TryGetValue("filter", out var f) &&
            f is BsonDocument fd &&
            fd.Contains("env.id"));
        Assert.NotNull(findByEnvIdCmd);

        var explainable = new BsonDocument(findByEnvIdCmd);
        explainable.Remove("$db");
        explainable.Remove("lsid");
        explainable.Remove("$clusterTime");
        explainable.Remove("readConcern");
        explainable.Remove("$readPreference");
        explainable.Remove("txnNumber");
        explainable.Remove("startTransaction");
        explainable.Remove("autocommit");

        var explainRes = await observedClient.GetDatabase(dbName).RunCommandAsync<BsonDocument>(
            new BsonDocument { ["explain"] = explainable, ["verbosity"] = "executionStats" },
            cancellationToken: CancellationToken.None);
        var explainJson = explainRes.ToJson();
        Assert.DoesNotContain("\"COLLSCAN\"", explainJson, StringComparison.Ordinal);
        Assert.Contains("ix_env_id", explainJson, StringComparison.Ordinal);
    }

    [Fact]
    public async Task CancelScheduled_CommitUnknownResult_LogsEventId3612()
    {
        var dbName = fixture.CreateDatabaseName();
        var logs = new CapturingLoggerProvider();
        using var client = fixture.CreateClient();
        using var sp = fixture.BuildServiceProvider(
            dbName,
            client: client,
            loggerProvider: logs,
            configureMessaging: m => m.AddMessageContract<ItOrderCreated>());
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        var msgId = $"cancel-retry-{Guid.NewGuid():N}";
        using (var scope = sp.CreateScope())
        {
            var publisher = scope.ServiceProvider.GetRequiredService<IMongoOutboxPublisher>();
            using var session = await client.StartSessionAsync(cancellationToken: CancellationToken.None);
            session.StartTransaction();
            await publisher.EnqueueAsync(
                session,
                new ItOrderCreated("sched-retry"),
                new MongoOutboxPublishOptions
                {
                    MessageId = msgId,
                    NotBefore = DateTimeOffset.UtcNow.AddMinutes(10)
                },
                CancellationToken.None);
            await session.CommitTransactionAsync(CancellationToken.None);
        }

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

        await adminDb.RunCommandAsync<BsonDocument>(enableFailPoint, cancellationToken: CancellationToken.None);
        try
        {
            var admin = sp.GetRequiredService<IOutboxAdmin>();
            Assert.True(await admin.CancelScheduled(msgId, CancellationToken.None));
        }
        finally
        {
            await adminDb.RunCommandAsync<BsonDocument>(
                new BsonDocument { ["configureFailPoint"] = "failCommand", ["mode"] = "off" },
                cancellationToken: CancellationToken.None);
        }

        Assert.Equal(2, logs.Entries.Count(e => e.Level == LogLevel.Warning && e.EventId.Id == 3612));
        Assert.DoesNotContain(logs.Entries, e => e.EventId.Id == 3611);
    }

    [Fact]
    public async Task Startup_MismatchedClaimIndex_CreateIndexesTrue_FailsFast()
    {
        var dbName = fixture.CreateDatabaseName();
        var logs = new CapturingLoggerProvider();
        using var client = fixture.CreateClient();
        var db = client.GetDatabase(dbName);
        await db.CreateCollectionAsync("aster_outbox", cancellationToken: CancellationToken.None);
        await db.GetCollection<BsonDocument>("aster_outbox").Indexes.CreateOneAsync(
            new CreateIndexModel<BsonDocument>(
                new BsonDocumentIndexKeysDefinition<BsonDocument>(new BsonDocument("status", 1)),
                new CreateIndexOptions { Name = "ix_claim_v2" }),
            cancellationToken: CancellationToken.None);

        using var sp = fixture.BuildServiceProvider(
            dbName,
            configureMongo: o => o.CreateIndexes = true,
            client: client,
            loggerProvider: logs);

        var validator = sp.GetServices<IHostedService>().OfType<MongoMessagingStartupValidator>().Single();
        await Assert.ThrowsAsync<MessagingConfigurationException>(() =>
            validator.StartAsync(CancellationToken.None));

        Assert.Contains(logs.Entries, e => e.Level == LogLevel.Error && e.EventId.Id == 3606 && e.Message.Contains("ix_claim_v2", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Startup_LegacyClaimIndexPresent_CreateIndexesTrue_SucceedsWithWarning3608_AndDoesNotDrop()
    {
        var dbName = fixture.CreateDatabaseName();
        var logs = new CapturingLoggerProvider();
        using var client = fixture.CreateClient();
        var db = client.GetDatabase(dbName);
        await db.CreateCollectionAsync("aster_outbox", cancellationToken: CancellationToken.None);
        var coll = db.GetCollection<BsonDocument>("aster_outbox");
        await coll.Indexes.CreateOneAsync(
            new CreateIndexModel<BsonDocument>(
                new BsonDocumentIndexKeysDefinition<BsonDocument>(new BsonDocument
                {
                    ["status"] = 1,
                    ["nextAttemptAtUtc"] = 1,
                    ["createdAtUtc"] = 1
                }),
                new CreateIndexOptions<BsonDocument>
                {
                    Name = "ix_claim",
                    PartialFilterExpression = new BsonDocument("status", new BsonDocument("$lt", 2))
                }),
            cancellationToken: CancellationToken.None);

        using var sp = fixture.BuildServiceProvider(
            dbName,
            configureMongo: o => o.CreateIndexes = true,
            client: client,
            loggerProvider: logs);

        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        var indexes = await (await coll.Indexes.ListAsync(CancellationToken.None)).ToListAsync(CancellationToken.None);
        Assert.Contains(indexes, i => i["name"] == "ix_claim_v2");
        Assert.Contains(indexes, i => i["name"] == "ix_claim");

        var warn = Assert.Single(logs.Entries, e => e.Level == LogLevel.Warning && e.EventId.Id == 3608);
        Assert.Contains("ix_claim", warn.Message, StringComparison.Ordinal);
        Assert.Contains("ix_claim_v2", warn.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(MongoTestFixture.PasswordSentinel, warn.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Startup_LegacyClaimIndexPresent_CreateIndexesFalse_SucceedsWithWarning3608()
    {
        var dbName = fixture.CreateDatabaseName();
        var logs = new CapturingLoggerProvider();
        using var client = fixture.CreateClient();

        using (var spInit = fixture.BuildServiceProvider(dbName, configureMongo: o => o.CreateIndexes = true, client: client))
        {
            await MongoTestFixture.StartHostedServicesAsync(spInit, CancellationToken.None);
        }

        var coll = client.GetDatabase(dbName).GetCollection<BsonDocument>("aster_outbox");
        await coll.Indexes.CreateOneAsync(
            new CreateIndexModel<BsonDocument>(
                new BsonDocumentIndexKeysDefinition<BsonDocument>(new BsonDocument
                {
                    ["status"] = 1,
                    ["nextAttemptAtUtc"] = 1,
                    ["createdAtUtc"] = 1
                }),
                new CreateIndexOptions<BsonDocument>
                {
                    Name = "ix_claim",
                    PartialFilterExpression = new BsonDocument("status", new BsonDocument("$lt", 2))
                }),
            cancellationToken: CancellationToken.None);

        using var sp = fixture.BuildServiceProvider(
            dbName,
            configureMongo: o => o.CreateIndexes = false,
            client: client,
            loggerProvider: logs);

        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        var indexes = await (await coll.Indexes.ListAsync(CancellationToken.None)).ToListAsync(CancellationToken.None);
        Assert.Contains(indexes, i => i["name"] == "ix_claim_v2");
        Assert.Contains(indexes, i => i["name"] == "ix_claim");
        Assert.Contains(logs.Entries, e => e.Level == LogLevel.Warning && e.EventId.Id == 3608);
    }

    [Fact]
    public async Task Startup_ClaimIndexCreatedWithDoubles_CreateIndexesFalse_Succeeds()
    {
        var dbName = fixture.CreateDatabaseName();
        var logs = new CapturingLoggerProvider();
        using var client = fixture.CreateClient();
        var db = client.GetDatabase(dbName);
        await db.CreateCollectionAsync("aster_outbox", cancellationToken: CancellationToken.None);
        var coll = db.GetCollection<BsonDocument>("aster_outbox");

        await coll.Indexes.CreateManyAsync(
            [
                new CreateIndexModel<BsonDocument>(
                    new BsonDocumentIndexKeysDefinition<BsonDocument>(new BsonDocument
                    {
                        ["nextAttemptAtUtc"] = 1.0,
                        ["createdAtUtc"] = 1.0,
                        ["transportName"] = 1.0,
                        ["_id"] = 1.0
                    }),
                    new CreateIndexOptions<BsonDocument>
                    {
                        Name = "ix_claim_v2",
                        PartialFilterExpression = new BsonDocument("status", new BsonDocument("$lt", 2.0))
                    }),
                new CreateIndexModel<BsonDocument>(
                    new BsonDocumentIndexKeysDefinition<BsonDocument>(new BsonDocument("outboxMessageId", 1.0)),
                    new CreateIndexOptions { Name = "ix_msg" }),
                new CreateIndexModel<BsonDocument>(
                    new BsonDocumentIndexKeysDefinition<BsonDocument>(new BsonDocument("env.id", 1.0)),
                    new CreateIndexOptions { Name = "ix_env_id" }),
                new CreateIndexModel<BsonDocument>(
                    new BsonDocumentIndexKeysDefinition<BsonDocument>(new BsonDocument { ["status"] = 1.0, ["deadLetteredAtUtc"] = 1.0 }),
                    new CreateIndexOptions { Name = "ix_dlq" })
            ],
            cancellationToken: CancellationToken.None);

        using var sp = fixture.BuildServiceProvider(
            dbName,
            configureMongo: o => o.CreateIndexes = false,
            client: client,
            loggerProvider: logs);

        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);
        Assert.DoesNotContain(logs.Entries, e => e.Level == LogLevel.Error);
    }

    [Fact]
    public async Task Startup_ClaimIndexWrongKeyOrder_CreateIndexesFalse_Fails3603()
    {
        var dbName = fixture.CreateDatabaseName();
        var logs = new CapturingLoggerProvider();
        using var client = fixture.CreateClient();
        var db = client.GetDatabase(dbName);
        await db.CreateCollectionAsync("aster_outbox", cancellationToken: CancellationToken.None);
        var coll = db.GetCollection<BsonDocument>("aster_outbox");

        await coll.Indexes.CreateManyAsync(
            [
                new CreateIndexModel<BsonDocument>(
                    new BsonDocumentIndexKeysDefinition<BsonDocument>(new BsonDocument
                    {
                        ["nextAttemptAtUtc"] = 1.0,
                        ["transportName"] = 1.0,
                        ["createdAtUtc"] = 1.0,
                        ["_id"] = 1.0
                    }),
                    new CreateIndexOptions<BsonDocument>
                    {
                        Name = "ix_claim_v2",
                        PartialFilterExpression = new BsonDocument("status", new BsonDocument("$lt", 2.0))
                    }),
                new CreateIndexModel<BsonDocument>(
                    new BsonDocumentIndexKeysDefinition<BsonDocument>(new BsonDocument("outboxMessageId", 1.0)),
                    new CreateIndexOptions { Name = "ix_msg" }),
                new CreateIndexModel<BsonDocument>(
                    new BsonDocumentIndexKeysDefinition<BsonDocument>(new BsonDocument("env.id", 1.0)),
                    new CreateIndexOptions { Name = "ix_env_id" }),
                new CreateIndexModel<BsonDocument>(
                    new BsonDocumentIndexKeysDefinition<BsonDocument>(new BsonDocument { ["status"] = 1.0, ["deadLetteredAtUtc"] = 1.0 }),
                    new CreateIndexOptions { Name = "ix_dlq" })
            ],
            cancellationToken: CancellationToken.None);

        using var sp = fixture.BuildServiceProvider(
            dbName,
            configureMongo: o => o.CreateIndexes = false,
            client: client,
            loggerProvider: logs);

        var validator = sp.GetServices<IHostedService>().OfType<MongoMessagingStartupValidator>().Single();
        await Assert.ThrowsAsync<MessagingConfigurationException>(() => validator.StartAsync(CancellationToken.None));
        Assert.Contains(logs.Entries, e => e.Level == LogLevel.Error && e.EventId.Id == 3603);
    }

    [Fact]
    public async Task Startup_LegacyClaimIndexOnly_CreateIndexesFalse_Fails3603WithGuidance()
    {
        var dbName = fixture.CreateDatabaseName();
        var logs = new CapturingLoggerProvider();
        using var client = fixture.CreateClient();
        var db = client.GetDatabase(dbName);
        await db.CreateCollectionAsync("aster_outbox", cancellationToken: CancellationToken.None);
        var coll = db.GetCollection<BsonDocument>("aster_outbox");

        await coll.Indexes.CreateManyAsync(
            [
                new CreateIndexModel<BsonDocument>(
                    new BsonDocumentIndexKeysDefinition<BsonDocument>(new BsonDocument
                    {
                        ["status"] = 1,
                        ["nextAttemptAtUtc"] = 1,
                        ["createdAtUtc"] = 1
                    }),
                    new CreateIndexOptions<BsonDocument>
                    {
                        Name = "ix_claim",
                        PartialFilterExpression = new BsonDocument("status", new BsonDocument("$lt", 2))
                    }),
                new CreateIndexModel<BsonDocument>(
                    new BsonDocumentIndexKeysDefinition<BsonDocument>(new BsonDocument("outboxMessageId", 1)),
                    new CreateIndexOptions { Name = "ix_msg" }),
                new CreateIndexModel<BsonDocument>(
                    new BsonDocumentIndexKeysDefinition<BsonDocument>(new BsonDocument("env.id", 1)),
                    new CreateIndexOptions { Name = "ix_env_id" }),
                new CreateIndexModel<BsonDocument>(
                    new BsonDocumentIndexKeysDefinition<BsonDocument>(new BsonDocument { ["status"] = 1, ["deadLetteredAtUtc"] = 1 }),
                    new CreateIndexOptions { Name = "ix_dlq" })
            ],
            cancellationToken: CancellationToken.None);

        using var sp = fixture.BuildServiceProvider(
            dbName,
            configureMongo: o => o.CreateIndexes = false,
            client: client,
            loggerProvider: logs);

        var validator = sp.GetServices<IHostedService>().OfType<MongoMessagingStartupValidator>().Single();
        var ex = await Assert.ThrowsAsync<MessagingConfigurationException>(() => validator.StartAsync(CancellationToken.None));

        Assert.Contains("ix_claim_v2", ex.Message, StringComparison.Ordinal);
        Assert.Contains("ix_claim", ex.Message, StringComparison.Ordinal);
        Assert.Contains("CreateIndexes", ex.Message, StringComparison.Ordinal);
        Assert.Contains(logs.Entries, e => e.Level == LogLevel.Error && e.EventId.Id == 3603);
    }

    [Fact]
    public async Task Startup_MismatchedSecondaryIndex_CreateIndexesTrue_LogsWarning3607()
    {
        var dbName = fixture.CreateDatabaseName();
        var logs = new CapturingLoggerProvider();
        using var client = fixture.CreateClient();

        using (var spInit = fixture.BuildServiceProvider(dbName, client: client))
        {
            await MongoTestFixture.StartHostedServicesAsync(spInit, CancellationToken.None);
        }

        var coll = client.GetDatabase(dbName).GetCollection<BsonDocument>("aster_outbox");
        await coll.Indexes.DropOneAsync("ix_dlq", CancellationToken.None);
        await coll.Indexes.CreateOneAsync(
            new CreateIndexModel<BsonDocument>(
                new BsonDocumentIndexKeysDefinition<BsonDocument>(new BsonDocument("deadLetteredAtUtc", 1)),
                new CreateIndexOptions { Name = "ix_dlq" }),
            cancellationToken: CancellationToken.None);

        using var sp = fixture.BuildServiceProvider(
            dbName,
            configureMongo: o => o.CreateIndexes = true,
            client: client,
            loggerProvider: logs);

        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        Assert.Contains(logs.Entries, e => e.Level == LogLevel.Warning && e.EventId.Id == 3607 && e.Message.Contains("ix_dlq", StringComparison.Ordinal));
        Assert.DoesNotContain(logs.Entries, e => e.Level == LogLevel.Error);
    }

    [Fact]
    public async Task Startup_MismatchedTtlIndex_CreateIndexesTrue_FailsFast3609()
    {
        var dbName = fixture.CreateDatabaseName();
        var logs = new CapturingLoggerProvider();
        using var client = fixture.CreateClient();

        using (var spInit = fixture.BuildServiceProvider(dbName, client: client))
        {
            await MongoTestFixture.StartHostedServicesAsync(spInit, CancellationToken.None);
        }

        var coll = client.GetDatabase(dbName).GetCollection<BsonDocument>("aster_outbox");
        await coll.Indexes.CreateOneAsync(
            new CreateIndexModel<BsonDocument>(
                new BsonDocumentIndexKeysDefinition<BsonDocument>(new BsonDocument("publishedAtUtc", 1)),
                new CreateIndexOptions { Name = "ix_ttl_published", ExpireAfter = TimeSpan.FromHours(1) }),
            cancellationToken: CancellationToken.None);

        using var sp = fixture.BuildServiceProvider(
            dbName,
            configureMongo: o =>
            {
                o.CreateIndexes = true;
                o.PublishedOutboxRetention = TimeSpan.FromHours(2);
            },
            client: client,
            loggerProvider: logs);

        var validator = sp.GetServices<IHostedService>().OfType<MongoMessagingStartupValidator>().Single();
        var ex = await Assert.ThrowsAsync<MessagingConfigurationException>(() => validator.StartAsync(CancellationToken.None));

        Assert.Contains("ix_ttl_published", ex.Message, StringComparison.Ordinal);
        Assert.Contains(logs.Entries, e => e.Level == LogLevel.Error && e.EventId.Id == 3609 && e.Message.Contains("ix_ttl_published", StringComparison.Ordinal));
        Assert.DoesNotContain(logs.Entries, e => e.EventId.Id == 3602);

        var indexes = await (await coll.Indexes.ListAsync(CancellationToken.None)).ToListAsync(CancellationToken.None);
        var ttlIdx = indexes.Single(i => i["name"] == "ix_ttl_published");
        Assert.Equal(3600L, ttlIdx["expireAfterSeconds"].ToInt64());
    }

    [Fact]
    public async Task Claim_NonUuidPoisonId_SkipsAndLogsWarning3613_WithoutLeakingId()
    {
        var dbName = fixture.CreateDatabaseName();
        var logs = new CapturingLoggerProvider();
        using var client = fixture.CreateClient();

        using var sp = fixture.BuildServiceProvider(
            dbName,
            client: client,
            loggerProvider: logs,
            configureMessaging: m => m.AddMessageContract<ItOrderCreated>());
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        const string poisonSecretMarker = "poison-non-uuid-secret-id";
        var poisonBinaryId = new BsonBinaryData(
            System.Text.Encoding.UTF8.GetBytes(poisonSecretMarker),
            BsonBinarySubType.Binary);
        var outboxColl = client.GetDatabase(dbName)
            .GetCollection<RawBsonDocument>("aster_outbox")
            .WithWriteConcern(WriteConcern.WMajority);
        var now = DateTime.UtcNow.AddSeconds(-30);
        var poisonDoc = new BsonDocument
        {
            ["_id"] = poisonBinaryId,
            ["outboxMessageId"] = new BsonBinaryData(Guid.NewGuid(), GuidRepresentation.Standard),
            ["status"] = 0,
            ["transportName"] = "inmemory",
            ["destination"] = "publish:it.order.created.v1/v1",
            ["attemptCount"] = 0,
            ["nextAttemptAtUtc"] = new BsonDateTime(now),
            ["createdAtUtc"] = new BsonDateTime(now)
        };
        using (var raw = new RawBsonDocument(poisonDoc.ToBson()))
        {
            await outboxColl.InsertOneAsync(raw, cancellationToken: CancellationToken.None);
        }

        using (var scope = sp.CreateScope())
        {
            var publisher = scope.ServiceProvider.GetRequiredService<IMongoOutboxPublisher>();
            using var session = await client.StartSessionAsync(cancellationToken: CancellationToken.None);
            session.StartTransaction();
            await publisher.EnqueueAsync(session, new ItOrderCreated("valid-after-non-uuid"), cancellationToken: CancellationToken.None);
            await session.CommitTransactionAsync(CancellationToken.None);
        }

        var store = sp.GetRequiredService<IOutboxStore>();
        var claimed = await store.Claim(10, TimeSpan.FromSeconds(30), ["inmemory"], CancellationToken.None);
        Assert.Single(claimed);
        Assert.Equal("it.order.created.v1", claimed[0].Envelope.MessageType);

        var warn = Assert.Single(logs.Entries, e => e.Level == LogLevel.Warning && e.EventId.Id == 3613);
        Assert.Contains("aster_outbox", warn.Message, StringComparison.Ordinal);
        Assert.Contains("Recorded 1 non-UUID", warn.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(poisonSecretMarker, warn.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Claim_300NonBinDataPoisonDocs_DoesNotBlockValidClaim()
    {
        var dbName = fixture.CreateDatabaseName();
        var logs = new CapturingLoggerProvider();
        using var client = fixture.CreateClient();

        using var sp = fixture.BuildServiceProvider(
            dbName,
            client: client,
            loggerProvider: logs,
            configureMessaging: m => m.AddMessageContract<ItOrderCreated>());
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        var outboxColl = client.GetDatabase(dbName)
            .GetCollection<RawBsonDocument>("aster_outbox")
            .WithWriteConcern(WriteConcern.WMajority);
        var earlier = DateTime.UtcNow.AddMinutes(-10);
        var poisonBatch = new List<RawBsonDocument>(300);
        try
        {
            for (var i = 0; i < 300; i++)
            {
                var doc = new BsonDocument
                {
                    ["_id"] = i % 2 == 0 ? (BsonValue)$"poison-str-{i}" : ObjectId.GenerateNewId(),
                    ["outboxMessageId"] = new BsonBinaryData(Guid.NewGuid(), GuidRepresentation.Standard),
                    ["status"] = 0,
                    ["transportName"] = "inmemory",
                    ["destination"] = "publish:it.order.created.v1/v1",
                    ["attemptCount"] = 0,
                    ["nextAttemptAtUtc"] = new BsonDateTime(earlier.AddMilliseconds(i)),
                    ["createdAtUtc"] = new BsonDateTime(earlier.AddMilliseconds(i))
                };
                poisonBatch.Add(new RawBsonDocument(doc.ToBson()));
            }

            await outboxColl.InsertManyAsync(poisonBatch, cancellationToken: CancellationToken.None);
        }
        finally
        {
            foreach (var raw in poisonBatch)
            {
                raw.Dispose();
            }
        }

        using (var scope = sp.CreateScope())
        {
            var publisher = scope.ServiceProvider.GetRequiredService<IMongoOutboxPublisher>();
            using var session = await client.StartSessionAsync(cancellationToken: CancellationToken.None);
            session.StartTransaction();
            for (var i = 0; i < 5; i++)
            {
                await publisher.EnqueueAsync(session, new ItOrderCreated($"valid-300-{i}"), cancellationToken: CancellationToken.None);
            }

            await session.CommitTransactionAsync(CancellationToken.None);
        }

        var store = sp.GetRequiredService<IOutboxStore>();
        var claimed = await store.Claim(10, TimeSpan.FromSeconds(30), ["inmemory"], CancellationToken.None);
        Assert.Equal(5, claimed.Count);
        Assert.DoesNotContain(logs.Entries, e => e.EventId.Id == 3613);
    }

    [Fact]
    public async Task Startup_ConcurrentDropTtlIndex_IgnoresIndexNotFound()
    {
        var dbName = fixture.CreateDatabaseName();
        using var client = fixture.CreateClient();

        using (var spInit = fixture.BuildServiceProvider(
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
            await MongoTestFixture.StartHostedServicesAsync(spInit, CancellationToken.None);
        }

        using var sp1 = fixture.BuildServiceProvider(dbName, configureMongo: o => o.CreateIndexes = true, client: client);
        using var sp2 = fixture.BuildServiceProvider(dbName, configureMongo: o => o.CreateIndexes = true, client: client);

        var v1 = sp1.GetServices<IHostedService>().OfType<MongoMessagingStartupValidator>().Single();
        var v2 = sp2.GetServices<IHostedService>().OfType<MongoMessagingStartupValidator>().Single();

        using var barrier = new Barrier(2);
        await Task.WhenAll(
            Task.Run(async () =>
            {
                barrier.SignalAndWait();
                await v1.StartAsync(CancellationToken.None);
            }),
            Task.Run(async () =>
            {
                barrier.SignalAndWait();
                await v2.StartAsync(CancellationToken.None);
            }));

        var outboxIndexes = await (await client.GetDatabase(dbName).GetCollection<BsonDocument>("aster_outbox").Indexes.ListAsync(CancellationToken.None))
            .ToListAsync(CancellationToken.None);
        Assert.DoesNotContain(outboxIndexes, i => i["name"] == "ix_ttl_published");
    }

    [Fact]
    public async Task Startup_RetentionShorterThanDoubleRedelivery_LogsWarning3201()
    {
        var dbName = fixture.CreateDatabaseName();
        var logs = new CapturingLoggerProvider();
        using var client = fixture.CreateClient();

        using var sp = fixture.BuildServiceProvider(
            dbName,
            configureMongo: o =>
            {
                o.ReplayHorizon = TimeSpan.FromHours(1);
                o.ProcessedInboxRetention = TimeSpan.FromHours(4); // > ReplayHorizon (1h), < 2 * (1h + 2h) = 6h
            },
            configureServices: s => s.AddAsterMongoInbox(o => o.Consumers.Add(typeof(CountingOrderConsumer))),
            client: client,
            loggerProvider: logs,
            configureMessaging: m =>
            {
                m.AddConsumer<CountingOrderConsumer>();
                m.ConfigureEndpoint<CountingOrderConsumer>(e =>
                    e.Redelivery = new RedeliveryPolicyOptions
                    {
                        Intervals = { TimeSpan.FromHours(1), TimeSpan.FromHours(2) }
                    });
            });
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        Assert.Contains(logs.Entries, e => e.Level == LogLevel.Warning && e.EventId.Id == 3201);
    }

    [Fact]
    public async Task Enqueue_PastNotBefore_UsesServerMaxNow()
    {
        var dbName = fixture.CreateDatabaseName();
        using var client = fixture.CreateClient();
        using var sp = fixture.BuildServiceProvider(
            dbName,
            client: client,
            configureMessaging: m => m.AddMessageContract<ItOrderCreated>());
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        using (var scope = sp.CreateScope())
        {
            var publisher = scope.ServiceProvider.GetRequiredService<IMongoOutboxPublisher>();
            using var session = await client.StartSessionAsync(cancellationToken: CancellationToken.None);
            session.StartTransaction();
            await publisher.EnqueueAsync(
                session,
                new ItOrderCreated("past-not-before"),
                new MongoOutboxPublishOptions { NotBefore = DateTimeOffset.UtcNow.AddMinutes(-15) },
                CancellationToken.None);
            await session.CommitTransactionAsync(CancellationToken.None);
        }

        var doc = await client.GetDatabase(dbName).GetCollection<BsonDocument>("aster_outbox")
            .Find(FilterDefinition<BsonDocument>.Empty)
            .SingleAsync(CancellationToken.None);

        var created = doc["createdAtUtc"].ToUniversalTime();
        var nextAttempt = doc["nextAttemptAtUtc"].ToUniversalTime();
        Assert.True(nextAttempt >= created.AddMilliseconds(-5), $"Expected server $$NOW ({created:O}) rather than past NotBefore ({nextAttempt:O}).");
    }

    private static async Task InvokeInboxMiddlewareAsync(
        IServiceProvider rootServices,
        Type consumerType,
        string endpointName,
        MessageEnvelope envelope,
        CancellationToken ct)
    {
        using var scope = rootServices.CreateScope();
        var mw = scope.ServiceProvider.GetRequiredService<MongoInboxConsumeMiddleware>();
        var msg = JsonSerializer.Deserialize<ItOrderCreated>(envelope.Body.Span)!;
        var consumeCtx = new DefaultConsumeContext<ItOrderCreated>(
            msg,
            envelope,
            scope.ServiceProvider.GetRequiredService<IPublishEndpoint>(),
            scope.ServiceProvider.GetRequiredService<ISendEndpointProvider>(),
            new DeliveryInfo(1, 0, 1),
            ct);

        var middlewareCtx = new ConsumeMiddlewareContext(consumeCtx, consumerType, endpointName, "inmemory", scope.ServiceProvider);

        Func<Task> terminal = () =>
        {
            if (consumerType == typeof(CountingOrderConsumer))
            {
                return scope.ServiceProvider.GetRequiredService<AtomicCounter>().IncrementAsync();
            }

            if (consumerType == typeof(ThrowingOrderConsumer))
            {
                return scope.ServiceProvider.GetRequiredService<ThrowingOrderConsumer>().Consume(consumeCtx);
            }

            if (consumerType == typeof(SagaMutatingConsumer))
            {
                return scope.ServiceProvider.GetRequiredService<SagaMutatingConsumer>().HandleAsync(msg, ct);
            }

            return Task.CompletedTask;
        };

        await mw.Invoke(middlewareCtx, terminal).ConfigureAwait(false);
    }

    private static MessageEnvelope CreateEnvelope<T>(
        string messageId,
        T message,
        string? tenantId = null,
        string? headerValue = null)
    {
        var headers = headerValue is null
            ? new Dictionary<string, string>(StringComparer.Ordinal)
            : new Dictionary<string, string>(StringComparer.Ordinal) { ["x-secret"] = headerValue };

        return new MessageEnvelope(
            MessageId: messageId,
            MessageType: "it.order.created.v1",
            SchemaVersion: 1,
            ContentType: "application/json",
            CreatedAtUtc: DateTimeOffset.UtcNow,
            CorrelationId: null,
            CausationId: null,
            TraceParent: null,
            TenantId: tenantId,
            PartitionKey: null,
            Headers: new ReadOnlyDictionary<string, string>(headers),
            Body: JsonSerializer.SerializeToUtf8Bytes(message));
    }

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

    private sealed class ItSagaMarker;

    private sealed class CountingOrderConsumer : IConsumer<ItOrderCreated>
    {
        public Task Consume(ConsumeContext<ItOrderCreated> context) => Task.CompletedTask;
    }

    private sealed class PoisonPillValidConsumer(AtomicCounter counter, TaskCompletionSource allDelivered) : IConsumer<ItOrderCreated>
    {
        public async Task Consume(ConsumeContext<ItOrderCreated> context)
        {
            await counter.IncrementAsync();
            allDelivered.TrySetResult();
        }
    }

    private sealed class ThrowingOrderConsumer(
        IMongoConsumeSession mongoSession,
        IMongoClient client,
        IOptions<AsterMongoMessagingOptions> options,
        IMongoOutboxPublisher outbox) : IConsumer<ItOrderCreated>
    {
        public async Task Consume(ConsumeContext<ItOrderCreated> context)
        {
            var session = mongoSession.Session;
            var db = client.GetDatabase(options.Value.DatabaseName!);
            await db.GetCollection<BsonDocument>("biz_throws").InsertOneAsync(
                session,
                new BsonDocument("_id", context.Message.OrderId),
                cancellationToken: CancellationToken.None);
            await outbox.EnqueueAsync(session, context.Message, cancellationToken: context.CancellationToken);
            throw new InvalidOperationException("Simulated consumer failure after DB + outbox writes.");
        }
    }

    private sealed class SagaMutatingConsumer(ISagaStore sagaStore)
    {
        public async Task HandleAsync(ItOrderCreated message, CancellationToken ct)
        {
            await sagaStore.Insert(new SagaInstance<ItSagaState>(
                "order-saga",
                message.OrderId,
                SagaStates.Initial,
                new ItSagaState { Step = "started" },
                completedAtUtc: null,
                concurrencyToken: null), ct).ConfigureAwait(false);

            if (message.OrderId == "ABORT")
            {
                throw new InvalidOperationException("Abort saga + inbox transaction");
            }
        }
    }
}
