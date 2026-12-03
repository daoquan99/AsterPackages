using System.Collections.Concurrent;
using System.Globalization;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.MongoDb;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;
using MongoDB.Bson;
using MongoDB.Driver;
using Xunit;

namespace Aster.Messaging.Persistence.MongoDb.IntegrationTests;

[Collection("MongoDb")]
public sealed class MongoOutboxBatchEnqueueTests(MongoTestFixture fixture)
{
    [Fact]
    public async Task EnqueueBatch_AbortedTransaction_NoOutboxDocuments()
    {
        var dbName = fixture.CreateDatabaseName();
        using var client = fixture.CreateClient();
        using var sp = fixture.BuildServiceProvider(
            dbName,
            client: client,
            configureMessaging: m => m.AddMessageContract<BatchOrderCreated>());
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        var db = client.GetDatabase(dbName);
        var biz = db.GetCollection<BsonDocument>("orders");
        var outbox = db.GetCollection<BsonDocument>("aster_outbox");

        using (var scope = sp.CreateScope())
        {
            var publisher = scope.ServiceProvider.GetRequiredService<IMongoOutboxBatchPublisher>();
            using var session = await client.StartSessionAsync(cancellationToken: CancellationToken.None);
            session.StartTransaction();

            await biz.InsertOneAsync(session, new BsonDocument("_id", "order-batch-abort-1"), cancellationToken: CancellationToken.None);

            var events = Enumerable.Range(0, 20)
                .Select(i => new BatchOrderCreated($"order-abort-{i:D2}"))
                .ToArray();
            await publisher.EnqueueBatchAsync(session, events, cancellationToken: CancellationToken.None);

            await session.AbortTransactionAsync(CancellationToken.None);
        }

        Assert.Equal(0, await biz.CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty, cancellationToken: CancellationToken.None));
        Assert.Equal(0, await outbox.CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty, cancellationToken: CancellationToken.None));
    }

    [Fact]
    public async Task EnqueueBatch_Committed_AtomicWithBusinessDocument_SingleBulkRoundTrip()
    {
        var dbName = fixture.CreateDatabaseName();
        using var observedClient = fixture.CreateObservedClient(out var commands);
        using var sp = fixture.BuildServiceProvider(
            dbName,
            client: observedClient,
            configureMessaging: m => m.AddMessageContract<BatchOrderCreated>());
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        var db = observedClient.GetDatabase(dbName);
        var biz = db.GetCollection<BsonDocument>("orders");
        var outbox = db.GetCollection<BsonDocument>("aster_outbox");

        while (commands.TryDequeue(out _)) { }

        const int count = 25;
        using (var scope = sp.CreateScope())
        {
            var publisher = scope.ServiceProvider.GetRequiredService<IMongoOutboxBatchPublisher>();
            using var session = await observedClient.StartSessionAsync(cancellationToken: CancellationToken.None);
            session.StartTransaction();

            await biz.InsertOneAsync(session, new BsonDocument("_id", "order-batch-commit-1"), cancellationToken: CancellationToken.None);

            while (commands.TryDequeue(out _)) { }

            var events = Enumerable.Range(0, count)
                .Select(i => new BatchOrderCreated($"order-commit-{i:D2}"))
                .ToArray();
            await publisher.EnqueueBatchAsync(
                session,
                events,
                e => new MongoOutboxPublishOptions { MessageId = $"mongo-batch:{e.OrderId}" },
                CancellationToken.None);

            var outboxWriteCommands = commands
                .Count(c => c.Contains("update") && c["update"].AsString == "aster_outbox");
            Assert.Equal(1, outboxWriteCommands);

            await session.CommitTransactionAsync(CancellationToken.None);
        }

        Assert.Equal(1, await biz.CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty, cancellationToken: CancellationToken.None));
        Assert.Equal(count, await outbox.CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty, cancellationToken: CancellationToken.None));

        var docs = await outbox.Find(FilterDefinition<BsonDocument>.Empty).ToListAsync(CancellationToken.None);
        Assert.All(docs, doc =>
        {
            Assert.Equal(0, doc["status"].AsInt32);
            Assert.Equal("inmemory", doc["transportName"].AsString);
            Assert.Equal(BsonBinarySubType.UuidStandard, doc["_id"].AsBsonBinaryData.SubType);
            Assert.Equal(BsonBinarySubType.UuidStandard, doc["outboxMessageId"].AsBsonBinaryData.SubType);
            Assert.Equal(BsonType.DateTime, doc["createdAtUtc"].BsonType);
            Assert.Equal(BsonType.DateTime, doc["nextAttemptAtUtc"].BsonType);
        });
    }

    [Fact]
    public async Task EnqueueBatch_ValidationFailureOnOneItem_WritesZeroOutboxDocuments()
    {
        var dbName = fixture.CreateDatabaseName();
        using var client = fixture.CreateClient();
        using var sp = fixture.BuildServiceProvider(
            dbName,
            client: client,
            configureMessaging: m => m.AddMessageContract<BatchOrderCreated>());
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        var outbox = client.GetDatabase(dbName).GetCollection<BsonDocument>("aster_outbox");

        using (var scope = sp.CreateScope())
        {
            var publisher = scope.ServiceProvider.GetRequiredService<IMongoOutboxBatchPublisher>();
            using var session = await client.StartSessionAsync(cancellationToken: CancellationToken.None);
            session.StartTransaction();

            var events = Enumerable.Range(0, 5)
                .Select(i => new BatchOrderCreated($"err-{i}"))
                .ToArray();

            await Assert.ThrowsAsync<ArgumentException>(() =>
                publisher.EnqueueBatchAsync(
                    session,
                    events,
                    e => e.OrderId == "err-3"
                        ? new MongoOutboxPublishOptions { Transports = { "missing-transport" } }
                        : null,
                    CancellationToken.None));

            await session.AbortTransactionAsync(CancellationToken.None);
        }

        Assert.Equal(0, await outbox.CountDocumentsAsync(FilterDefinition<BsonDocument>.Empty, cancellationToken: CancellationToken.None));
    }

    [Fact]
    public async Task EnqueueBatch_PreservesOrder_AndDispatcherDrainsAll()
    {
        const int count = 50;
        var dbName = fixture.CreateDatabaseName();
        using var client = fixture.CreateClient();
        var consumed = new ConcurrentQueue<string>();
        var allConsumed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        using var sp = fixture.BuildServiceProvider(
            dbName,
            client: client,
            configureServices: services =>
            {
                services.AddSingleton(new DrainTracker(count, consumed, allConsumed));
                services.AddAsterOutboxDispatcher(o =>
                {
                    o.BatchSize = 20;
                    o.PollInterval = TimeSpan.FromMilliseconds(20);
                });
            },
            configureMessaging: m =>
            {
                m.AddMessageContract<BatchOrderCreated>();
                m.AddConsumer<MongoBatchDrainConsumer>();
                m.ConfigureEndpoint<MongoBatchDrainConsumer>(e => e.Name = "mongo-batch-drain");
            });

        // First validate ordering via IOutboxStore.Claim before starting dispatcher.
        using (var scope = sp.CreateScope())
        {
            var publisher = scope.ServiceProvider.GetRequiredService<IMongoOutboxBatchPublisher>();
            using var session = await client.StartSessionAsync(cancellationToken: CancellationToken.None);
            session.StartTransaction();

            var events = Enumerable.Range(0, count)
                .Select(i => new BatchOrderCreated(i.ToString("D4", CultureInfo.InvariantCulture)))
                .ToArray();

            await publisher.EnqueueBatchAsync(
                session,
                events,
                e => new MongoOutboxPublishOptions { MessageId = $"mongo-drain:{e.OrderId}" },
                CancellationToken.None);

            await session.CommitTransactionAsync(CancellationToken.None);
        }

        var store = sp.GetRequiredService<IOutboxStore>();
        var claimed = await store.Claim(count, TimeSpan.FromMinutes(1), ["inmemory"], CancellationToken.None);
        Assert.Equal(count, claimed.Count);
        for (var i = 0; i < count; i++)
        {
            Assert.Equal($"mongo-drain:{i:D4}", claimed[i].Envelope.MessageId);
            if (i > 0)
            {
                Assert.True(claimed[i].Envelope.CreatedAtUtc >= claimed[i - 1].Envelope.CreatedAtUtc);
            }

            Assert.True(await store.ReleaseLease(claimed[i].DeliveryId, claimed[i].LeaseToken, CancellationToken.None));
        }

        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);
        try
        {
            await allConsumed.Task.WaitAsync(TimeSpan.FromSeconds(30));

            var outbox = client.GetDatabase(dbName).GetCollection<BsonDocument>("aster_outbox");
            var publishedFilter = Builders<BsonDocument>.Filter.Eq("status", (int)OutboxDeliveryStatus.Published);
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(15);
            while (DateTime.UtcNow < deadline)
            {
                if (await outbox.CountDocumentsAsync(publishedFilter, cancellationToken: CancellationToken.None) == count)
                {
                    break;
                }

                await Task.Delay(25);
            }

            Assert.Equal(count, await outbox.CountDocumentsAsync(publishedFilter, cancellationToken: CancellationToken.None));
            Assert.Equal(count, consumed.Distinct().Count());
        }
        finally
        {
            await MongoTestFixture.StopHostedServicesAsync(sp, CancellationToken.None);
        }
    }

    [Fact]
    public async Task EnqueueBatch_PartialClaim_PreservesOrderAcrossSequentialClaims()
    {
        const int totalCount = 50;
        const int claimSize = 10;
        var dbName = fixture.CreateDatabaseName();
        using var client = fixture.CreateClient();
        using var sp = fixture.BuildServiceProvider(
            dbName,
            client: client,
            configureMessaging: m => m.AddMessageContract<BatchOrderCreated>());
        await MongoTestFixture.StartHostedServicesAsync(sp, CancellationToken.None);

        using (var scope = sp.CreateScope())
        {
            var publisher = scope.ServiceProvider.GetRequiredService<IMongoOutboxBatchPublisher>();
            using var session = await client.StartSessionAsync(cancellationToken: CancellationToken.None);
            session.StartTransaction();

            var events = Enumerable.Range(0, totalCount)
                .Select(i => new BatchOrderCreated(i.ToString("D4", CultureInfo.InvariantCulture)))
                .ToArray();

            await publisher.EnqueueBatchAsync(
                session,
                events,
                e => new MongoOutboxPublishOptions { MessageId = $"mongo-partial:{e.OrderId}" },
                CancellationToken.None);

            await session.CommitTransactionAsync(CancellationToken.None);
        }

        var store = sp.GetRequiredService<IOutboxStore>();
        var claimedIds = new List<string>(totalCount);
        for (var round = 0; round < totalCount / claimSize; round++)
        {
            var batch = await store.Claim(claimSize, TimeSpan.FromMinutes(5), ["inmemory"], CancellationToken.None);
            Assert.Equal(claimSize, batch.Count);
            claimedIds.AddRange(batch.Select(x => x.Envelope.MessageId));
        }

        Assert.Empty(await store.Claim(claimSize, TimeSpan.FromMinutes(5), ["inmemory"], CancellationToken.None));
        Assert.Equal(totalCount, claimedIds.Count);
        for (var i = 0; i < totalCount; i++)
        {
            Assert.Equal($"mongo-partial:{i:D4}", claimedIds[i]);
        }
    }

    [AsterMessage("it.batch.order.created.v1")]
    private sealed record BatchOrderCreated(string OrderId);

    private sealed class DrainTracker(int expected, ConcurrentQueue<string> consumed, TaskCompletionSource allDone)
    {
        private int _count;

        public void Record(string orderId)
        {
            consumed.Enqueue(orderId);
            if (Interlocked.Increment(ref _count) >= expected)
            {
                allDone.TrySetResult();
            }
        }
    }

    private sealed class MongoBatchDrainConsumer(DrainTracker tracker) : IConsumer<BatchOrderCreated>
    {
        public Task Consume(ConsumeContext<BatchOrderCreated> context)
        {
            tracker.Record(context.Message.OrderId);
            return Task.CompletedTask;
        }
    }
}
