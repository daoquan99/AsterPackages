using Aster.Messaging;
using Aster.Messaging.Persistence.MongoDb;
using Microsoft.Extensions.DependencyInjection;
using MongoDB.Bson;
using MongoDB.Driver;
using Xunit;

namespace Aster.Messaging.Persistence.MongoDb.Tests;

public sealed class MongoOutboxBatchEnqueueUnitTests
{
    [Fact]
    public async Task EnqueueBatchAsync_NullAndBoundsValidation_Throws()
    {
        using var client = new MongoClient("mongodb://localhost:27017");
        var publisher = CreatePublisher(client);
        var session = new StubClientSessionHandle(client, isInTransaction: true);

        await Assert.ThrowsAsync<ArgumentNullException>(() =>
            publisher.EnqueueBatchAsync<SampleBatchMessage>(null!, [new SampleBatchMessage("ord-1")]));
        await Assert.ThrowsAsync<ArgumentNullException>(() =>
            publisher.EnqueueBatchAsync<SampleBatchMessage>(session, null!));

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            publisher.EnqueueBatchAsync(session, Array.Empty<SampleBatchMessage>()));

        var oversized = Enumerable.Range(0, 1001)
            .Select(i => new SampleBatchMessage($"ord-{i}"))
            .ToArray();
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            publisher.EnqueueBatchAsync(session, oversized));
    }

    [Fact]
    public async Task EnqueueBatchAsync_NoTransaction_And_ForeignSession_Throw()
    {
        using var client = new MongoClient("mongodb://localhost:27017");
        using var foreignClient = new MongoClient("mongodb://127.0.0.1:27017");
        var publisher = CreatePublisher(client);

        var noTxSession = new StubClientSessionHandle(client, isInTransaction: false);
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            publisher.EnqueueBatchAsync(noTxSession, [new SampleBatchMessage("ord-1")]));

        var foreignSession = new StubClientSessionHandle(foreignClient, isInTransaction: true);
        await Assert.ThrowsAsync<ArgumentException>(() =>
            publisher.EnqueueBatchAsync(foreignSession, [new SampleBatchMessage("ord-1")]));
    }

    [Fact]
    public async Task EnqueueBatchAsync_ValidationFailureOnOneItem_ThrowsBeforeDatabaseWrite()
    {
        using var client = new MongoClient("mongodb://localhost:27017");
        var publisher = CreatePublisher(client);
        var session = new StubClientSessionHandle(client, isInTransaction: true);

        // StubClientSessionHandle throws NotSupportedException on WrappedCoreSession if BulkWriteAsync were ever reached.
        // All validation errors must throw before calling BulkWriteAsync.
        SampleBatchMessage[] withNull = [new("ord-0"), null!, new("ord-2")];
        await Assert.ThrowsAsync<ArgumentNullException>(() =>
            publisher.EnqueueBatchAsync(session, withNull));

        SampleBatchMessage[] batch = [new("ord-0"), new("ord-1"), new("ord-2")];
        await Assert.ThrowsAsync<ArgumentException>(() =>
            publisher.EnqueueBatchAsync(
                session,
                batch,
                m => m.OrderId == "ord-1"
                    ? new MongoOutboxPublishOptions { Transports = { "unknown-transport" } }
                    : null));

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            publisher.EnqueueBatchAsync(
                session,
                batch,
                m => m.OrderId == "ord-2"
                    ? new MongoOutboxPublishOptions { NotBefore = DateTimeOffset.UtcNow.AddDays(366) }
                    : null));

        await Assert.ThrowsAsync<ArgumentException>(() =>
            publisher.EnqueueBatchAsync(
                session,
                batch,
                m => m.OrderId == "ord-1"
                    ? new MongoOutboxPublishOptions { Headers = { ["aster-reserved"] = "bad" } }
                    : null));

        await Assert.ThrowsAsync<ArgumentException>(() =>
            publisher.EnqueueBatchAsync(
                session,
                batch,
                _ => new MongoOutboxPublishOptions { MessageId = "dup-id" }));
    }

    [Fact]
    public void NewBatchSequentialGuid_ProducesMonotonicUuidStandardOrder()
    {
        const long unixMs = 1_796_256_000_000L;
        var guids = new Guid[1000];
        var bsons = new BsonBinaryData[1000];

        for (var i = 0; i < guids.Length; i++)
        {
            guids[i] = MongoValidation.NewBatchSequentialGuid(unixMs, i);
            bsons[i] = MongoDocumentMapper.GuidToBson(guids[i]);
            Assert.Equal(BsonBinarySubType.UuidStandard, bsons[i].SubType);
            var bytes = guids[i].ToByteArray(bigEndian: true);
            Assert.Equal(7, bytes[6] >> 4);
            Assert.Equal(0x80, bytes[8] & 0xC0);
        }

        for (var i = 1; i < guids.Length; i++)
        {
            Assert.True(guids[i].CompareTo(guids[i - 1]) > 0);
            Assert.True(bsons[i].Bytes.AsSpan().SequenceCompareTo(bsons[i - 1].Bytes) > 0);
        }
    }

    private static MongoOutboxPublisher CreatePublisher(IMongoClient client)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<UnitDummyTransport>("inmemory");
            m.AddMessageContract<SampleBatchMessage>();
        });
        services.AddSingleton(client);
        services.AddAsterMongoMessaging(o =>
        {
            o.DatabaseName = "aster_batch_pub_unit";
            o.DefaultTransport = "inmemory";
        });
        using var sp = services.BuildServiceProvider();
        return (MongoOutboxPublisher)sp.GetRequiredService<IMongoOutboxPublisher>();
    }

    [AsterMessage("unit.batch.order.v1")]
    private sealed record SampleBatchMessage(string OrderId);
}
