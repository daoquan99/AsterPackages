using System.Text;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.MongoDb;
using Aster.Messaging.Sagas;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Driver;
using MongoDB.Driver.Core.Bindings;
using Xunit;

namespace Aster.Messaging.Persistence.MongoDb.Tests;

public sealed class MongoDocumentAndPublisherUnitTests
{
    [Fact]
    public void Document_RoundTrip_GuidStandard()
    {
        var deliveryId = Guid.NewGuid();
        var leaseToken = Guid.NewGuid();
        var ts = new DateTimeOffset(2026, 6, 15, 10, 30, 0, TimeSpan.Zero);
        var payloadBytes = Encoding.UTF8.GetBytes("{\"orderId\":42,\"note\":\"$now\"}");

        var headers = new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["$dollarKey"] = "$NOW",
            ["traceparent"] = "00-1234567890abcdef-1234567890abcdef-01"
        };

        var envelope = new MessageEnvelope(
            MessageId: "msg-roundtrip-1",
            MessageType: "orders.created.v1",
            SchemaVersion: 2,
            ContentType: "application/json",
            CreatedAtUtc: ts,
            CorrelationId: "corr-1",
            CausationId: "cause-1",
            TraceParent: "00-abc-def-01",
            TenantId: "tenant-alpha",
            PartitionKey: "pk-1",
            Headers: headers,
            Body: payloadBytes);

        var upsertDoc = MongoDocumentMapper.BuildOutboxUpsertSetDocument(
            deliveryId: deliveryId,
            transportName: "$dollarTransport",
            destination: "publish:orders.created.v1",
            routingKey: "rk-1",
            envelope: envelope,
            notBeforeUtc: ts.AddMinutes(5));

        var rawEnvelopeDoc = MongoDocumentMapper.ToBsonEnvelope(envelope);
        Assert.True(rawEnvelopeDoc["payload"].IsBsonBinaryData);

        var simulatedClaimed = new BsonDocument
        {
            ["_id"] = new BsonBinaryData(deliveryId, GuidRepresentation.Standard),
            ["messageId"] = "msg-roundtrip-1",
            ["transportName"] = "rabbitmq",
            ["destination"] = "publish:orders.created.v1",
            ["routingKey"] = "rk-1",
            ["status"] = (int)OutboxDeliveryStatus.Leased,
            ["attemptCount"] = 3,
            ["createdAtUtc"] = ts.UtcDateTime,
            ["nextAttemptAtUtc"] = ts.UtcDateTime.AddSeconds(30),
            ["leaseUntilUtc"] = ts.UtcDateTime.AddSeconds(30),
            ["leaseToken"] = new BsonBinaryData(leaseToken, GuidRepresentation.Standard),
            ["publishedAtUtc"] = BsonNull.Value,
            ["deadLetteredAtUtc"] = BsonNull.Value,
            ["lastError"] = BsonNull.Value,
            ["env"] = rawEnvelopeDoc
        };

        Assert.Equal(BsonBinarySubType.UuidStandard, simulatedClaimed["_id"].AsBsonBinaryData.SubType);
        Assert.Equal(BsonBinarySubType.UuidStandard, simulatedClaimed["leaseToken"].AsBsonBinaryData.SubType);

        var claimed = MongoDocumentMapper.ReadClaimedDelivery(simulatedClaimed);

        Assert.Equal(deliveryId, claimed.DeliveryId);
        Assert.Equal(leaseToken, claimed.LeaseToken);
        Assert.Equal("rabbitmq", claimed.TransportName);
        Assert.Equal("publish:orders.created.v1", claimed.Destination);
        Assert.Equal("rk-1", claimed.RoutingKey);
        Assert.Equal(3, claimed.AttemptCount);
        Assert.Equal(envelope.MessageId, claimed.Envelope.MessageId);
        Assert.Equal(envelope.MessageType, claimed.Envelope.MessageType);
        Assert.Equal(envelope.TenantId, claimed.Envelope.TenantId);
        Assert.Equal(envelope.CorrelationId, claimed.Envelope.CorrelationId);
        Assert.Equal(envelope.CausationId, claimed.Envelope.CausationId);
        Assert.Equal(envelope.TraceParent, claimed.Envelope.TraceParent);
        Assert.Equal(envelope.PartitionKey, claimed.Envelope.PartitionKey);
        Assert.Equal(envelope.CreatedAtUtc, claimed.Envelope.CreatedAtUtc);
        Assert.Equal(envelope.SchemaVersion, claimed.Envelope.SchemaVersion);
        Assert.Equal(payloadBytes, claimed.Envelope.Body.ToArray());
        Assert.Equal("$NOW", claimed.Envelope.Headers["$dollarKey"]);
        Assert.Equal("00-1234567890abcdef-1234567890abcdef-01", claimed.Envelope.Headers["traceparent"]);

        // Pipeline $literal wrapper keeps $ strings and nested docs harmless inside aggregation pipeline updates.
        Assert.True(upsertDoc["transportName"].IsBsonDocument);
        Assert.Equal("$dollarTransport", upsertDoc["transportName"].AsBsonDocument["$literal"].AsString);
        Assert.True(upsertDoc["env"].IsBsonDocument);
        Assert.Equal(rawEnvelopeDoc, upsertDoc["env"].AsBsonDocument["$literal"].AsBsonDocument);
    }

    [Fact]
    public async Task Enqueue_NoTransaction_Throws()
    {
        using var client = new MongoClient("mongodb://localhost:27017");
        var publisher = CreatePublisher(client);
        var session = new StubClientSessionHandle(client, isInTransaction: false);

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            publisher.EnqueueAsync(session, new SampleOrderMessage("ord-1"), cancellationToken: CancellationToken.None));
    }

    [Fact]
    public async Task Enqueue_ForeignClientSession_Throws()
    {
        using var configuredClient = new MongoClient("mongodb://localhost:27017");
        using var foreignClient = new MongoClient("mongodb://127.0.0.1:27017");
        var publisher = CreatePublisher(configuredClient);
        var foreignSession = new StubClientSessionHandle(foreignClient, isInTransaction: true);

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            publisher.EnqueueAsync(foreignSession, new SampleOrderMessage("ord-1"), cancellationToken: CancellationToken.None));
    }

    [Fact]
    public async Task MarkPublishedBatch_InputValidation_Bounds()
    {
        using var client = new MongoClient("mongodb://localhost:27017");
        var store = CreateOutboxStore(client);

        await Assert.ThrowsAsync<ArgumentNullException>(() =>
            store.MarkPublishedBatch(null!, CancellationToken.None));

        var emptyResult = await store.MarkPublishedBatch([], CancellationToken.None);
        Assert.Empty(emptyResult);

        var oversized = Enumerable.Range(0, 5001)
            .Select(_ => new OutboxLeaseRef(Guid.NewGuid(), Guid.NewGuid()))
            .ToArray();

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            store.MarkPublishedBatch(oversized, CancellationToken.None));
    }

    [Fact]
    public async Task Admin_InputValidation_Bounds()
    {
        using var client = new MongoClient("mongodb://localhost:27017");
        IOutboxAdmin admin = CreateOutboxStore(client);

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => admin.GetDeadLettered(0, CancellationToken.None));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => admin.GetDeadLettered(1001, CancellationToken.None));

        await Assert.ThrowsAsync<ArgumentNullException>(() => admin.Replay(null!, CancellationToken.None));
        var tooMany = Enumerable.Range(0, 1001).Select(_ => Guid.NewGuid()).ToArray();
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => admin.Replay(tooMany, CancellationToken.None));

        await Assert.ThrowsAnyAsync<ArgumentException>(() => admin.CancelScheduled("", CancellationToken.None));
        await Assert.ThrowsAnyAsync<ArgumentException>(() => admin.CancelScheduled("   ", CancellationToken.None));
    }

    [Fact]
    public async Task Saga_DataExceeds1MiB_ThrowsSagaDataTooLargeException()
    {
        using var client = new MongoClient("mongodb://localhost:27017");
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging();
        services.AddSingleton<IMongoClient>(client);
        services.AddAsterMongoMessaging(o => o.DatabaseName = "aster_saga_size_unit");
        services.AddAsterMongoSagaStore(o => o.Sagas.Add(typeof(LargeSagaState)));

        using var sp = services.BuildServiceProvider();
        using var scope = sp.CreateScope();
        var sagaStore = scope.ServiceProvider.GetRequiredService<ISagaStore>();

        Assert.True(sagaStore.CanStore(typeof(LargeSagaState)));
        Assert.False(sagaStore.CanStore(typeof(UnregisteredSagaState)));

        var huge = new LargeSagaState { Payload = new string('x', (1024 * 1024) + 128) };
        var instance = new SagaInstance<LargeSagaState>(
            "large-saga",
            "corr-huge",
            "Active",
            huge,
            completedAtUtc: null,
            concurrencyToken: 1L,
            tenantId: null);

        await Assert.ThrowsAsync<SagaDataTooLargeException>(() =>
            sagaStore.Insert(instance, CancellationToken.None));

        await Assert.ThrowsAsync<SagaDataTooLargeException>(() =>
            sagaStore.Update(instance, CancellationToken.None));
    }

    private static MongoOutboxPublisher CreatePublisher(IMongoClient client)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging();
        services.AddSingleton(client);
        services.AddAsterMongoMessaging(o =>
        {
            o.DatabaseName = "aster_pub_unit";
            o.DefaultTransport = "inmemory";
        });
        using var sp = services.BuildServiceProvider();
        return (MongoOutboxPublisher)sp.GetRequiredService<IMongoOutboxPublisher>();
    }

    private static MongoOutboxStore CreateOutboxStore(IMongoClient client)
    {
        var options = Options.Create(new AsterMongoMessagingOptions
        {
            DatabaseName = "aster_store_unit",
            DefaultTransport = "inmemory"
        });
        return new MongoOutboxStore(client, options, TimeProvider.System, NullLogger<MongoOutboxStore>.Instance, hooks: null);
    }

    [AsterMessage("unit.order.v1")]
    private sealed record SampleOrderMessage(string OrderId);

    private sealed class LargeSagaState
    {
        public string? Payload { get; set; }
    }

    private sealed class UnregisteredSagaState
    {
        public string? Payload { get; set; }
    }
}

internal sealed class StubClientSessionHandle(IMongoClient client, bool isInTransaction) : IClientSessionHandle
{
    public IMongoClient Client => client;
    public bool IsInTransaction => isInTransaction;
    public ICoreSessionHandle WrappedCoreSession => throw new NotSupportedException();
    public BsonDocument ClusterTime => throw new NotSupportedException();
    public BsonTimestamp OperationTime => throw new NotSupportedException();
    public ClientSessionOptions Options => new();
    public IServerSession ServerSession => throw new NotSupportedException();
    public bool IsImplicit => false;

    public void Dispose() { }
    public void AbortTransaction(CancellationToken cancellationToken = default) { }
    public Task AbortTransactionAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
    public void AdvanceClusterTime(BsonDocument newClusterTime) { }
    public void AdvanceOperationTime(BsonTimestamp newOperationTime) { }
    public void CommitTransaction(CancellationToken cancellationToken = default) { }
    public Task CommitTransactionAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
    public IClientSessionHandle Fork() => this;
    public void StartTransaction(TransactionOptions? transactionOptions = null) { }
    public TResult WithTransaction<TResult>(Func<IClientSessionHandle, CancellationToken, TResult> callback, TransactionOptions? transactionOptions = null, CancellationToken cancellationToken = default)
        => throw new NotSupportedException();
    public Task<TResult> WithTransactionAsync<TResult>(Func<IClientSessionHandle, CancellationToken, Task<TResult>> callback, TransactionOptions? transactionOptions = null, CancellationToken cancellationToken = default)
        => throw new NotSupportedException();
}
