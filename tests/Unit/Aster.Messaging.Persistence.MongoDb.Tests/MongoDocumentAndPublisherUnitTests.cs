using System.Text;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.MongoDb;
using Aster.Messaging.Sagas;
using Aster.Messaging.Transport;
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
        var outboxMessageId = Guid.NewGuid();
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
            outboxMessageId: outboxMessageId,
            transportName: "$dollarTransport",
            destination: "publish:orders.created.v1/v2",
            routingKey: "rk-1",
            envelope: envelope,
            notBeforeUtc: ts.AddMinutes(5));

        var rawEnvelopeDoc = MongoDocumentMapper.ToBsonEnvelope(envelope);
        Assert.Equal("msg-roundtrip-1", rawEnvelopeDoc["id"].AsString);
        Assert.Equal("orders.created.v1", rawEnvelopeDoc["type"].AsString);
        Assert.Equal(2, rawEnvelopeDoc["ver"].AsInt32);
        Assert.True(rawEnvelopeDoc["h"].IsBsonDocument);
        Assert.Equal("$NOW", rawEnvelopeDoc["h"].AsBsonDocument["$dollarKey"].AsString);
        Assert.True(rawEnvelopeDoc["body"].IsBsonBinaryData);

        var simulatedClaimed = new BsonDocument
        {
            ["_id"] = new BsonBinaryData(deliveryId, GuidRepresentation.Standard),
            ["outboxMessageId"] = new BsonBinaryData(outboxMessageId, GuidRepresentation.Standard),
            ["transportName"] = "rabbitmq",
            ["destination"] = "publish:orders.created.v1/v2",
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
        Assert.Equal(BsonBinarySubType.UuidStandard, simulatedClaimed["outboxMessageId"].AsBsonBinaryData.SubType);
        Assert.Equal(BsonBinarySubType.UuidStandard, simulatedClaimed["leaseToken"].AsBsonBinaryData.SubType);

        var claimed = MongoDocumentMapper.ReadClaimedDelivery(simulatedClaimed);

        Assert.Equal(deliveryId, claimed.DeliveryId);
        Assert.Equal(leaseToken, claimed.LeaseToken);
        Assert.Equal("rabbitmq", claimed.TransportName);
        Assert.Equal("publish:orders.created.v1/v2", claimed.Destination);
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
        Assert.Equal(outboxMessageId, MongoDocumentMapper.BsonToGuid(upsertDoc["outboxMessageId"]));

        var inboxId = MongoDocumentMapper.BuildInboxId("orders-ep", "rabbitmq", "msg-1");
        Assert.Equal(["c", "t", "m"], inboxId.Names.ToArray());
        Assert.Equal("orders-ep", inboxId["c"].AsString);
        Assert.Equal("rabbitmq", inboxId["t"].AsString);
        Assert.Equal("msg-1", inboxId["m"].AsString);

        var sagaId = MongoDocumentMapper.BuildSagaId("order-saga", "corr-99");
        Assert.Equal(["s", "c"], sagaId.Names.ToArray());
        Assert.Equal("order-saga", sagaId["s"].AsString);
        Assert.Equal("corr-99", sagaId["c"].AsString);
    }

    [Fact]
    public void ReadEnvelope_CorruptedDocument_ReturnsInvalidSentinel()
    {
        var corrupted = new BsonDocument { ["id"] = 123 };
        var env = MongoDocumentMapper.ReadEnvelope(corrupted);
        Assert.Equal(string.Empty, env.MessageId);
        Assert.Equal(string.Empty, env.MessageType);
        Assert.Equal(0, env.SchemaVersion);
    }

    [Fact]
    public void BuildOutboxUpsertSetDocument_NextAttemptAtUtc_UsesServerMaxExpression()
    {
        var envelope = new MessageEnvelope(
            MessageId: "msg-nb-1",
            MessageType: "orders.created.v1",
            SchemaVersion: 1,
            ContentType: "application/json",
            CreatedAtUtc: DateTimeOffset.UtcNow,
            CorrelationId: null,
            CausationId: null,
            TraceParent: null,
            TenantId: null,
            PartitionKey: null,
            Headers: new Dictionary<string, string>(StringComparer.Ordinal),
            Body: Array.Empty<byte>());

        var immediateDoc = MongoDocumentMapper.BuildOutboxUpsertSetDocument(
            Guid.NewGuid(),
            Guid.NewGuid(),
            "inmemory",
            "publish:orders.created.v1/v1",
            null,
            envelope,
            notBeforeUtc: null);
        Assert.Equal(BsonType.String, immediateDoc["nextAttemptAtUtc"].BsonType);
        Assert.Equal("$$NOW", immediateDoc["nextAttemptAtUtc"].AsString);

        var scheduledTs = new DateTimeOffset(2026, 12, 2, 14, 0, 0, TimeSpan.Zero);
        var scheduledDoc = MongoDocumentMapper.BuildOutboxUpsertSetDocument(
            Guid.NewGuid(),
            Guid.NewGuid(),
            "inmemory",
            "publish:orders.created.v1/v1",
            null,
            envelope,
            notBeforeUtc: scheduledTs);
        Assert.True(scheduledDoc["nextAttemptAtUtc"].IsBsonDocument);
        var maxArr = scheduledDoc["nextAttemptAtUtc"].AsBsonDocument["$max"].AsBsonArray;
        Assert.Equal("$$NOW", maxArr[0].AsString);
        Assert.Equal(scheduledTs.UtcDateTime, maxArr[1].ToUniversalTime());
    }

    [Fact]
    public void ReadClaimedDelivery_CorruptOrMissingOuterFields_ReturnsSentinelWithoutThrowing()
    {
        var validEnv = MongoDocumentMapper.ToBsonEnvelope(new MessageEnvelope(
            MessageId: "m1",
            MessageType: "t1",
            SchemaVersion: 1,
            ContentType: "application/json",
            CreatedAtUtc: DateTimeOffset.UtcNow,
            CorrelationId: null,
            CausationId: null,
            TraceParent: null,
            TenantId: null,
            PartitionKey: null,
            Headers: new Dictionary<string, string>(StringComparer.Ordinal),
            Body: new byte[] { 1, 2 }));

        var missingAll = new BsonDocument();
        var d1 = MongoDocumentMapper.ReadClaimedDelivery(missingAll);
        Assert.Equal(Guid.Empty, d1.DeliveryId);
        Assert.Equal(Guid.Empty, d1.LeaseToken);
        Assert.Equal(string.Empty, d1.TransportName);
        Assert.Equal(string.Empty, d1.Destination);
        Assert.Equal(string.Empty, d1.Envelope.MessageId);
        Assert.Equal(0, d1.Envelope.SchemaVersion);

        var wrongTypes = new BsonDocument
        {
            ["_id"] = "not-a-guid",
            ["leaseToken"] = 42,
            ["attemptCount"] = "oops",
            ["transportName"] = new BsonArray { "inmemory" },
            ["destination"] = 123,
            ["routingKey"] = 456,
            ["env"] = "not-a-doc"
        };
        var d2 = MongoDocumentMapper.ReadClaimedDelivery(wrongTypes);
        Assert.Equal(Guid.Empty, d2.DeliveryId);
        Assert.Equal(Guid.Empty, d2.LeaseToken);
        Assert.Equal(string.Empty, d2.TransportName);
        Assert.Equal(string.Empty, d2.Destination);
        Assert.Null(d2.RoutingKey);
        Assert.Equal(string.Empty, d2.Envelope.MessageId);
        Assert.Equal(0, d2.Envelope.SchemaVersion);

        var badDestValidTransport = new BsonDocument
        {
            ["_id"] = MongoDocumentMapper.GuidToBson(Guid.NewGuid()),
            ["leaseToken"] = MongoDocumentMapper.GuidToBson(Guid.NewGuid()),
            ["attemptCount"] = 1,
            ["transportName"] = "inmemory",
            ["destination"] = 999,
            ["env"] = validEnv
        };
        var d3 = MongoDocumentMapper.ReadClaimedDelivery(badDestValidTransport);
        Assert.Equal("inmemory", d3.TransportName);
        Assert.Equal(string.Empty, d3.Destination);
        Assert.Equal(string.Empty, d3.Envelope.MessageId);
        Assert.Equal(0, d3.Envelope.SchemaVersion);
    }

    [Fact]
    public void ReadDeadLetteredDelivery_MissingOrCorruptId_ReturnsEmptyGuidWithoutThrowing()
    {
        var doc = new BsonDocument
        {
            ["_id"] = "invalid",
            ["transportName"] = 123,
            ["destination"] = BsonNull.Value
        };
        var dlq = MongoDocumentMapper.ReadDeadLetteredDelivery(doc);
        Assert.Equal(Guid.Empty, dlq.DeliveryId);
        Assert.Equal(string.Empty, dlq.TransportName);
        Assert.Equal(string.Empty, dlq.Destination);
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

        await Assert.ThrowsAsync<ArgumentException>(() =>
            publisher.EnqueueAsync(foreignSession, new SampleOrderMessage("ord-1"), cancellationToken: CancellationToken.None));
    }

    [Fact]
    public async Task Enqueue_UnknownTransport_ThrowsArgumentException()
    {
        using var client = new MongoClient("mongodb://localhost:27017");
        var publisher = CreatePublisher(client);
        var session = new StubClientSessionHandle(client, isInTransaction: true);

        await Assert.ThrowsAsync<ArgumentException>(() =>
            publisher.EnqueueAsync(
                session,
                new SampleOrderMessage("ord-1"),
                new MongoOutboxPublishOptions { Transports = { "unknown-transport" } },
                CancellationToken.None));
    }

    [Fact]
    public async Task Enqueue_NotBeforeOver365Days_ThrowsArgumentOutOfRangeException()
    {
        using var client = new MongoClient("mongodb://localhost:27017");
        var publisher = CreatePublisher(client);
        var session = new StubClientSessionHandle(client, isInTransaction: true);

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            publisher.EnqueueAsync(
                session,
                new SampleOrderMessage("ord-1"),
                new MongoOutboxPublishOptions { NotBefore = DateTimeOffset.UtcNow.AddDays(366) },
                CancellationToken.None));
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
        var store = CreateOutboxStore(client);

        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => store.GetDeadLettered(0, CancellationToken.None));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => store.GetDeadLettered(1001, CancellationToken.None));

        await Assert.ThrowsAsync<ArgumentNullException>(() => store.Replay(null!, CancellationToken.None));
        var tooMany = Enumerable.Range(0, 1001).Select(_ => Guid.NewGuid()).ToArray();
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => store.Replay(tooMany, CancellationToken.None));

        await Assert.ThrowsAnyAsync<ArgumentException>(() => store.CancelScheduled("", CancellationToken.None));
        await Assert.ThrowsAnyAsync<ArgumentException>(() => store.CancelScheduled("   ", CancellationToken.None));
    }

    [Fact]
    public async Task Saga_DataExceeds1MiB_ThrowsSagaDataTooLargeException()
    {
        using var client = new MongoClient("mongodb://localhost:27017");
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m => m.AddTransport<UnitDummyTransport>("inmemory"));
        services.AddSingleton<IMongoClient>(client);
        services.AddAsterMongoMessaging(o => o.DatabaseName = "aster_saga_size_unit");
        services.AddAsterMongoSagaStore(o => o.Sagas.Add(typeof(LargeSagaMarker)));

        using var sp = services.BuildServiceProvider();
        using var scope = sp.CreateScope();
        var sagaStore = scope.ServiceProvider.GetRequiredService<ISagaStore>();

        Assert.True(sagaStore.CanStore(typeof(LargeSagaMarker)));
        Assert.False(sagaStore.CanStore(typeof(UnregisteredSagaMarker)));

        var huge = new LargeSagaState { Payload = new string('x', (1024 * 1024) + 128) };
        var instance = new SagaInstance<LargeSagaState>(
            "large-saga",
            "corr-huge",
            "active",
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
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<UnitDummyTransport>("inmemory");
            m.AddMessageContract<SampleOrderMessage>();
        });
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

    private sealed class LargeSagaMarker;

    private sealed class UnregisteredSagaMarker;
}

internal sealed class UnitDummyTransport : IMessageTransport
{
    public ITransportCapabilities Capabilities { get; } = new TransportCapabilities { PublisherConfirms = true };
    public ITransportPublisher Publisher { get; } = new DummyPublisher();
    public IEndpointProvisioner Provisioner { get; } = new DummyProvisioner();

    public Task Start(string transportName, CancellationToken cancellationToken = default) => Task.CompletedTask;
    public Task Stop(CancellationToken cancellationToken = default) => Task.CompletedTask;
    public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler) => new DummyConsumer(endpoint);
    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    private sealed class DummyPublisher : ITransportPublisher
    {
        public Task<TransportPublishResult> Publish(MessageEnvelope envelope, CancellationToken cancellationToken = default)
            => Task.FromResult(new TransportPublishResult(true, true));
        public Task<TransportPublishResult> Send(MessageEnvelope envelope, string destination, CancellationToken cancellationToken = default)
            => Task.FromResult(new TransportPublishResult(true, true));
    }

    private sealed class DummyProvisioner : IEndpointProvisioner
    {
        public Task Provision(EndpointDefinition endpoint, CancellationToken cancellationToken = default) => Task.CompletedTask;
    }

    private sealed class DummyConsumer(EndpointDefinition endpoint) : ITransportConsumer
    {
        public EndpointDefinition Endpoint => endpoint;
        public Task Start(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task Stop(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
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
