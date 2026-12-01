using Aster.Messaging;
using Aster.Messaging.Transport;

namespace Aster.Messaging.Tests;

public sealed class BatchPublishContractTests
{
    [Fact]
    public void TransportBatch_MaxItems_Is1000()
    {
        Assert.Equal(1000, TransportBatch.MaxItems);
    }

    [Fact]
    public void TransportBatchItem_And_Result_EnforceInvariants()
    {
        var envelope = new MessageEnvelope(
            MessageId: "msg-1",
            MessageType: "orders.created",
            SchemaVersion: 1,
            ContentType: "application/json",
            CreatedAtUtc: DateTimeOffset.UtcNow,
            CorrelationId: null,
            CausationId: null,
            TraceParent: null,
            TenantId: null,
            PartitionKey: null,
            Headers: new Dictionary<string, string>(),
            Body: new byte[] { 1, 2, 3 });

        var item = new TransportBatchItem(envelope, "orders-ep");
        Assert.Same(envelope, item.Envelope);
        Assert.Equal("orders-ep", item.Destination);

        Assert.Throws<ArgumentNullException>(() => new TransportBatchResult((TransportPublishResult)null!));
        Assert.Throws<ArgumentNullException>(() => new TransportBatchResult((Exception)null!));

        var ok = new TransportBatchResult(new TransportPublishResult(true, true));
        Assert.NotNull(ok.Result);
        Assert.Null(ok.Error);

        var err = new TransportBatchResult(new InvalidOperationException("boom"));
        Assert.Null(err.Result);
        Assert.IsType<InvalidOperationException>(err.Error);
    }

    [Fact]
    public void BatchPublishException_SortsFailuresByIndex_AndExposesSucceededCount()
    {
        var f2 = new BatchPublishFailure(5, "m-5", "timeout", typeof(TimeoutException).FullName);
        var f1 = new BatchPublishFailure(1, "m-1", "unroutable", null);

        Assert.Throws<ArgumentNullException>(() => new BatchPublishException(null!, [f1], 0));
        Assert.Throws<ArgumentNullException>(() => new BatchPublishException("partial failure", null!, 0));

        var ex = new BatchPublishException("Batch publish failed.", [f2, f1], succeededCount: 8);
        Assert.IsAssignableFrom<MessagingException>(ex);
        Assert.Equal(8, ex.SucceededCount);
        Assert.Equal(2, ex.Failures.Count);
        Assert.Equal(1, ex.Failures[0].Index);
        Assert.Equal(5, ex.Failures[1].Index);
    }

    [Fact]
    public void BatchPublishContracts_AreAccessible()
    {
        Assert.NotNull(typeof(ITransportBatchPublisher));
        Assert.NotNull(typeof(IBatchPublishEndpoint));
        Assert.NotNull(typeof(ITransportEnvelopeBatchPublisher));
    }
}
