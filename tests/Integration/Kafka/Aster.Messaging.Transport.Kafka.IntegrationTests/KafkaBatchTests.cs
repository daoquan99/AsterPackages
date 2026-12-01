using System.Collections.Concurrent;
using System.Globalization;
using System.Text;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.Kafka;

namespace Aster.Messaging.Transport.Kafka.IntegrationTests;

[Collection(KafkaSharedFixtures.Name)]
public sealed class KafkaBatchTests(KafkaSharedContainerFixture fixture) : IAsyncLifetime
{
    public Task InitializeAsync() => Task.CompletedTask;

    public async Task DisposeAsync() => await fixture.DeleteAllNonInternalTopicsAsync();

    private static MessageEnvelope Envelope(string messageId, string messageType, string? partitionKey, int seq) =>
        new(
            MessageId: messageId,
            MessageType: messageType,
            SchemaVersion: 1,
            ContentType: "application/json",
            CreatedAtUtc: DateTimeOffset.UtcNow,
            CorrelationId: null,
            CausationId: null,
            TraceParent: null,
            TenantId: null,
            PartitionKey: partitionKey,
            Headers: new Dictionary<string, string>(StringComparer.Ordinal),
            Body: Encoding.UTF8.GetBytes(seq.ToString(CultureInfo.InvariantCulture)));

    [Fact]
    public async Task Kafka_PublishBatch_AllConfirmed_PartitionOrderPreserved()
    {
        var messageType = $"batch.ord.{Guid.NewGuid():N}";
        await using var transport = fixture.CreateTransport(defaultPartitionCount: 4);
        transport.ProducerLinger = TimeSpan.FromMilliseconds(5);
        transport.ProducerBatchSizeBytes = 65536;
        transport.ProducerCompression = KafkaCompression.Lz4;

        await transport.Start("kafka");

        var ep = new EndpointDefinition(
            $"batch-ep-{Guid.NewGuid():N}",
            "kafka",
            [new MessageContractId(messageType, 1)],
            null,
            ConcurrentMessageLimit: 4,
            null);
        await transport.Provisioner.Provision(ep);

        var seqAlpha = new ConcurrentQueue<int>();
        var seqBeta = new ConcurrentQueue<int>();
        var total = 0;
        var allDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var consumer = transport.CreateConsumer(ep, (msg, _) =>
        {
            var seq = int.Parse(Encoding.UTF8.GetString(msg.Envelope.Body.Span), CultureInfo.InvariantCulture);
            if (msg.Envelope.PartitionKey == "alpha")
            {
                seqAlpha.Enqueue(seq);
            }
            else if (msg.Envelope.PartitionKey == "beta")
            {
                seqBeta.Enqueue(seq);
            }

            if (Interlocked.Increment(ref total) == 20)
            {
                allDone.TrySetResult();
            }

            return Task.CompletedTask;
        });

        await consumer.Start();

        var items = Enumerable.Range(0, 20)
            .Select(i => new TransportBatchItem(
                Envelope($"kb-{i}", messageType, i % 2 == 0 ? "alpha" : "beta", i),
                Destination: null))
            .ToArray();

        var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);
        var results = await batchPublisher.PublishBatch(items);

        Assert.Equal(20, results.Count);
        Assert.All(results, r => Assert.True(r.Result is { Confirmed: true, Routed: true }));

        await allDone.Task.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout);

        Assert.Equal([0, 2, 4, 6, 8, 10, 12, 14, 16, 18], seqAlpha.ToArray());
        Assert.Equal([1, 3, 5, 7, 9, 11, 13, 15, 17, 19], seqBeta.ToArray());

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task Kafka_PublishBatch_UnknownTopicSend_ItemUnroutable()
    {
        var messageType = $"batch.mix.{Guid.NewGuid():N}";
        await using var transport = fixture.CreateTransport(defaultPartitionCount: 1);
        await transport.Start("kafka");

        var okEp = new EndpointDefinition(
            $"batch-ok-{Guid.NewGuid():N}",
            "kafka",
            [new MessageContractId(messageType, 1)],
            null,
            1,
            null);
        await transport.Provisioner.Provision(okEp);

        var received = new ConcurrentQueue<string>();
        var gotOk = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var consumer = transport.CreateConsumer(okEp, (msg, _) =>
        {
            received.Enqueue(msg.Envelope.MessageId);
            if (received.Count == 2)
            {
                gotOk.TrySetResult();
            }

            return Task.CompletedTask;
        });
        await consumer.Start();

        var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);
        var missingDest = $"nonexistent-topic-{Guid.NewGuid():N}";

        var results = await batchPublisher.PublishBatch(
        [
            new TransportBatchItem(Envelope("ok-pub", messageType, "k1", 1), Destination: null),
            new TransportBatchItem(Envelope("bad-send", messageType, "k2", 2), Destination: missingDest),
            new TransportBatchItem(Envelope("ok-send", messageType, "k3", 3), Destination: okEp.Name),
        ]);

        Assert.Equal(3, results.Count);
        Assert.True(results[0].Result is { Confirmed: true, Routed: true });
        Assert.NotNull(results[1].Result);
        Assert.False(results[1].Result!.Routed);
        Assert.True(results[2].Result is { Confirmed: true, Routed: true });

        await gotOk.Task.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout);
        Assert.Contains("ok-pub", received);
        Assert.Contains("ok-send", received);

        await consumer.Stop();
        await transport.Stop();
    }
}
