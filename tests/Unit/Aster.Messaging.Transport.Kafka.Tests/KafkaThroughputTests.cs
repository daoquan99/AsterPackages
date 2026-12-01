using Aster.Messaging;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.Kafka;
using Confluent.Kafka;

namespace Aster.Messaging.Transport.Kafka.Tests;

public sealed class KafkaThroughputTests
{
    private const string Sentinel = "ASTER-SECRET-SENTINEL";

    private static MessageEnvelope Envelope(string id = "k-1", string type = "orders.created", string? partitionKey = "pk-1") =>
        new(
            MessageId: id,
            MessageType: type,
            SchemaVersion: 1,
            ContentType: "application/json",
            CreatedAtUtc: DateTimeOffset.UtcNow,
            CorrelationId: null,
            CausationId: null,
            TraceParent: null,
            TenantId: null,
            PartitionKey: partitionKey,
            Headers: new Dictionary<string, string>(StringComparer.Ordinal),
            Body: "{\"value\":1}"u8.ToArray());

    [Fact]
    public async Task ProducerConfig_Defaults_IdenticalToRc1()
    {
        var ports = new FakeKafkaPortFactory();
        await using (var transport = new KafkaTransport().BootstrapServers("127.0.0.1:9092"))
        {
            transport.PortFactory = ports;
            await transport.Start("kafka");

            var cfg = Assert.Single(ports.ProducerConfigs);
            Assert.Equal(CompressionType.None, cfg.CompressionType);
            Assert.Null(cfg.LingerMs);
            Assert.Null(cfg.BatchSize);
            Assert.Equal(Acks.All, cfg.Acks);
            Assert.True(cfg.EnableIdempotence);
            Assert.Equal(5, cfg.MaxInFlight);

            await transport.Stop();
        }

        // Configured values map accurately.
        var ports2 = new FakeKafkaPortFactory();
        await using (var tuned = new KafkaTransport().BootstrapServers("127.0.0.1:9092"))
        {
            tuned.PortFactory = ports2;
            tuned.ProducerLinger = TimeSpan.FromMilliseconds(25);
            tuned.ProducerBatchSizeBytes = 65536;
            tuned.ProducerCompression = KafkaCompression.Zstd;
            await tuned.Start("kafka");

            var cfg2 = Assert.Single(ports2.ProducerConfigs);
            Assert.Equal(25, cfg2.LingerMs);
            Assert.Equal(65536, cfg2.BatchSize);
            Assert.Equal(CompressionType.Zstd, cfg2.CompressionType);

            await tuned.Stop();
        }
    }

    [Fact]
    public async Task ProducerTuning_Bounds_Validated()
    {
        await using var transport = new KafkaTransport();

        // ProducerLinger valid boundary values
        transport.ProducerLinger = TimeSpan.Zero;
        Assert.Equal(TimeSpan.Zero, transport.ProducerLinger);
        transport.ProducerLinger = TimeSpan.FromMilliseconds(1000);
        Assert.Equal(TimeSpan.FromMilliseconds(1000), transport.ProducerLinger);
        transport.ProducerLinger = null;
        Assert.Null(transport.ProducerLinger);

        // ProducerLinger invalid values
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.ProducerLinger = TimeSpan.FromMilliseconds(-1));
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.ProducerLinger = TimeSpan.FromMilliseconds(1001));
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.ProducerLinger = TimeSpan.FromTicks(5000)); // fractional ms

        // ProducerBatchSizeBytes valid boundary values
        transport.ProducerBatchSizeBytes = 1024;
        Assert.Equal(1024, transport.ProducerBatchSizeBytes);
        transport.ProducerBatchSizeBytes = null;
        Assert.Null(transport.ProducerBatchSizeBytes);

        // ProducerBatchSizeBytes invalid values
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.ProducerBatchSizeBytes = 1023);
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.ProducerBatchSizeBytes = 0);
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.ProducerBatchSizeBytes = -1);

        // ProducerCompression invalid enum
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.ProducerCompression = (KafkaCompression)99);
    }

    [Fact]
    public async Task ProducerBatchSize_ExceedsMaxMessageBytes_StartFails()
    {
        await using var transport = new KafkaTransport().BootstrapServers("127.0.0.1:9092");
        transport.PortFactory = new FakeKafkaPortFactory();
        transport.MaxMessageBytes = 1_500_000;
        transport.ProducerBatchSizeBytes = 1_500_001;

        var ex = await Assert.ThrowsAsync<MessagingConfigurationException>(() => transport.Start("kafka"));
        Assert.Contains(ex.Errors, e => e.Contains("ProducerBatchSizeBytes", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData("linger.ms", "ProducerLinger")]
    [InlineData("LINGER.MS", "ProducerLinger")]
    [InlineData("queue.buffering.max.ms", "ProducerLinger")]
    [InlineData("batch.size", "ProducerBatchSizeBytes")]
    [InlineData("compression.type", "ProducerCompression")]
    [InlineData("compression.codec", "ProducerCompression")]
    public async Task ClientProperties_TuningKeys_Forbidden(string key, string typedProperty)
    {
        await using var transport = new KafkaTransport().BootstrapServers("127.0.0.1:9092");
        transport.PortFactory = new FakeKafkaPortFactory();
        transport.ClientProperties[key] = Sentinel;

        var ex = await Assert.ThrowsAsync<MessagingConfigurationException>(() => transport.Start("kafka"));
        Assert.Contains(ex.Errors, e => e.Contains(typedProperty, StringComparison.Ordinal));
        Assert.DoesNotContain(Sentinel, ex.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task KafkaBatch_PerItemErrors_MapLikeSingle()
    {
        var ports = new FakeKafkaPortFactory();
        ports.DefaultAdmin.ExistingTopics["known-ep"] = FakeKafkaAdminPort.CreateHealthyDescription("known-ep");
        ports.DefaultAdmin.ExistingTopics["aster.orders.created.v1"] = FakeKafkaAdminPort.CreateHealthyDescription("aster.orders.created.v1");

        ports.DefaultProducer.ProduceHandler = (topic, msg, _) =>
        {
            var id = System.Text.Encoding.UTF8.GetString(msg.Headers.GetLastBytes("aster-message-id"));
            if (id == "too-large")
            {
                return Task.FromException<DeliveryResult<byte[]?, byte[]>>(
                    new ProduceException<byte[]?, byte[]>(new Error(ErrorCode.MsgSizeTooLarge, "too big"), new DeliveryResult<byte[]?, byte[]>()));
            }

            if (id == "timed-out")
            {
                return Task.FromException<DeliveryResult<byte[]?, byte[]>>(
                    new ProduceException<byte[]?, byte[]>(new Error(ErrorCode.Local_MsgTimedOut, "timed out"), new DeliveryResult<byte[]?, byte[]>()));
            }

            return Task.FromResult(new DeliveryResult<byte[]?, byte[]>
            {
                Topic = topic,
                Partition = new Partition(0),
                Offset = new Offset(1),
                Status = PersistenceStatus.Persisted,
                Message = msg,
            });
        };

        await using var transport = new KafkaTransport().BootstrapServers("127.0.0.1:9092");
        transport.PortFactory = ports;
        await transport.Start("kafka");

        var publisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);

        var eOk = Envelope("ok");
        var eTooLarge = Envelope("too-large");
        var eTimedOut = Envelope("timed-out");
        var eMissingDest = Envelope("missing-dest");
        var eValidSend = Envelope("valid-send");

        // Compare batch item outcomes against single Publish/Send calls.
        var singleOk = await transport.Publisher.Publish(eOk);
        var singleTooLarge = await Record.ExceptionAsync(() => transport.Publisher.Publish(eTooLarge));
        var singleTimedOut = await Record.ExceptionAsync(() => transport.Publisher.Publish(eTimedOut));
        var singleMissingDest = await transport.Publisher.Send(eMissingDest, "nonexistent-ep");
        var singleValidSend = await transport.Publisher.Send(eValidSend, "known-ep");

        var batchResults = await publisher.PublishBatch(
        [
            new TransportBatchItem(eOk, null),
            new TransportBatchItem(eTooLarge, null),
            new TransportBatchItem(eTimedOut, null),
            new TransportBatchItem(eMissingDest, "nonexistent-ep"),
            new TransportBatchItem(eValidSend, "known-ep"),
        ]);

        Assert.Equal(5, batchResults.Count);

        Assert.Equal(singleOk.Confirmed, batchResults[0].Result!.Confirmed);
        Assert.Equal(singleOk.Routed, batchResults[0].Result!.Routed);

        Assert.NotNull(singleTooLarge);
        Assert.Equal(singleTooLarge!.GetType(), batchResults[1].Error!.GetType());

        Assert.NotNull(singleTimedOut);
        Assert.Equal(singleTimedOut!.GetType(), batchResults[2].Error!.GetType());

        Assert.False(singleMissingDest.Routed);
        Assert.False(batchResults[3].Result!.Routed);

        Assert.True(singleValidSend.Confirmed && singleValidSend.Routed);
        Assert.True(batchResults[4].Result!.Confirmed && batchResults[4].Result!.Routed);

        // Boundary & argument validation
        await Assert.ThrowsAsync<ArgumentNullException>(() => publisher.PublishBatch(null!));
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => publisher.PublishBatch(Array.Empty<TransportBatchItem>()));

        var oversizedBatch = Enumerable.Range(0, TransportBatch.MaxItems + 1)
            .Select(i => new TransportBatchItem(Envelope($"m-{i}"), null))
            .ToArray();
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => publisher.PublishBatch(oversizedBatch));

        await transport.Stop();
    }
}
