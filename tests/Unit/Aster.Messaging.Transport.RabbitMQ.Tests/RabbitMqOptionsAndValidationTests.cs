using System.Text;

namespace Aster.Messaging.Transport.RabbitMQ.Tests;

public sealed class RabbitMqOptionsAndValidationTests
{
    [Fact]
    public void ConsumerAckBatchOptions_HaveSafeDefaults()
    {
        var transport = new RabbitMqTransport();

        Assert.Equal(32, transport.ConsumerAckBatchSize);
        Assert.Equal(TimeSpan.FromMilliseconds(5), transport.ConsumerAckFlushInterval);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    [InlineData(4097)]
    public void ConsumerAckBatchSize_OutOfRange_Throws(int invalidSize)
    {
        var transport = new RabbitMqTransport();
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.ConsumerAckBatchSize = invalidSize);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(32)]
    [InlineData(4096)]
    public void ConsumerAckBatchSize_ValidRange_Accepted(int validSize)
    {
        var transport = new RabbitMqTransport
        {
            ConsumerAckBatchSize = validSize,
        };

        Assert.Equal(validSize, transport.ConsumerAckBatchSize);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-10)]
    [InlineData(30_001)]
    public void ConsumerAckFlushInterval_OutOfRange_Throws(int milliseconds)
    {
        var transport = new RabbitMqTransport();
        Assert.Throws<ArgumentOutOfRangeException>(() =>
            transport.ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(milliseconds));
    }

    [Fact]
    public async Task ConsumerAckBatchOptions_SetAfterStart_ThrowInvalidOperation()
    {
        var connection = new FakeRabbitMqConnection();
        await using var transport = new RabbitMqTransport()
            .ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = new RabbitMqTestHooks
        {
            CreateConnectionOverride = (_, _) => Task.FromResult<global::RabbitMQ.Client.IConnection>(connection),
        };

        await transport.Start("rmq");

        Assert.Throws<InvalidOperationException>(() => transport.ConsumerAckBatchSize = 16);
        Assert.Throws<InvalidOperationException>(() => transport.ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(10));

        await transport.Stop();
    }

    [Theory]
    [InlineData(null, null, 256, 1)]
    [InlineData(null, 4, 256, 4)]
    [InlineData(null, 16, 1024, 16)]
    [InlineData(null, 32, 1024, 32)]
    [InlineData(2, 4, 2, 4)]
    [InlineData(64, 16, 64, 16)]
    public async Task AttachConsumer_ConfiguresPerConsumerPrefetchAndDispatchConcurrency(
        int? configuredPrefetch,
        int? configuredConcurrency,
        ushort expectedPrefetch,
        ushort expectedConcurrency)
    {
        var connection = new FakeRabbitMqConnection();
        await using var transport = new RabbitMqTransport()
            .ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = new RabbitMqTestHooks
        {
            CreateConnectionOverride = (_, _) => Task.FromResult<global::RabbitMQ.Client.IConnection>(connection),
        };

        await transport.Start("rmq");

        var ep = new EndpointDefinition(
            "orders",
            "rmq",
            [new MessageContractId("orders.created", 1)],
            PrefetchCount: configuredPrefetch,
            ConcurrentMessageLimit: configuredConcurrency,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        await using var consumer = transport.CreateConsumer(ep, (_, _) => Task.CompletedTask);
        await consumer.Start();

        var ch = connection.LatestConsumerChannel;
        Assert.NotNull(ch);
        Assert.Equal(expectedPrefetch, ch!.PrefetchCount);
        Assert.False(ch.PrefetchGlobal);
        Assert.Equal(expectedConcurrency, ch.DispatchConcurrency);

        await consumer.Stop();
        await transport.Stop();
    }
}
