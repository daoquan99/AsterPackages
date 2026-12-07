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
        Assert.Throws<InvalidOperationException>(() => transport.ConsumerPrefetchMemoryBudgetBytes = 64L * 1024 * 1024);
        Assert.Throws<InvalidOperationException>(() => transport.MaxInFlightPublishesPerChannel = 32);

        await transport.Stop();
    }

    [Fact]
    public void MaxInFlightPublishesPerChannel_DefaultAndValidation()
    {
        var transport = new RabbitMqTransport();
        Assert.Equal(128, transport.MaxInFlightPublishesPerChannel);

        Assert.Throws<ArgumentOutOfRangeException>(() => transport.MaxInFlightPublishesPerChannel = 0);
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.MaxInFlightPublishesPerChannel = -1);
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.MaxInFlightPublishesPerChannel = 4097);

        foreach (var valid in new[] { 1, 64, 128, 4096 })
        {
            transport.MaxInFlightPublishesPerChannel = valid;
            Assert.Equal(valid, transport.MaxInFlightPublishesPerChannel);
        }
    }

    [Fact]
    public void ConsumerPrefetchMemoryBudgetBytes_DefaultAndValidation()
    {
        var transport = new RabbitMqTransport();
        Assert.Null(transport.ConsumerPrefetchMemoryBudgetBytes);

        Assert.Throws<ArgumentOutOfRangeException>(() => transport.ConsumerPrefetchMemoryBudgetBytes = 0);
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.ConsumerPrefetchMemoryBudgetBytes = -1);

        transport.ConsumerPrefetchMemoryBudgetBytes = 256L * 1024 * 1024;
        Assert.Equal(256L * 1024 * 1024, transport.ConsumerPrefetchMemoryBudgetBytes);

        transport.ConsumerPrefetchMemoryBudgetBytes = null;
        Assert.Null(transport.ConsumerPrefetchMemoryBudgetBytes);
    }

    [Theory]
    [InlineData(false, 4, 256)]
    [InlineData(false, 16, 1024)]
    [InlineData(true, 4, 16)]
    [InlineData(true, 16, 64)]
    public async Task AttachConsumer_NullMemoryBudget_RestoresUncappedDefaultPrefetch(
        bool temporary,
        int concurrency,
        ushort expectedPrefetch)
    {
        var connection = new FakeRabbitMqConnection();
        await using var transport = new RabbitMqTransport
        {
            ConsumerPrefetchMemoryBudgetBytes = null,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = new RabbitMqTestHooks
        {
            CreateConnectionOverride = (_, _) => Task.FromResult<global::RabbitMQ.Client.IConnection>(connection),
        };

        await transport.Start("rmq");

        var ep = new EndpointDefinition(
            temporary ? "orders.reply" : "orders",
            "rmq",
            temporary ? [] : [new MessageContractId("orders.created", 1)],
            PrefetchCount: null,
            ConcurrentMessageLimit: concurrency,
            Durable: !temporary)
        {
            Temporary = temporary,
        };
        await transport.Provisioner.Provision(ep);

        await using var consumer = transport.CreateConsumer(ep, (_, _) => Task.CompletedTask);
        await consumer.Start();

        var ch = connection.LatestConsumerChannel;
        Assert.NotNull(ch);
        Assert.Equal(expectedPrefetch, ch!.PrefetchCount);

        await consumer.Stop();
        await transport.Stop();
    }

    [Theory]
    [InlineData(true, 128, 128)]
    [InlineData(false, 2048, 2048)]
    public async Task AttachConsumer_NullMemoryBudget_WithHighConcurrency_NeverStarvesConcurrency(
        bool temporary,
        int concurrency,
        ushort expectedPrefetch)
    {
        var connection = new FakeRabbitMqConnection();
        await using var transport = new RabbitMqTransport
        {
            ConsumerPrefetchMemoryBudgetBytes = null,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = new RabbitMqTestHooks
        {
            CreateConnectionOverride = (_, _) => Task.FromResult<global::RabbitMQ.Client.IConnection>(connection),
        };

        await transport.Start("rmq");

        var ep = new EndpointDefinition(
            temporary ? "orders.reply" : "orders",
            "rmq",
            temporary ? [] : [new MessageContractId("orders.created", 1)],
            PrefetchCount: null,
            ConcurrentMessageLimit: concurrency,
            Durable: !temporary)
        {
            Temporary = temporary,
        };
        await transport.Provisioner.Provision(ep);

        await using var consumer = transport.CreateConsumer(ep, (_, _) => Task.CompletedTask);
        await consumer.Start();

        var ch = connection.LatestConsumerChannel;
        Assert.NotNull(ch);
        Assert.Equal(expectedPrefetch, ch!.PrefetchCount);
        Assert.Equal((ushort)concurrency, ch.DispatchConcurrency);

        await consumer.Stop();
        await transport.Stop();
    }

    [Theory]
    [InlineData(1, 4)]
    [InlineData(8, 8)]
    public async Task AttachConsumer_CustomPositiveMemoryBudget_AppliesBudgetWithConcurrencyFloor(
        int concurrency,
        ushort expectedPrefetch)
    {
        var connection = new FakeRabbitMqConnection();
        await using var transport = new RabbitMqTransport
        {
            ConsumerPrefetchMemoryBudgetBytes = 64L * 1024 * 1024,
            MaxMessageSizeBytes = 16 * 1024 * 1024,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = new RabbitMqTestHooks
        {
            CreateConnectionOverride = (_, _) => Task.FromResult<global::RabbitMQ.Client.IConnection>(connection),
        };

        await transport.Start("rmq");

        var ep = new EndpointDefinition(
            "orders",
            "rmq",
            [new MessageContractId("orders.created", 1)],
            PrefetchCount: null,
            ConcurrentMessageLimit: concurrency,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        await using var consumer = transport.CreateConsumer(ep, (_, _) => Task.CompletedTask);
        await consumer.Start();

        var ch = connection.LatestConsumerChannel;
        Assert.NotNull(ch);
        Assert.Equal(expectedPrefetch, ch!.PrefetchCount);

        await consumer.Stop();
        await transport.Stop();
    }

    [Theory]
    [InlineData(16 * 1024 * 1024, false, null, null, 256, 1)]
    [InlineData(16 * 1024 * 1024, false, null, 16, 1024, 16)]
    [InlineData(16 * 1024 * 1024, false, null, 32, 1024, 32)]
    [InlineData(512 * 1024 * 1024, false, null, 8, 512, 8)]
    [InlineData(16 * 1024 * 1024, true, null, 32, 64, 32)]
    [InlineData(16 * 1024 * 1024, true, null, 128, 128, 128)]
    [InlineData(256 * 1024, false, null, null, 256, 1)]
    [InlineData(256 * 1024, false, null, 4, 256, 4)]
    [InlineData(256 * 1024, false, null, 16, 1024, 16)]
    [InlineData(256 * 1024, false, null, 32, 1024, 32)]
    [InlineData(256 * 1024, true, null, 1, 16, 1)]
    [InlineData(256 * 1024, true, null, 4, 16, 4)]
    [InlineData(256 * 1024, true, null, 16, 64, 16)]
    [InlineData(256 * 1024, true, null, 32, 64, 32)]
    [InlineData(16 * 1024 * 1024, false, 2, 4, 2, 4)]
    [InlineData(16 * 1024 * 1024, false, 64, 16, 64, 16)]
    [InlineData(16 * 1024 * 1024, false, 1024, 16, 1024, 16)]
    public async Task AttachConsumer_ConfiguresPerConsumerPrefetchAndDispatchConcurrency(
        int maxMessageSizeBytes,
        bool temporary,
        int? configuredPrefetch,
        int? configuredConcurrency,
        ushort expectedPrefetch,
        ushort expectedConcurrency)
    {
        var connection = new FakeRabbitMqConnection();
        await using var transport = new RabbitMqTransport
        {
            MaxMessageSizeBytes = maxMessageSizeBytes,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = new RabbitMqTestHooks
        {
            CreateConnectionOverride = (_, _) => Task.FromResult<global::RabbitMQ.Client.IConnection>(connection),
        };

        await transport.Start("rmq");

        var ep = new EndpointDefinition(
            temporary ? "orders.reply" : "orders",
            "rmq",
            temporary ? [] : [new MessageContractId("orders.created", 1)],
            PrefetchCount: configuredPrefetch,
            ConcurrentMessageLimit: configuredConcurrency,
            Durable: !temporary)
        {
            Temporary = temporary,
        };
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

    [Theory]
    [InlineData(16 * 1024 * 1024, false, null, null, 16, 1)]
    [InlineData(16 * 1024 * 1024, false, null, 16, 16, 16)]
    [InlineData(16 * 1024 * 1024, false, null, 32, 32, 32)]
    [InlineData(512 * 1024 * 1024, false, null, 8, 8, 8)]
    [InlineData(16 * 1024 * 1024, true, null, 32, 32, 32)]
    [InlineData(16 * 1024 * 1024, true, null, 128, 128, 128)]
    public async Task AttachConsumer_With256MiBBudget_CapsAutomaticPrefetchWithConcurrencyFloor(
        int maxMessageSizeBytes,
        bool temporary,
        int? configuredPrefetch,
        int? configuredConcurrency,
        ushort expectedPrefetch,
        ushort expectedConcurrency)
    {
        var connection = new FakeRabbitMqConnection();
        await using var transport = new RabbitMqTransport
        {
            ConsumerPrefetchMemoryBudgetBytes = 256L * 1024 * 1024,
            MaxMessageSizeBytes = maxMessageSizeBytes,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = new RabbitMqTestHooks
        {
            CreateConnectionOverride = (_, _) => Task.FromResult<global::RabbitMQ.Client.IConnection>(connection),
        };

        await transport.Start("rmq");

        var ep = new EndpointDefinition(
            temporary ? "orders.reply" : "orders",
            "rmq",
            temporary ? [] : [new MessageContractId("orders.created", 1)],
            PrefetchCount: configuredPrefetch,
            ConcurrentMessageLimit: configuredConcurrency,
            Durable: !temporary)
        {
            Temporary = temporary,
        };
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
