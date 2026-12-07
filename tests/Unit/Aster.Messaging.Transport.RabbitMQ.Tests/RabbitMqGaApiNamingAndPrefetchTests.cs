using System.ComponentModel;
using System.Reflection;

namespace Aster.Messaging.Transport.RabbitMQ.Tests;

public sealed class RabbitMqGaApiNamingAndPrefetchTests
{
    [Fact]
    public void RabbitMqStartupConnectMode_HasExpectedValues_AndConnectModeDefaultsToBlock()
    {
        Assert.Equal(0, (int)RabbitMqStartupConnectMode.Block);
        Assert.Equal(1, (int)RabbitMqStartupConnectMode.Background);

        var transport = new RabbitMqTransport();
        Assert.Equal(RabbitMqStartupConnectMode.Block, transport.ConnectMode);

        transport.ConnectMode = RabbitMqStartupConnectMode.Background;
        Assert.Equal(RabbitMqStartupConnectMode.Background, transport.ConnectMode);

        Assert.Throws<ArgumentOutOfRangeException>(() => transport.ConnectMode = (RabbitMqStartupConnectMode)999);
    }

    [Fact]
    public void MaxMessageBytes_DefaultsTo16MiB_AndValidatesPositiveAndImmutability()
    {
        var transport = new RabbitMqTransport();
        Assert.Equal(16 * 1024 * 1024, transport.MaxMessageBytes);

        transport.MaxMessageBytes = 4096;
        Assert.Equal(4096, transport.MaxMessageBytes);

        Assert.Throws<ArgumentOutOfRangeException>(() => transport.MaxMessageBytes = 0);
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.MaxMessageBytes = -10);
    }

    [Fact]
    public async Task NewProperties_ThrowInvalidOperationException_AfterStart()
    {
        var connection = new FakeRabbitMqConnection();
        await using var transport = new RabbitMqTransport()
            .ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = new RabbitMqTestHooks
        {
            CreateConnectionOverride = (_, _) => Task.FromResult<global::RabbitMQ.Client.IConnection>(connection),
        };

        await transport.Start("rmq");

        Assert.Throws<InvalidOperationException>(() => transport.ConnectMode = RabbitMqStartupConnectMode.Background);
        Assert.Throws<InvalidOperationException>(() => transport.MaxMessageBytes = 1024);

        await transport.Stop();
    }

    [Fact]
    public async Task ObsoleteAliases_ThrowInvalidOperationException_AfterStart()
    {
        var connection = new FakeRabbitMqConnection();
        await using var transport = new RabbitMqTransport()
            .ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = new RabbitMqTestHooks
        {
            CreateConnectionOverride = (_, _) => Task.FromResult<global::RabbitMQ.Client.IConnection>(connection),
        };

        await transport.Start("rmq");

#pragma warning disable CS0618
        Assert.Throws<InvalidOperationException>(() => transport.StartupConnectMode = StartupConnectMode.Background);
        Assert.Throws<InvalidOperationException>(() => transport.MaxMessageSizeBytes = 1024);

        Assert.Equal(StartupConnectMode.Block, transport.StartupConnectMode);
        Assert.Equal(16 * 1024 * 1024, transport.MaxMessageSizeBytes);
#pragma warning restore CS0618

        await transport.Stop();
    }

    [Fact]
    public void ObsoleteAliases_AreAnnotated_AndForwardBidirectionally()
    {
#pragma warning disable CS0618
        var oldEnumType = typeof(StartupConnectMode);
        var enumObsolete = oldEnumType.GetCustomAttribute<ObsoleteAttribute>();
        Assert.NotNull(enumObsolete);
        Assert.False(enumObsolete!.IsError);
        Assert.Contains("RabbitMqStartupConnectMode", enumObsolete.Message, StringComparison.Ordinal);
        Assert.Contains("2.0", enumObsolete.Message, StringComparison.Ordinal);

        var enumBrowsable = oldEnumType.GetCustomAttribute<EditorBrowsableAttribute>();
        Assert.NotNull(enumBrowsable);
        Assert.Equal(EditorBrowsableState.Never, enumBrowsable!.State);

        var transportType = typeof(RabbitMqTransport);
        var oldConnectProp = transportType.GetProperty(nameof(RabbitMqTransport.StartupConnectMode))!;
        var connectObsolete = oldConnectProp.GetCustomAttribute<ObsoleteAttribute>();
        Assert.NotNull(connectObsolete);
        Assert.False(connectObsolete!.IsError);
        Assert.Contains("2.0", connectObsolete.Message, StringComparison.Ordinal);
        Assert.Equal(EditorBrowsableState.Never, oldConnectProp.GetCustomAttribute<EditorBrowsableAttribute>()?.State);

        var oldSizeProp = transportType.GetProperty(nameof(RabbitMqTransport.MaxMessageSizeBytes))!;
        var sizeObsolete = oldSizeProp.GetCustomAttribute<ObsoleteAttribute>();
        Assert.NotNull(sizeObsolete);
        Assert.False(sizeObsolete!.IsError);
        Assert.Contains("MaxMessageBytes", sizeObsolete.Message, StringComparison.Ordinal);
        Assert.Contains("2.0", sizeObsolete.Message, StringComparison.Ordinal);
        Assert.Equal(EditorBrowsableState.Never, oldSizeProp.GetCustomAttribute<EditorBrowsableAttribute>()?.State);

        var transport = new RabbitMqTransport
        {
            StartupConnectMode = StartupConnectMode.Background,
            MaxMessageSizeBytes = 65_536,
        };
        Assert.Equal(RabbitMqStartupConnectMode.Background, transport.ConnectMode);
        Assert.Equal(65_536, transport.MaxMessageBytes);

        transport.ConnectMode = RabbitMqStartupConnectMode.Block;
        transport.MaxMessageBytes = 131_072;
        Assert.Equal(StartupConnectMode.Block, transport.StartupConnectMode);
        Assert.Equal(131_072, transport.MaxMessageSizeBytes);

        Assert.Throws<ArgumentOutOfRangeException>(() => transport.StartupConnectMode = (StartupConnectMode)999);
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.MaxMessageSizeBytes = 0);
#pragma warning restore CS0618
    }

    [Fact]
    public void ComputeEffectivePrefetchInfo_ExplicitPrefetch_ReportsActualMaxMessageSizeBytes()
    {
        var transport = new RabbitMqTransport
        {
            MaxMessageBytes = 2 * 1024 * 1024,
            ConsumerPrefetchMemoryBudgetBytes = 64L * 1024 * 1024,
        };

        var ep = new EndpointDefinition(
            "orders",
            "rmq",
            [new MessageContractId("orders.created", 1)],
            PrefetchCount: 32,
            ConcurrentMessageLimit: 4,
            Durable: true);

        var info = transport.ComputeEffectivePrefetchInfo(ep);
        Assert.Equal((ushort)32, info.EffectivePrefetch);
        Assert.Equal(32, info.DesiredPrefetch);
        Assert.Null(info.BudgetBytes);
        Assert.Equal(2 * 1024 * 1024, info.MaxMessageSizeBytes);
        Assert.Equal("Explicit", info.Source);
        Assert.False(info.IsBudgetCapped);
    }

    [Theory]
    [InlineData(false, 100_000_000, 1024, ushort.MaxValue)]
    [InlineData(true, 600_000_000, 64, ushort.MaxValue)]
    [InlineData(false, int.MaxValue, 1024, ushort.MaxValue)]
    [InlineData(true, int.MaxValue, 64, ushort.MaxValue)]
    public void ComputeEffectivePrefetchInfo_HugeConcurrency_DoesNotOverflowInt(
        bool temporary,
        int hugeConcurrency,
        int expectedDesired,
        ushort expectedEffective)
    {
        var transport = new RabbitMqTransport();
        var ep = new EndpointDefinition(
            temporary ? "orders.reply" : "orders",
            "rmq",
            temporary ? [] : [new MessageContractId("orders.created", 1)],
            PrefetchCount: null,
            ConcurrentMessageLimit: hugeConcurrency,
            Durable: !temporary)
        {
            Temporary = temporary,
        };

        var info = transport.ComputeEffectivePrefetchInfo(ep);
        Assert.Equal(expectedDesired, info.DesiredPrefetch);
        Assert.Equal(expectedEffective, info.EffectivePrefetch);
    }
}
