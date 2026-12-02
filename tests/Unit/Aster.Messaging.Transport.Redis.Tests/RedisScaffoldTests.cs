using Aster.Messaging.Transport;
using Aster.Messaging.Transport.Redis;

namespace Aster.Messaging.Transport.Redis.Tests;

public sealed class RedisScaffoldTests
{
    [Fact]
    public void Redis_ContractsAndTestHooks_AreAccessible_AndTransportHasExpectedDefaults()
    {
        Assert.Equal(0, (int)RedisStartupConnectMode.Block);
        Assert.Equal(1, (int)RedisStartupConnectMode.Background);

        var sec = new RedisSecurityOptions();
        Assert.False(sec.UseTls);
        Assert.False(sec.AllowPlaintextCredentials);

        var transport = new RedisTransport();
        Assert.Equal("aster", transport.KeyPrefix);
        Assert.Equal(0, transport.Database);
        Assert.Null(transport.ClientName);
        Assert.Equal(RedisStartupConnectMode.Block, transport.StartupConnectMode);
        Assert.Equal(TimeSpan.FromSeconds(5), transport.ConnectTimeout);
        Assert.Equal(TimeSpan.FromSeconds(10), transport.PublishTimeout);
        Assert.Equal(TimeSpan.FromMilliseconds(100), transport.MaxPollInterval);
        Assert.Equal(TimeSpan.FromSeconds(60), transport.ClaimIdleTime);
        Assert.Equal(TimeSpan.FromSeconds(5), transport.ClaimInterval);
        Assert.Equal(20, transport.MaxDeliveryCount);
        Assert.Equal(1_048_576, transport.MaxMessageBytes);
        Assert.Equal(TimeSpan.FromSeconds(30), transport.TrimInterval);
        Assert.Null(transport.DeadLetterMaxLength);
        Assert.Equal(TimeSpan.FromSeconds(10), transport.HealthInterval);

        Assert.IsAssignableFrom<IMessageTransport>(transport);
        Assert.IsAssignableFrom<ITransportHealthProbe>(transport);
        Assert.IsAssignableFrom<IDeadLetterQueueAdmin>(transport);
        Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);

        var hooks = new RedisTestHooks
        {
            BeforeAck = _ => Task.CompletedTask,
            BeforeDeadLetterAdd = () => Task.CompletedTask,
            OnAutoClaim = _ => { },
            OnHeartbeat = _ => { },
            OnTrim = _ => { },
        };
        Assert.NotNull(hooks.BeforeAck);
        Assert.NotNull(hooks.BeforeDeadLetterAdd);
        Assert.NotNull(hooks.OnAutoClaim);
        Assert.NotNull(hooks.OnHeartbeat);
        Assert.NotNull(hooks.OnTrim);

        Assert.NotNull(typeof(SimulatedCrashException));
    }

    [Fact]
    public void Capabilities_DeclaredTruthfully()
    {
        var transport = new RedisTransport();
        var caps = transport.Capabilities;

        Assert.True(caps.PublisherConfirms);
        Assert.False(caps.DelayedDelivery);
        Assert.False(caps.NativeDeadLettering);
        Assert.False(caps.Ordering);
        Assert.False(caps.Partitioning);
        Assert.False(caps.Transactions);
        Assert.True(caps.Durable);
        Assert.True(caps.Prefetch);
        Assert.True(caps.ConcurrentConsumers);
        Assert.False(caps.DelayedRedelivery);
        Assert.False(caps.TemporaryEndpoints);
        Assert.Equal(1_048_576 - 8_192, caps.MaxPayloadBytes);
        Assert.Equal(64, caps.MaxHeaderCount);
        Assert.Equal("redis", caps.MessagingSystem);
    }
}
