using Aster.Messaging.Transport;
using Aster.Messaging.Transport.Redis;

namespace Aster.Messaging.Transport.Redis.Tests;

public sealed class RedisScaffoldTests
{
    [Fact]
    public void Redis_ContractsAndTestHooks_AreAccessible_AndTransportStubThrowsPlanned()
    {
        Assert.Equal(0, (int)RedisStartupConnectMode.Block);
        Assert.Equal(1, (int)RedisStartupConnectMode.Background);

        var sec = new RedisSecurityOptions();
        Assert.False(sec.UseTls);
        Assert.False(sec.AllowPlaintextCredentials);

        var ex = Assert.Throws<NotImplementedException>(() => new RedisTransport());
        Assert.Contains("Planned: w3-redis", ex.Message, StringComparison.Ordinal);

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
}
