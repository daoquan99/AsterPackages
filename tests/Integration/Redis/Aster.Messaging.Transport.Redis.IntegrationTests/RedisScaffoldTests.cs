using Aster.Messaging.Transport;
using Aster.Messaging.Transport.ContractTests;
using Aster.Messaging.Transport.Redis;

namespace Aster.Messaging.Transport.Redis.IntegrationTests;

public sealed class RedisScaffoldTests
{
    [Fact]
    public void Redis_TestHooksAndContractTests_AreVisibleToIntegrationTests()
    {
        Assert.NotNull(typeof(RedisTestHooks));
        Assert.NotNull(typeof(RedisTransport));
        Assert.NotNull(typeof(SimulatedCrashException));
        Assert.NotNull(typeof(TransportContractTests));
    }
}
