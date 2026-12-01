using Aster.Messaging.Transport.Kafka;

namespace Aster.Messaging.Transport.Kafka.IntegrationTests;

public sealed class KafkaIntegrationScaffoldTests
{
    [Fact]
    public void KafkaTestHooks_AreVisibleToIntegrationTests()
    {
        Assert.NotNull(typeof(KafkaTestHooks));
        Assert.NotNull(typeof(KafkaRebalanceEvent));
    }
}
