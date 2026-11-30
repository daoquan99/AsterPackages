using Aster.Messaging.Transport.Kafka;

namespace Aster.Messaging.Transport.Kafka.Tests;

public sealed class KafkaScaffoldTests
{
    [Fact]
    public void KafkaTransport_ContractAndSeamTypes_AreAccessible()
    {
        Assert.NotNull(typeof(KafkaTransport));
        Assert.NotNull(typeof(KafkaTestHooks));
        Assert.NotNull(typeof(IKafkaConsumerPort));
        Assert.NotNull(typeof(IKafkaProducerPort));
        Assert.NotNull(typeof(IKafkaAdminPort));
        Assert.NotNull(typeof(KafkaRebalanceEvent));
    }
}
