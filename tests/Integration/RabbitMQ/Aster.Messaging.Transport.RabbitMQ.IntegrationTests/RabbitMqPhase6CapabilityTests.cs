namespace Aster.Messaging.Transport.RabbitMQ.IntegrationTests;

public sealed class RabbitMqPhase6CapabilityTests
{
    [Fact]
    public async Task Phase6_TransportImplementsFrozenOptionalContracts()
    {
        await using var transport = new RabbitMqTransport();
        Assert.IsAssignableFrom<ITransportRedeliveryScheduler>(transport);
        Assert.IsAssignableFrom<IDeadLetterQueueAdmin>(transport);
        Assert.IsAssignableFrom<ITransportHealthProbe>(transport);
        Assert.True(transport.Capabilities.DelayedRedelivery);
        Assert.True(transport.Capabilities.TemporaryEndpoints);
        Assert.Equal("rabbitmq", transport.Capabilities.MessagingSystem);
        Assert.False(transport.Capabilities.DelayedDelivery);
    }
}
