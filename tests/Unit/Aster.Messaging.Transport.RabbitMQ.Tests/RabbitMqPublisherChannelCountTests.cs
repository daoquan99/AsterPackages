namespace Aster.Messaging.Transport.RabbitMQ.Tests;

public sealed class RabbitMqPublisherChannelCountTests
{
    [Fact]
    public void PublisherChannelCount_AllowsUpTo128_AndRejectsOutOfRange()
    {
        var transport = new RabbitMqTransport();

        Assert.Throws<ArgumentOutOfRangeException>(() => transport.PublisherChannelCount = 0);
        Assert.Throws<ArgumentOutOfRangeException>(() => transport.PublisherChannelCount = 129);

        foreach (var valid in new[] { 1, 16, 64, 128 })
        {
            transport.PublisherChannelCount = valid;
            Assert.Equal(valid, transport.PublisherChannelCount);
        }
    }

    [Fact]
    public void PublisherChannelCount_Default_RemainsClampedTo16()
    {
        var transport = new RabbitMqTransport();

        Assert.Equal(Math.Clamp(Environment.ProcessorCount, 1, 16), transport.PublisherChannelCount);
    }
}
