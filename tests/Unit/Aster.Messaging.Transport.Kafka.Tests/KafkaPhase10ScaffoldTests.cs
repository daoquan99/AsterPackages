using Aster.Messaging.Transport.Kafka;

namespace Aster.Messaging.Transport.Kafka.Tests;

public sealed class KafkaPhase10ScaffoldTests
{
    [Fact]
    public void KafkaTransport_ProducerTuningProperties_HaveExpectedDefaults()
    {
        Assert.Equal(0, (int)KafkaCompression.None);
        Assert.Equal(1, (int)KafkaCompression.Gzip);
        Assert.Equal(2, (int)KafkaCompression.Snappy);
        Assert.Equal(3, (int)KafkaCompression.Lz4);
        Assert.Equal(4, (int)KafkaCompression.Zstd);

        var transport = new KafkaTransport();
        Assert.Null(transport.ProducerLinger);
        Assert.Null(transport.ProducerBatchSizeBytes);
        Assert.Equal(KafkaCompression.None, transport.ProducerCompression);

        transport.ProducerLinger = TimeSpan.FromMilliseconds(5);
        transport.ProducerBatchSizeBytes = 65536;
        transport.ProducerCompression = KafkaCompression.Lz4;

        Assert.Equal(TimeSpan.FromMilliseconds(5), transport.ProducerLinger);
        Assert.Equal(65536, transport.ProducerBatchSizeBytes);
        Assert.Equal(KafkaCompression.Lz4, transport.ProducerCompression);
    }
}
