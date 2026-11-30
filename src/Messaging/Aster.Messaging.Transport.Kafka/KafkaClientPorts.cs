using Confluent.Kafka;
using Confluent.Kafka.Admin;

namespace Aster.Messaging.Transport.Kafka;

internal interface IKafkaPortFactory
{
    IKafkaAdminPort CreateAdmin(AdminClientConfig config, Action<Error> errorHandler, Action<LogMessage> logHandler);

    IKafkaProducerPort CreateProducer(ProducerConfig config, Action<Error> errorHandler, Action<LogMessage> logHandler);

    IKafkaConsumerPort CreateConsumer(
        ConsumerConfig config,
        Action<Error> errorHandler,
        Action<LogMessage> logHandler,
        Action<List<TopicPartition>>? assignedHandler,
        Action<List<TopicPartitionOffset>>? revokedHandler,
        Action<List<TopicPartitionOffset>>? lostHandler,
        Action<CommittedOffsets>? offsetsCommittedHandler);
}

internal sealed class DefaultKafkaPortFactory : IKafkaPortFactory
{
    public static readonly DefaultKafkaPortFactory Instance = new();

    private DefaultKafkaPortFactory()
    {
    }

    public IKafkaAdminPort CreateAdmin(AdminClientConfig config, Action<Error> errorHandler, Action<LogMessage> logHandler)
    {
        var client = new AdminClientBuilder(config)
            .SetErrorHandler((_, e) => errorHandler(e))
            .SetLogHandler((_, m) => logHandler(m))
            .Build();
        return new ConfluentKafkaAdminPort(client);
    }

    public IKafkaProducerPort CreateProducer(ProducerConfig config, Action<Error> errorHandler, Action<LogMessage> logHandler)
    {
        var producer = new ProducerBuilder<byte[]?, byte[]>(config)
            .SetErrorHandler((_, e) => errorHandler(e))
            .SetLogHandler((_, m) => logHandler(m))
            .Build();
        return new ConfluentKafkaProducerPort(producer);
    }

    public IKafkaConsumerPort CreateConsumer(
        ConsumerConfig config,
        Action<Error> errorHandler,
        Action<LogMessage> logHandler,
        Action<List<TopicPartition>>? assignedHandler,
        Action<List<TopicPartitionOffset>>? revokedHandler,
        Action<List<TopicPartitionOffset>>? lostHandler,
        Action<CommittedOffsets>? offsetsCommittedHandler)
    {
        var builder = new ConsumerBuilder<byte[]?, byte[]>(config)
            .SetErrorHandler((_, e) => errorHandler(e))
            .SetLogHandler((_, m) => logHandler(m));

        if (assignedHandler is not null)
        {
            builder.SetPartitionsAssignedHandler((_, partitions) => assignedHandler(partitions));
        }

        if (revokedHandler is not null)
        {
            builder.SetPartitionsRevokedHandler((_, partitions) => revokedHandler(partitions));
        }

        if (lostHandler is not null)
        {
            builder.SetPartitionsLostHandler((_, partitions) => lostHandler(partitions));
        }

        if (offsetsCommittedHandler is not null)
        {
            builder.SetOffsetsCommittedHandler((_, offsets) => offsetsCommittedHandler(offsets));
        }

        return new ConfluentKafkaConsumerPort(builder.Build());
    }
}

internal sealed class ConfluentKafkaAdminPort(IAdminClient inner) : IKafkaAdminPort
{
    public Metadata GetMetadata(TimeSpan timeout) => inner.GetMetadata(timeout);

    public Metadata GetMetadata(string topic, TimeSpan timeout) => inner.GetMetadata(topic, timeout);

    public Task<DescribeTopicsResult> DescribeTopicsAsync(TopicCollection topicCollection, DescribeTopicsOptions? options = null) =>
        inner.DescribeTopicsAsync(topicCollection, options);

    public Task CreateTopicsAsync(IEnumerable<TopicSpecification> topics, CreateTopicsOptions? options = null) =>
        inner.CreateTopicsAsync(topics, options);

    public Task DeleteTopicsAsync(IEnumerable<string> topics, DeleteTopicsOptions? options = null) =>
        inner.DeleteTopicsAsync(topics, options);

    public Task<List<DescribeConfigsResult>> DescribeConfigsAsync(IEnumerable<ConfigResource> resources, DescribeConfigsOptions? options = null) =>
        inner.DescribeConfigsAsync(resources, options);

    public void Dispose() => inner.Dispose();
}

internal sealed class ConfluentKafkaProducerPort(IProducer<byte[]?, byte[]> inner) : IKafkaProducerPort
{
    public Task<DeliveryResult<byte[]?, byte[]>> ProduceAsync(
        string topic,
        Message<byte[]?, byte[]> message,
        CancellationToken cancellationToken = default) =>
        inner.ProduceAsync(topic, message, cancellationToken);

    public int Flush(TimeSpan timeout) => inner.Flush(timeout);

    public void Dispose() => inner.Dispose();
}

internal sealed class ConfluentKafkaConsumerPort(IConsumer<byte[]?, byte[]> inner) : IKafkaConsumerPort
{
    public IReadOnlyList<TopicPartition> Assignment => inner.Assignment;

    public void Subscribe(IEnumerable<string> topics) => inner.Subscribe(topics);

    public void Assign(IEnumerable<TopicPartitionOffset> partitions) => inner.Assign(partitions);

    public void Assign(IEnumerable<TopicPartition> partitions) => inner.Assign(partitions);

    public ConsumeResult<byte[]?, byte[]>? Consume(CancellationToken cancellationToken) => inner.Consume(cancellationToken);

    public ConsumeResult<byte[]?, byte[]>? Consume(TimeSpan timeout) => inner.Consume(timeout);

    public void StoreOffset(TopicPartitionOffset offset) => inner.StoreOffset(offset);

    public List<TopicPartitionOffset> Commit() => inner.Commit();

    public void Commit(IEnumerable<TopicPartitionOffset> offsets) => inner.Commit(offsets);

    public void Pause(IEnumerable<TopicPartition> partitions) => inner.Pause(partitions);

    public void Resume(IEnumerable<TopicPartition> partitions) => inner.Resume(partitions);

    public void Seek(TopicPartitionOffset tpo) => inner.Seek(tpo);

    public WatermarkOffsets QueryWatermarkOffsets(TopicPartition topicPartition, TimeSpan timeout) =>
        inner.QueryWatermarkOffsets(topicPartition, timeout);

    public void Close() => inner.Close();

    public void Dispose() => inner.Dispose();
}
