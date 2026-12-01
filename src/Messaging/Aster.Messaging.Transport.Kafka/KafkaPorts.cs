using Confluent.Kafka;
using Confluent.Kafka.Admin;

namespace Aster.Messaging.Transport.Kafka;

/// <summary>
/// Minimal internal port wrapping <see cref="IConsumer{TKey, TValue}"/> for deterministic unit testing of partition workers and rebalance epochs.
/// </summary>
internal interface IKafkaConsumerPort : IDisposable
{
    IReadOnlyList<TopicPartition> Assignment { get; }

    void Subscribe(IEnumerable<string> topics);

    void Assign(IEnumerable<TopicPartitionOffset> partitions);

    void Assign(IEnumerable<TopicPartition> partitions);

    ConsumeResult<byte[]?, byte[]>? Consume(CancellationToken cancellationToken);

    ConsumeResult<byte[]?, byte[]>? Consume(TimeSpan timeout);

    void StoreOffset(TopicPartitionOffset offset);

    List<TopicPartitionOffset> Commit();

    void Commit(IEnumerable<TopicPartitionOffset> offsets);

    void Pause(IEnumerable<TopicPartition> partitions);

    void Resume(IEnumerable<TopicPartition> partitions);

    void Seek(TopicPartitionOffset tpo);

    WatermarkOffsets QueryWatermarkOffsets(TopicPartition topicPartition, TimeSpan timeout);

    void Close();
}

/// <summary>
/// Minimal internal port wrapping <see cref="IProducer{TKey, TValue}"/> for deterministic unit testing of publish, send, and dead-letter produce paths.
/// </summary>
internal interface IKafkaProducerPort : IDisposable
{
    Task<DeliveryResult<byte[]?, byte[]>> ProduceAsync(
        string topic,
        Message<byte[]?, byte[]> message,
        CancellationToken cancellationToken = default);

    int Flush(TimeSpan timeout);
}

/// <summary>
/// Minimal internal port wrapping <see cref="IAdminClient"/> for deterministic unit testing of topic provisioning, metadata checks, and health probing.
/// </summary>
internal interface IKafkaAdminPort : IDisposable
{
    Metadata GetMetadata(TimeSpan timeout);

    Metadata GetMetadata(string topic, TimeSpan timeout);

    Task<DescribeTopicsResult> DescribeTopicsAsync(
        TopicCollection topicCollection,
        DescribeTopicsOptions? options = null);

    Task CreateTopicsAsync(
        IEnumerable<TopicSpecification> topics,
        CreateTopicsOptions? options = null);

    Task DeleteTopicsAsync(
        IEnumerable<string> topics,
        DeleteTopicsOptions? options = null);

    Task<List<DescribeConfigsResult>> DescribeConfigsAsync(
        IEnumerable<ConfigResource> resources,
        DescribeConfigsOptions? options = null);
}
