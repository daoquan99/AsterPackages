namespace Aster.Messaging.Transport.Kafka;

/// <summary>
/// Rebalance notification payload passed to <see cref="KafkaTestHooks.OnRebalance"/>.
/// </summary>
/// <param name="Kind">Rebalance event kind: <c>"assigned"</c>, <c>"revoked"</c>, or <c>"lost"</c>.</param>
/// <param name="Partitions">The topic-partition pairs affected by the rebalance event.</param>
internal readonly record struct KafkaRebalanceEvent(
    string Kind,
    IReadOnlyList<(string Topic, int Partition)> Partitions);

/// <summary>
/// Internal test hooks (tech-design-p6-p9 §3.7 / §R1.5 / §R1.13) for deterministic Kafka failure-injection and rebalance testing.
/// </summary>
internal sealed class KafkaTestHooks
{
    public Func<TransportMessage, Task>? AfterHandlerBeforeStoreOffset { get; set; }

    public Func<Task>? BeforeDeadLetterProduce { get; set; }

    public Action<int>? OnConnectAttempt { get; set; }

    public Action<KafkaRebalanceEvent>? OnRebalance { get; set; }

    public Action<IReadOnlyList<(string Topic, int Partition, long Offset)>>? OnOffsetsCommitted { get; set; }

    public bool SkipFinalCommit { get; set; }
}
