using System.Diagnostics;
using System.Globalization;

namespace Aster.Messaging.Transport.Kafka;

/// <summary>
/// Enriches <c>Aster.Messaging</c> spans with Kafka consumer group and partition tags
/// (<c>messaging.consumer.group.name</c>, <c>messaging.destination.partition.id</c>) when an external telemetry listener samples them.
/// </summary>
internal static class KafkaActivityEnricher
{
    private const string MessagingSourceName = "Aster.Messaging";
    private const string ConsumerGroupTag = "messaging.consumer.group.name";
    private const string PartitionIdTag = "messaging.destination.partition.id";

    internal sealed class ConsumerSpanScope(string consumerGroup, string partitionId)
    {
        public string ConsumerGroup { get; } = consumerGroup;
        public string PartitionId { get; } = partitionId;
        public bool Consumed { get; set; }
    }

    private static readonly AsyncLocal<ConsumerSpanScope?> CurrentScope = new();

    // Passive listener: returns ActivitySamplingResult.None so it never forces tracing on when no external listener is present.
    // When an external listener samples the Aster.Messaging Consumer activity, ActivityStarted attaches Kafka tags.
    private static readonly ActivityListener PassiveListener = CreateAndRegisterListener();

    private static ActivityListener CreateAndRegisterListener()
    {
        var listener = new ActivityListener
        {
            ShouldListenTo = static source => string.Equals(source.Name, MessagingSourceName, StringComparison.Ordinal),
            Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.None,
            ActivityStarted = static activity =>
            {
                var scope = CurrentScope.Value;
                if (scope is not null
                    && !scope.Consumed
                    && activity.Kind == ActivityKind.Consumer
                    && activity.IsAllDataRequested)
                {
                    scope.Consumed = true;
                    activity.SetTag(ConsumerGroupTag, scope.ConsumerGroup);
                    activity.SetTag(PartitionIdTag, scope.PartitionId);
                }
            },
        };
        ActivitySource.AddActivityListener(listener);
        return listener;
    }

    public static ScopeHandle BeginConsumerSpanScope(string consumerGroup, int partition)
    {
        // Touch static PassiveListener so registration occurs once before the first consumer invocation.
        _ = PassiveListener;
        var previous = CurrentScope.Value;
        CurrentScope.Value = new ConsumerSpanScope(consumerGroup, partition.ToString(CultureInfo.InvariantCulture));
        return new ScopeHandle(previous);
    }

    public static void EnrichCurrentProducerSpan(int partition)
    {
        var activity = Activity.Current;
        if (activity is { IsAllDataRequested: true, Kind: ActivityKind.Producer }
            && string.Equals(activity.Source.Name, MessagingSourceName, StringComparison.Ordinal))
        {
            activity.SetTag(PartitionIdTag, partition.ToString(CultureInfo.InvariantCulture));
        }
    }

    internal readonly struct ScopeHandle(ConsumerSpanScope? previous) : IDisposable
    {
        public void Dispose() => CurrentScope.Value = previous;
    }
}
