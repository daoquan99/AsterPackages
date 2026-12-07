using Aster.Messaging.Persistence;

namespace Aster.Messaging.Persistence.EntityFrameworkCore;

/// <summary>
/// Configuration options for the background outbox dispatcher.
/// </summary>
/// <remarks>
/// <para>
/// Using an outbox dispatcher with an in-memory transport across multiple service replicas is not meaningful
/// because in-memory transports are process-local and non-durable.
/// </para>
/// <para>
/// Transport-unavailability circuit backoff (exponential 1 s to 30 s) is global to the dispatcher instance:
/// when any target transport is unavailable, the dispatcher pauses polling across all transports it claims
/// until the backoff elapses.
/// </para>
/// </remarks>
public sealed class OutboxDispatcherOptions
{
    /// <summary>
    /// Gets or sets the maximum number of deliveries claimed per polling batch. Defaults to 50.
    /// </summary>
    public int BatchSize { get; set; } = 50;

    /// <summary>
    /// Gets or sets the lease duration granted per claimed batch. Defaults to 30 seconds.
    /// Must be strictly greater than <c>2 * PublishTimeout</c>.
    /// </summary>
    public TimeSpan LeaseDuration { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Gets or sets the publish/send timeout. Defaults to 10 seconds.
    /// Must satisfy <c>PublishTimeout * 2 &lt; LeaseDuration</c>.
    /// </summary>
    /// <remarks>
    /// For sequential dispatch (<see cref="MaxPublishConcurrency"/> = 1) or non-native-batch transports, this timeout
    /// applies per delivery. For native-batch transports when <see cref="MaxPublishConcurrency"/> &gt; 1, a single
    /// <see cref="PublishTimeout"/> deadline applies to the entire chunk of up to <c>min(BatchSize, 1000)</c>
    /// deliveries (<c>TransportBatch.MaxItems</c>); configure it so that
    /// <c>(BatchSize * averagePayloadBytes) / availableBandwidth &lt; PublishTimeout</c>.
    /// </remarks>
    public TimeSpan PublishTimeout { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>
    /// Gets or sets the delay between polls when no deliveries are due. Defaults to 1 second.
    /// </summary>
    public TimeSpan PollInterval { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Gets or sets the maximum number of delivery attempts before dead-lettering. Defaults to 10.
    /// </summary>
    public int MaxAttempts { get; set; } = 10;

    /// <summary>
    /// Gets or sets the initial exponential backoff delay after the first retryable failure. Defaults to 1 second.
    /// </summary>
    public TimeSpan InitialRetryDelay { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Gets or sets the upper bound for exponential retry backoff delay. Defaults to 5 minutes.
    /// </summary>
    public TimeSpan MaxRetryDelay { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Gets or sets the symmetric jitter fraction (<c>±JitterFactor</c>) applied to retry delays, in <c>[0.0, 1.0]</c>. Defaults to 0.2.
    /// </summary>
    public double JitterFactor { get; set; } = 0.2;

    /// <summary>
    /// Gets or sets a value indicating whether background polling is enabled. Defaults to <see langword="true"/>.
    /// </summary>
    public bool Enabled { get; set; } = true;

    /// <summary>
    /// Gets or sets the interval at which the dispatcher refreshes cached <see cref="IOutboxAdmin.GetStatistics"/> snapshots
    /// for telemetry gauges and health checks. Set to <see cref="TimeSpan.Zero"/> to disable; otherwise at least 5 seconds.
    /// Defaults to 30 seconds.
    /// </summary>
    public TimeSpan StatisticsInterval { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Gets or sets the concurrency permit budget per dispatcher run (1 to 256).
    /// Defaults to 1 (sequential baseline dispatch). Values greater than 1 require an <see cref="IOutboxBatchStore"/>
    /// and preserve claim order only per consecutive success within a <c>(transport, PartitionKey)</c> lane.
    /// </summary>
    /// <remarks>
    /// <para>
    /// This value (<c>C</c>) controls the semaphore permit count (and maximum concurrent key-lanes for transports
    /// without native batching), not the in-flight item cap within a native-batch chunk. For transports supporting
    /// native batching, each sequential chunk carries up to <c>min(BatchSize, 1000)</c> (<c>TransportBatch.MaxItems</c>)
    /// items and reserves <c>min(chunk.Count, MaxPublishConcurrency)</c> permits.
    /// </para>
    /// <para>
    /// When an item fails with a retryable error mid-chunk on a native-batch transport, later chunks skip and release
    /// subsequent items with that <c>PartitionKey</c> without attempt penalty, while items with the same key already
    /// submitted in the same chunk may still publish (blast radius up to the chunk size rather than <c>C - 1</c>).
    /// </para>
    /// <para>
    /// <b>Permit release &amp; mark completion trade-offs:</b> Publish concurrency permits (<c>C</c>) are released
    /// <i>before</i> executing database completion I/O (<c>MarkPublishedBatch</c>, <c>Reschedule</c>, or
    /// <c>MarkDeadLettered</c>) so slow or retrying SQL operations on one transport or lane do not stall unrelated
    /// transports/lanes. The trade-off under flaky SQL is that unrelated lanes keep acquiring permits and publishing
    /// (increasing the window of potential at-least-once duplicates if mark persistence fails and leases expire), and
    /// concurrent database mark operations are bounded by the active dispatcher worker count (key-lane workers plus
    /// native-batch transport workers and final buffer flush) rather than strictly <c>C</c>. Additionally, when a
    /// mark retry returns not-found after an earlier timed-out or interrupted attempt, the dispatcher emits
    /// <c>mark_outcome_unknown</c> at <c>Information</c> (EventIds 3066/3067) instead of <c>lease_lost</c> (<c>Warning</c>),
    /// avoiding false-alarm warnings when the timed-out attempt committed server-side at the cost of potentially
    /// masking a real lease loss after a timed-out attempt.
    /// </para>
    /// </remarks>
    public int MaxPublishConcurrency { get; set; } = 1;
}
