namespace Aster.Messaging.Persistence.EntityFrameworkCore;

/// <summary>
/// Options controlling how a message is enqueued into the transactional outbox.
/// </summary>
public sealed class OutboxPublishOptions : MessageOptions
{
    /// <summary>
    /// Gets the list of target transport names. When empty, <see cref="AsterOutboxOptions.DefaultTransport"/> is used.
    /// Transport names are normalized to canonical registered names and deduplicated.
    /// </summary>
    public IList<string> Transports { get; } = new List<string>();

    /// <summary>
    /// Gets or sets an optional point-to-point destination endpoint name.
    /// When <see langword="null"/>, the delivery destination is <c>"publish:&lt;message-type&gt;/v&lt;schema-version&gt;"</c>;
    /// otherwise it is <c>"send:&lt;endpoint&gt;"</c>.
    /// </summary>
    public string? SendTo { get; set; }

    /// <summary>
    /// Gets or sets an optional UTC eligibility timestamp before which the outbox dispatcher must not claim this message.
    /// Values more than 365 days in the future throw <see cref="ArgumentOutOfRangeException"/>.
    /// </summary>
    /// <remarks>
    /// Values less than or equal to the application's <see cref="TimeProvider"/> UTC clock enqueue for immediate delivery
    /// using the database clock (<c>SYSUTCDATETIME()</c>). Future values are written to <see cref="OutboxDelivery.NextAttemptAtUtc"/>
    /// in UTC; clock skew between the application clock and database server clock affects scheduled delivery accuracy.
    /// </remarks>
    public DateTimeOffset? NotBefore { get; set; }
}

/// <summary>
/// Configuration options for <see cref="IOutboxPublisher{TDbContext}"/> bound to a module <c>DbContext</c>.
/// </summary>
public sealed class AsterOutboxOptions
{
    /// <summary>
    /// Gets or sets the database schema hosting the shared outbox tables. Defaults to <c>"messaging"</c>.
    /// </summary>
    public string Schema { get; set; } = PersistenceSchemaValidation.DefaultSchema;

    /// <summary>
    /// Gets or sets the default target transport name used when <see cref="OutboxPublishOptions.Transports"/> is empty.
    /// </summary>
    public string? DefaultTransport { get; set; }
}

/// <summary>
/// Configuration options for the transactional inbox consume middleware bound to a module <c>DbContext</c>.
/// Consumers registered here execute inside a database transaction that inserts an <see cref="InboxMessage"/> row
/// and may be retried when EF Core's configured execution strategy retries transient database failures.
/// </summary>
/// <remarks>
/// <para>
/// At the start of each execution-strategy attempt (and on duplicate suppression), the inbox middleware calls
/// <c>ChangeTracker.Clear()</c> on the scoped <c>DbContext</c>. Any entities tracked by outer consume middleware
/// sharing the same <c>DbContext</c> scope will be detached before the consumer runs.
/// </para>
/// <para>
/// <see cref="InboxMessage.ProcessedAtUtc"/> is stamped from the application clock (<see cref="TimeProvider"/>),
/// not the database server clock.
/// </para>
/// </remarks>
public sealed class AsterInboxOptions
{
    /// <summary>
    /// Gets or sets the database schema hosting the shared inbox table. Defaults to <c>"messaging"</c>.
    /// </summary>
    public string Schema { get; set; } = PersistenceSchemaValidation.DefaultSchema;

    /// <summary>
    /// Gets the set of concrete consumer CLR types whose consumption executes inside the inbox transaction.
    /// </summary>
    public ISet<Type> Consumers { get; } = new HashSet<Type>();
}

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
    /// Gets or sets the per-delivery publish/send timeout. Defaults to 10 seconds.
    /// Must satisfy <c>PublishTimeout * 2 &lt; LeaseDuration</c>.
    /// </summary>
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
}
