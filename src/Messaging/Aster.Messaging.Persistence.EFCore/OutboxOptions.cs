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

    /// <summary>
    /// Internal test/harness-only override for outbox ID generation (used by load harness A/B comparisons).
    /// </summary>
    internal IOutboxIdGenerator? IdGeneratorOverride { get; set; }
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

    /// <summary>
    /// Gets or sets the duplicate-detection mode for incoming messages.
    /// Defaults to <see cref="InboxDuplicateCheck.InsertFirst"/>.
    /// </summary>
    public InboxDuplicateCheck DuplicateCheck { get; set; } = InboxDuplicateCheck.InsertFirst;
}
