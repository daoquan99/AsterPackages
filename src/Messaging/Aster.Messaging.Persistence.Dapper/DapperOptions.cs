using System.Data.Common;
using Aster.Messaging.Persistence;

namespace Aster.Messaging.Persistence.Dapper;

/// <summary>
/// Provider-neutral configuration options for ASTER Messaging Dapper persistence.
/// </summary>
public sealed class AsterDapperMessagingOptions
{
    /// <summary>
    /// Gets or sets the database connection string used when <see cref="ConnectionFactory"/> is not supplied.
    /// </summary>
    public string? ConnectionString { get; set; }

    /// <summary>
    /// Gets or sets an optional factory creating an unopened <see cref="DbConnection"/> for background workers,
    /// stores, and schema initialization (for example from a configured data source).
    /// </summary>
    public Func<IServiceProvider, DbConnection>? ConnectionFactory { get; set; }

    /// <summary>
    /// Gets or sets the database schema containing ASTER messaging tables. Defaults to <c>"messaging"</c>.
    /// </summary>
    public string Schema { get; set; } = "messaging";

    /// <summary>
    /// Gets or sets the optional default transport name used when <see cref="DapperOutboxPublishOptions.Transports"/>
    /// is empty during outbox enqueue operations.
    /// </summary>
    public string? DefaultTransport { get; set; }

    /// <summary>
    /// Gets or sets the minimum number of deliveries in a batch (having uniform scheduling) required to use
    /// provider bulk insert (<c>SqlBulkCopy</c> on SQL Server, binary <c>COPY</c> on PostgreSQL) instead of
    /// parameterized multi-row <c>INSERT</c>. Defaults to <c>32</c>.
    /// </summary>
    public int BulkInsertThreshold { get; set; } = 32;

    /// <summary>
    /// Gets or sets the ADO.NET command timeout applied to Dapper store commands. Defaults to 30 seconds.
    /// </summary>
    public TimeSpan CommandTimeout { get; set; } = TimeSpan.FromSeconds(30);

    /// <summary>
    /// Gets or sets whether the startup hosted validator verifies database connectivity, required tables,
    /// columns (including <c>OutboxDeliveries.Sequence</c>), and indexes before the host finishes starting.
    /// Defaults to <see langword="true"/>.
    /// </summary>
    public bool ValidateSchemaOnStartup { get; set; } = true;
}

/// <summary>
/// Options controlling outbox routing, scheduling, and envelope metadata when enqueuing messages via Dapper.
/// </summary>
public sealed class DapperOutboxPublishOptions : MessageOptions
{
    /// <summary>
    /// Gets or sets an optional point-to-point destination endpoint name (triggers a send delivery rather than a publish).
    /// </summary>
    public string? SendTo { get; set; }

    /// <summary>
    /// Gets the explicit target transport names for delivery. When empty, the configured default transport is used.
    /// </summary>
    public IList<string> Transports { get; } = [];

    /// <summary>
    /// Gets or sets an optional earliest UTC timestamp at which the message may be dispatched.
    /// </summary>
    public DateTimeOffset? NotBefore { get; set; }
}

/// <summary>
/// Configuration options for the Dapper transactional inbox consume middleware.
/// </summary>
public sealed class AsterDapperInboxOptions
{
    /// <summary>
    /// Gets the consumer CLR types protected by inbox idempotency deduplication.
    /// </summary>
    public ISet<Type> Consumers { get; } = new HashSet<Type>();

    /// <summary>
    /// Gets or sets the duplicate check strategy. Defaults to <see cref="InboxDuplicateCheck.InsertFirst"/>.
    /// </summary>
    public InboxDuplicateCheck DuplicateCheck { get; set; } = InboxDuplicateCheck.InsertFirst;
}

/// <summary>
/// Configuration options for the Dapper saga persistence store.
/// </summary>
public sealed class AsterDapperSagaStoreOptions
{
    /// <summary>
    /// Gets the saga handler CLR types (<c>TSaga</c>) managed by the Dapper saga store and matched via
    /// <see cref="Aster.Messaging.Sagas.ISagaStore.CanStore(Type)"/> during startup validation.
    /// </summary>
    public ISet<Type> Sagas { get; } = new HashSet<Type>();
}

/// <summary>
/// Configuration options for background retention cleanup of published outbox deliveries,
/// processed inbox records, and completed sagas.
/// </summary>
public sealed class AsterDapperCleanupOptions
{
    /// <summary>
    /// Gets or sets whether periodic background cleanup is enabled. Defaults to <see langword="true"/>.
    /// </summary>
    public bool Enabled { get; set; } = true;

    /// <summary>
    /// Gets or sets the interval between cleanup sweeps. Defaults to 15 minutes.
    /// </summary>
    public TimeSpan Interval { get; set; } = TimeSpan.FromMinutes(15);

    /// <summary>
    /// Gets or sets how long published outbox deliveries and orphaned outbox messages are retained before deletion.
    /// Defaults to 7 days.
    /// </summary>
    public TimeSpan PublishedOutboxRetention { get; set; } = TimeSpan.FromDays(7);

    /// <summary>
    /// Gets or sets how long processed inbox deduplication records are retained before deletion.
    /// Defaults to 7 days.
    /// </summary>
    public TimeSpan ProcessedInboxRetention { get; set; } = TimeSpan.FromDays(7);

    /// <summary>
    /// Gets or sets how long completed saga instances are retained before deletion, or <see langword="null"/> to keep indefinitely.
    /// Defaults to 30 days.
    /// </summary>
    public TimeSpan? CompletedSagaRetention { get; set; } = TimeSpan.FromDays(30);

    /// <summary>
    /// Gets or sets the minimum replay window enforced against <see cref="PublishedOutboxRetention"/> so recently
    /// published records are not purged within the expected replay horizon. Defaults to 24 hours.
    /// </summary>
    public TimeSpan ReplayHorizon { get; set; } = TimeSpan.FromHours(24);

    /// <summary>
    /// Gets or sets the maximum number of rows deleted per batch statement. Defaults to <c>1000</c>.
    /// </summary>
    public int BatchSize { get; set; } = 1000;

    /// <summary>
    /// Gets or sets the maximum number of delete batches executed per store per sweep. Defaults to <c>10</c>.
    /// </summary>
    public int MaxBatchesPerRun { get; set; } = 10;
}
