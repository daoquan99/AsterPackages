namespace Aster.Messaging.Persistence.EntityFrameworkCore;

/// <summary>
/// Configuration options for the background messaging persistence cleanup hosted service.
/// </summary>
public sealed class MessagingCleanupOptions
{
    /// <summary>
    /// Gets or sets a value indicating whether background cleanup is enabled. Defaults to <see langword="false"/>.
    /// </summary>
    public bool Enabled { get; set; }

    /// <summary>
    /// Gets or sets the interval between cleanup sweeps (10 seconds to 1 day). Defaults to 5 minutes.
    /// </summary>
    public TimeSpan Interval { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Gets or sets the retention window for published outbox messages (at least 1 hour). Defaults to 7 days.
    /// </summary>
    public TimeSpan PublishedOutboxRetention { get; set; } = TimeSpan.FromDays(7);

    /// <summary>
    /// Gets or sets the retention window for processed inbox entries (at least 1 hour). Defaults to 7 days.
    /// </summary>
    public TimeSpan ProcessedInboxRetention { get; set; } = TimeSpan.FromDays(7);

    /// <summary>
    /// Gets or sets the optional retention window for completed saga states. When <see langword="null"/>, saga states are not deleted.
    /// </summary>
    public TimeSpan? CompletedSagaRetention { get; set; }

    /// <summary>
    /// Gets or sets the expected operational replay/requeue horizon used to warn when <see cref="ProcessedInboxRetention"/> is too short.
    /// Defaults to 3 days.
    /// </summary>
    public TimeSpan ReplayHorizon { get; set; } = TimeSpan.FromDays(3);

    /// <summary>
    /// Gets or sets the maximum number of rows deleted per batch (1 to 5,000). Defaults to 500.
    /// </summary>
    public int BatchSize { get; set; } = 500;

    /// <summary>
    /// Gets or sets the maximum number of delete batches executed per entity type per sweep (1 to 1,000). Defaults to 20.
    /// </summary>
    public int MaxBatchesPerRun { get; set; } = 20;

    /// <summary>
    /// Internal harness-only override allowing retention windows shorter than 1 hour (must still be positive).
    /// </summary>
    internal bool AllowShortRetentionForTesting { get; set; }
}

/// <summary>
/// EF Core entity mapped to the shared <c>SagaStates</c> table.
/// </summary>
public sealed class SagaStateEntity
{
    /// <summary>
    /// Gets or sets the logical saga name (part of the composite primary key).
    /// </summary>
    public string SagaName { get; set; } = string.Empty;

    /// <summary>
    /// Gets or sets the saga correlation identifier (part of the composite primary key).
    /// </summary>
    public string CorrelationId { get; set; } = string.Empty;

    /// <summary>
    /// Gets or sets optional informational tenant metadata associated with this saga instance (not an authorization boundary).
    /// </summary>
    public string? TenantId { get; set; }

    /// <summary>
    /// Gets or sets the current saga state name.
    /// </summary>
    public string CurrentState { get; set; } = string.Empty;

    /// <summary>
    /// Gets or sets the UTF-8 JSON-serialized saga state payload.
    /// </summary>
    public string Data { get; set; } = string.Empty;

    /// <summary>
    /// Gets or sets the UTC timestamp when the saga row was created.
    /// </summary>
    public DateTime CreatedAtUtc { get; set; }

    /// <summary>
    /// Gets or sets the UTC timestamp when the saga row was last updated.
    /// </summary>
    public DateTime UpdatedAtUtc { get; set; }

    /// <summary>
    /// Gets or sets the UTC timestamp when the saga completed, or <see langword="null"/> if still active.
    /// </summary>
    public DateTime? CompletedAtUtc { get; set; }

    /// <summary>
    /// Gets or sets the SQL Server rowversion optimistic concurrency token.
    /// </summary>
    public byte[] Version { get; set; } = [];
}

/// <summary>
/// Configuration options for binding an EF Core <see cref="Microsoft.EntityFrameworkCore.DbContext"/> as an ASTER saga store.
/// </summary>
public sealed class AsterSagaStoreOptions
{
    /// <summary>
    /// Gets or sets the database schema hosting the shared <c>SagaStates</c> table. Defaults to <c>"messaging"</c>.
    /// </summary>
    public string Schema { get; set; } = PersistenceSchemaValidation.DefaultSchema;

    /// <summary>
    /// Gets the required non-empty set of saga CLR types stored in this <see cref="Microsoft.EntityFrameworkCore.DbContext"/>.
    /// </summary>
    public ISet<Type> Sagas { get; } = new HashSet<Type>();
}
