using System.Diagnostics.CodeAnalysis;

namespace Aster.Messaging.Persistence.EntityFrameworkCore;

/// <summary>
/// Persisted immutable outbox message payload and envelope metadata shared across module DbContexts.
/// </summary>
public sealed class OutboxMessage
{
    /// <summary>
    /// Gets or sets the surrogate primary key of the outbox message row.
    /// </summary>
    public Guid Id { get; set; }

    /// <summary>
    /// Gets or sets the unique message identifier preserved verbatim from the outgoing <see cref="MessageEnvelope"/>.
    /// </summary>
    public string MessageId { get; set; } = string.Empty;

    /// <summary>
    /// Gets or sets the logical message contract name.
    /// </summary>
    public string MessageType { get; set; } = string.Empty;

    /// <summary>
    /// Gets or sets the positive schema version of the message contract.
    /// </summary>
    public int SchemaVersion { get; set; }

    /// <summary>
    /// Gets or sets the MIME content type of <see cref="Payload"/>.
    /// </summary>
    public string ContentType { get; set; } = string.Empty;

    /// <summary>
    /// Gets or sets the serialized UTF-8 JSON message payload.
    /// </summary>
    public string Payload { get; set; } = string.Empty;

    /// <summary>
    /// Gets or sets the serialized JSON object of custom message headers.
    /// </summary>
    public string Headers { get; set; } = "{}";

    /// <summary>
    /// Gets or sets the UTC timestamp when the message envelope was created.
    /// </summary>
    public DateTime CreatedAtUtc { get; set; }

    /// <summary>
    /// Gets or sets the optional correlation identifier.
    /// </summary>
    public string? CorrelationId { get; set; }

    /// <summary>
    /// Gets or sets the optional causation identifier.
    /// </summary>
    public string? CausationId { get; set; }

    /// <summary>
    /// Gets or sets the optional W3C traceparent header.
    /// </summary>
    public string? TraceParent { get; set; }

    /// <summary>
    /// Gets or sets optional informational tenant metadata.
    /// This value is NOT an authorization boundary; consumers must authorize explicitly.
    /// </summary>
    public string? TenantId { get; set; }

    /// <summary>
    /// Gets or sets the optional partition key.
    /// </summary>
    public string? PartitionKey { get; set; }

    /// <summary>
    /// Gets or sets the per-transport delivery rows associated with this outbox message.
    /// </summary>
    [SuppressMessage("Usage", "CA2227:Collection properties should be read only", Justification = "EF Core navigation property per tech-design-p4-p5 §3.2.")]
    public ICollection<OutboxDelivery> Deliveries { get; set; } = new List<OutboxDelivery>();
}

/// <summary>
/// Persisted per-transport delivery state for an <see cref="OutboxMessage"/>.
/// </summary>
public sealed class OutboxDelivery
{
    /// <summary>
    /// Gets or sets the unique identifier of this delivery row.
    /// </summary>
    public Guid Id { get; set; }

    /// <summary>
    /// Gets or sets the foreign key referencing the parent <see cref="OutboxMessage.Id"/>.
    /// </summary>
    public Guid OutboxMessageId { get; set; }

    /// <summary>
    /// Gets or sets the canonical registered transport name targeted by this delivery.
    /// </summary>
    public string TransportName { get; set; } = string.Empty;

    /// <summary>
    /// Gets or sets the encoded destination (<c>"publish:&lt;type&gt;/v&lt;n&gt;"</c> or <c>"send:&lt;endpoint&gt;"</c>).
    /// </summary>
    public string Destination { get; set; } = string.Empty;

    /// <summary>
    /// Gets or sets the optional routing key for this delivery.
    /// </summary>
    public string? RoutingKey { get; set; }

    /// <summary>
    /// Gets or sets the current delivery status.
    /// </summary>
    public OutboxDeliveryStatus Status { get; set; }

    /// <summary>
    /// Gets or sets the number of delivery attempts made so far.
    /// </summary>
    public int AttemptCount { get; set; }

    /// <summary>
    /// Gets or sets the UTC timestamp when this delivery becomes eligible for claiming.
    /// Defaults to <c>SYSUTCDATETIME()</c> in SQL Server when left at <see langword="default"/>.
    /// </summary>
    public DateTime NextAttemptAtUtc { get; set; }

    /// <summary>
    /// Gets or sets the active lease token when <see cref="Status"/> is <see cref="OutboxDeliveryStatus.Leased"/>.
    /// </summary>
    public Guid? LeaseToken { get; set; }

    /// <summary>
    /// Gets or sets the UTC lease expiration timestamp when <see cref="Status"/> is <see cref="OutboxDeliveryStatus.Leased"/>.
    /// </summary>
    public DateTime? LeaseUntilUtc { get; set; }

    /// <summary>
    /// Gets or sets the UTC creation timestamp of this delivery row.
    /// Defaults to <c>SYSUTCDATETIME()</c> in SQL Server when left at <see langword="default"/>.
    /// </summary>
    public DateTime CreatedAtUtc { get; set; }

    /// <summary>
    /// Gets or sets the UTC timestamp when this delivery was confirmed published.
    /// </summary>
    public DateTime? PublishedAtUtc { get; set; }

    /// <summary>
    /// Gets or sets the UTC timestamp when this delivery was dead-lettered.
    /// </summary>
    public DateTime? DeadLetteredAtUtc { get; set; }

    /// <summary>
    /// Gets or sets the non-sensitive last error summary (up to 4000 characters, never containing payload or secrets).
    /// </summary>
    public string? LastError { get; set; }

    /// <summary>
    /// Gets or sets the database-generated monotonic identity sequence used as a deterministic FIFO tie-breaker
    /// when multiple deliveries share <see cref="NextAttemptAtUtc"/> and <see cref="CreatedAtUtc"/>.
    /// </summary>
    public long Sequence { get; set; }
}

/// <summary>
/// Persisted idempotency record preventing duplicate business side effects for a consumer endpoint and transport.
/// </summary>
public sealed class InboxMessage
{
    /// <summary>
    /// Gets or sets the logical consumer endpoint name (up to 200 characters).
    /// </summary>
    public string ConsumerName { get; set; } = string.Empty;

    /// <summary>
    /// Gets or sets the registered transport name that delivered the message.
    /// </summary>
    public string TransportName { get; set; } = string.Empty;

    /// <summary>
    /// Gets or sets the unique message identifier from the incoming <see cref="MessageEnvelope"/>.
    /// </summary>
    public string MessageId { get; set; } = string.Empty;

    /// <summary>
    /// Gets or sets the logical message contract name.
    /// </summary>
    public string MessageType { get; set; } = string.Empty;

    /// <summary>
    /// Gets or sets the UTC timestamp when the message was processed, recorded using the application clock (<see cref="TimeProvider"/>).
    /// </summary>
    public DateTime ProcessedAtUtc { get; set; }
}
