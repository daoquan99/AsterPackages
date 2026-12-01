using Aster.Messaging.Persistence;

namespace Aster.Messaging.Persistence.ConformanceTests;

/// <summary>
/// Seed specification for populating outbox messages and deliveries in conformance tests.
/// </summary>
public sealed record OutboxSeed
{
    public Guid OutboxMessageId { get; init; } = Guid.NewGuid();
    public Guid DeliveryId { get; init; } = Guid.NewGuid();
    public string MessageId { get; init; } = Guid.NewGuid().ToString("N");
    public string MessageType { get; init; } = "conformance.event";
    public int SchemaVersion { get; init; } = 1;
    public string ContentType { get; init; } = "application/json";
    public string Payload { get; init; } = "{}";
    public string HeadersJson { get; init; } = "{}";
    public string TransportName { get; init; } = "mem";
    public string Destination { get; init; } = "publish:conformance.event/v1";
    public string? RoutingKey { get; init; }
    public string? CorrelationId { get; init; }
    public string? CausationId { get; init; }
    public string? TraceParent { get; init; }
    public string? TenantId { get; init; }
    public string? PartitionKey { get; init; }
    public OutboxDeliveryStatus Status { get; init; } = OutboxDeliveryStatus.Pending;
    public int AttemptCount { get; init; }
    public DateTime NextAttemptAtUtc { get; init; } = DateTime.UtcNow;
    public Guid? LeaseToken { get; init; }
    public DateTime? LeaseUntilUtc { get; init; }
    public DateTime CreatedAtUtc { get; init; } = DateTime.UtcNow;
    public DateTime? PublishedAtUtc { get; init; }
    public DateTime? DeadLetteredAtUtc { get; init; }
    public string? LastError { get; init; }
}

/// <summary>
/// Store-neutral snapshot of a persisted outbox delivery row/document for conformance assertions.
/// </summary>
public sealed record DeliverySnapshot(
    Guid Id,
    Guid OutboxMessageId,
    OutboxDeliveryStatus Status,
    int AttemptCount,
    DateTime NextAttemptAtUtc,
    Guid? LeaseToken,
    DateTime? LeaseUntilUtc,
    DateTime? PublishedAtUtc,
    DateTime? DeadLetteredAtUtc,
    string? LastError);
