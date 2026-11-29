namespace Aster.Messaging;

/// <summary>
/// Transport-neutral envelope carrying message metadata, headers, and serialized payload bytes.
/// Delivery semantics across transports are at-least-once (not exactly-once); consumers must be idempotent.
/// </summary>
/// <param name="MessageId">Unique identifier for this message.</param>
/// <param name="MessageType">Logical contract name identifying the message payload.</param>
/// <param name="SchemaVersion">Schema version of the message contract.</param>
/// <param name="ContentType">MIME media type describing the encoding of <paramref name="Body"/>.</param>
/// <param name="CreatedAtUtc">UTC timestamp when the message envelope was created.</param>
/// <param name="CorrelationId">Optional correlation identifier linking related messages across a workflow.</param>
/// <param name="CausationId">Optional identifier of the message that directly caused this message.</param>
/// <param name="TraceParent">Optional W3C traceparent header for distributed tracing.</param>
/// <param name="TenantId">
/// Optional tenant metadata carried with the message.
/// This value is informational metadata only and is NOT an authorization boundary; consumers must authorize explicitly.
/// </param>
/// <param name="PartitionKey">Optional key used by transports that support partitioned routing.</param>
/// <param name="Headers">Additional custom string headers attached to the message.</param>
/// <param name="Body">Serialized message payload bytes.</param>
public sealed record MessageEnvelope(
    string MessageId,
    string MessageType,
    int SchemaVersion,
    string ContentType,
    DateTimeOffset CreatedAtUtc,
    string? CorrelationId,
    string? CausationId,
    string? TraceParent,
    string? TenantId,
    string? PartitionKey,
    IReadOnlyDictionary<string, string> Headers,
    ReadOnlyMemory<byte> Body);
