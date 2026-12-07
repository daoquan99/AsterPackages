namespace Aster.Messaging.Transport;

/// <summary>
/// Schedules delayed redelivery of a message copy on a transport advertising <see cref="ITransportCapabilities.DelayedRedelivery"/>.
/// </summary>
public interface ITransportRedeliveryScheduler
{
    /// <summary>
    /// Enqueues a copy of <paramref name="message"/> for redelivery to its endpoint after <paramref name="delay"/> with <paramref name="redeliveryCount"/>.
    /// Normal completion indicates the copy has been accepted by the transport so the runtime can acknowledge the original delivery.
    /// </summary>
    /// <param name="message">The original delivered transport message.</param>
    /// <param name="delay">One of the endpoint's provisioned redelivery intervals.</param>
    /// <param name="redeliveryCount">The incremented delayed redelivery count to record on the copy.</param>
    /// <param name="cancellationToken">A token to observe while scheduling redelivery.</param>
    /// <returns>A task completing once the delayed copy is durably confirmed (per transport capabilities).</returns>
    Task ScheduleRedelivery(TransportMessage message, TimeSpan delay, int redeliveryCount, CancellationToken cancellationToken = default);
}

/// <summary>
/// Represents the readiness health state of a messaging transport.
/// </summary>
public enum TransportHealthStatus
{
    /// <summary>
    /// The transport is connected and operating normally.
    /// </summary>
    Healthy = 0,

    /// <summary>
    /// The transport is recovering or operating in a degraded state.
    /// </summary>
    Degraded = 1,

    /// <summary>
    /// The transport is stopped, faulted, or blocked and cannot process traffic normally.
    /// </summary>
    Unhealthy = 2,
}

/// <summary>
/// Non-blocking snapshot of a transport's health status and fixed machine-readable description code.
/// </summary>
/// <param name="Status">The health status of the transport.</param>
/// <param name="Description">A fixed status code without hostnames, URIs, or credentials.</param>
public readonly record struct TransportHealth(TransportHealthStatus Status, string Description);

/// <summary>
/// Provides an O(1), non-I/O health snapshot for an <see cref="IMessageTransport"/>.
/// </summary>
public interface ITransportHealthProbe
{
    /// <summary>
    /// Returns the current transport health snapshot without performing network I/O.
    /// </summary>
    /// <returns>The current <see cref="TransportHealth"/> snapshot.</returns>
    TransportHealth GetHealth();
}

/// <summary>
/// Safe metadata describing a message residing in a dead-letter queue or topic.
/// Never includes message payload bytes or user headers.
/// </summary>
/// <param name="MessageId">The message identifier.</param>
/// <param name="MessageType">The message contract type name.</param>
/// <param name="SchemaVersion">The message contract schema version.</param>
/// <param name="Reason">Optional dead-letter reason code.</param>
/// <param name="ExceptionType">Optional failure exception CLR type name.</param>
/// <param name="CreatedAtUtc">The UTC timestamp when the message was originally created.</param>
/// <param name="CorrelationId">Optional correlation identifier.</param>
public sealed record DeadLetterMessageInfo(
    string MessageId,
    string MessageType,
    int SchemaVersion,
    string? Reason,
    string? ExceptionType,
    DateTimeOffset CreatedAtUtc,
    string? CorrelationId);

/// <summary>
/// Transport-level administrative operations for inspecting and requeuing dead-lettered messages.
/// </summary>
public interface IDeadLetterQueueAdmin
{
    /// <summary>
    /// Returns metadata for up to <paramref name="maxMessages"/> dead-lettered messages for <paramref name="endpointName"/> without exposing payloads.
    /// </summary>
    /// <param name="endpointName">The provisioned endpoint name.</param>
    /// <param name="maxMessages">Maximum number of entries to inspect (1 to 10,000).</param>
    /// <param name="cancellationToken">A token to observe while inspecting.</param>
    /// <returns>A read-only list of safe dead-letter metadata entries.</returns>
    Task<IReadOnlyList<DeadLetterMessageInfo>> Inspect(string endpointName, int maxMessages, CancellationToken cancellationToken = default);

    /// <summary>
    /// Requeues up to <paramref name="maxMessages"/> dead-lettered messages back to <paramref name="endpointName"/>.
    /// </summary>
    /// <param name="endpointName">The provisioned endpoint name.</param>
    /// <param name="maxMessages">Maximum number of messages to requeue (1 to 10,000).</param>
    /// <param name="cancellationToken">A token to observe while requeuing.</param>
    /// <returns>The number of messages successfully requeued.</returns>
    Task<int> Requeue(string endpointName, int maxMessages, CancellationToken cancellationToken = default);
}
