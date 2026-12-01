namespace Aster.Messaging.Transport;

/// <summary>
/// Describes the capabilities supported by an <see cref="IMessageTransport"/> implementation.
/// </summary>
public interface ITransportCapabilities
{
    /// <summary>
    /// Gets a value indicating whether the transport confirms publish and send operations.
    /// </summary>
    bool PublisherConfirms { get; }

    /// <summary>
    /// Gets a value indicating whether the transport supports scheduled or delayed message delivery.
    /// </summary>
    bool DelayedDelivery { get; }

    /// <summary>
    /// Gets a value indicating whether the transport natively routes rejected or faulted messages to a dead-letter store or queue.
    /// </summary>
    bool NativeDeadLettering { get; }

    /// <summary>
    /// Gets a value indicating whether the transport guarantees message ordering across consumers.
    /// </summary>
    bool Ordering { get; }

    /// <summary>
    /// Gets a value indicating whether the transport supports partitioned routing by partition key.
    /// </summary>
    bool Partitioning { get; }

    /// <summary>
    /// Gets a value indicating whether the transport supports native broker transactions.
    /// </summary>
    bool Transactions { get; }

    /// <summary>
    /// Gets a value indicating whether messages and queues survive process restarts.
    /// </summary>
    bool Durable { get; }

    /// <summary>
    /// Gets a value indicating whether the transport supports configuring a consumer prefetch count.
    /// </summary>
    bool Prefetch { get; }

    /// <summary>
    /// Gets a value indicating whether an endpoint can process more than one message concurrently.
    /// </summary>
    bool ConcurrentConsumers { get; }

    /// <summary>
    /// Gets the maximum message payload size in bytes enforced by the transport, or <see langword="null"/> if unbounded by the transport itself.
    /// </summary>
    int? MaxPayloadBytes { get; }

    /// <summary>
    /// Gets the maximum number of custom headers allowed by the transport, or <see langword="null"/> if not additionally bounded by the transport.
    /// </summary>
    int? MaxHeaderCount { get; }

    /// <summary>
    /// Gets a value indicating whether the transport supports delayed redelivery via <see cref="ITransportRedeliveryScheduler"/>.
    /// </summary>
    bool DelayedRedelivery { get; }

    /// <summary>
    /// Gets a value indicating whether the transport supports temporary exclusive endpoints for request/reply.
    /// </summary>
    bool TemporaryEndpoints { get; }

    /// <summary>
    /// Gets the OpenTelemetry messaging semantic-convention system identifier (for example <c>"rabbitmq"</c>, <c>"kafka"</c>, or <c>"aster_inmemory"</c>).
    /// </summary>
    string? MessagingSystem { get; }
}

/// <summary>
/// Immutable default implementation of <see cref="ITransportCapabilities"/> with all flags defaulting to <see langword="false"/> and limits to <see langword="null"/>.
/// </summary>
public sealed record TransportCapabilities : ITransportCapabilities
{
    /// <inheritdoc />
    public bool PublisherConfirms { get; init; }

    /// <inheritdoc />
    public bool DelayedDelivery { get; init; }

    /// <inheritdoc />
    public bool NativeDeadLettering { get; init; }

    /// <inheritdoc />
    public bool Ordering { get; init; }

    /// <inheritdoc />
    public bool Partitioning { get; init; }

    /// <inheritdoc />
    public bool Transactions { get; init; }

    /// <inheritdoc />
    public bool Durable { get; init; }

    /// <inheritdoc />
    public bool Prefetch { get; init; }

    /// <inheritdoc />
    public bool ConcurrentConsumers { get; init; }

    /// <inheritdoc />
    public int? MaxPayloadBytes { get; init; }

    /// <inheritdoc />
    public int? MaxHeaderCount { get; init; }

    /// <inheritdoc />
    public bool DelayedRedelivery { get; init; }

    /// <inheritdoc />
    public bool TemporaryEndpoints { get; init; }

    /// <inheritdoc />
    public string? MessagingSystem { get; init; }
}
