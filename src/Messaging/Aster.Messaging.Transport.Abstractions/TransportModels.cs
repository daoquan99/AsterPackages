namespace Aster.Messaging.Transport;

/// <summary>
/// Identifies a destination address on a specific named transport.
/// </summary>
/// <param name="TransportName">The logical name of the transport.</param>
/// <param name="Destination">The target queue, topic, or endpoint name.</param>
/// <param name="RoutingKey">Optional routing key used by broker transports.</param>
public sealed record TransportAddress(string TransportName, string Destination, string? RoutingKey = null);

/// <summary>
/// Describes a provisioned messaging endpoint, its bound message contracts, and its runtime execution options.
/// </summary>
/// <param name="Name">The validated endpoint name unique within <paramref name="TransportName"/>.</param>
/// <param name="TransportName">The registered name of the transport hosting this endpoint.</param>
/// <param name="MessageTypes">The versioned message contract identifiers bound to this endpoint.</param>
/// <param name="PrefetchCount">Optional transport prefetch count; requires <see cref="ITransportCapabilities.Prefetch"/> when set.</param>
/// <param name="ConcurrentMessageLimit">Optional maximum concurrent message executions; values greater than 1 require <see cref="ITransportCapabilities.ConcurrentConsumers"/>.</param>
/// <param name="Durable">Optional durability requirement; <see langword="true"/> requires <see cref="ITransportCapabilities.Durable"/>.</param>
public sealed record EndpointDefinition(
    string Name,
    string TransportName,
    IReadOnlyList<MessageContractId> MessageTypes,
    int? PrefetchCount,
    int? ConcurrentMessageLimit,
    bool? Durable);

/// <summary>
/// Represents the transport-level outcome of a publish or send operation.
/// </summary>
/// <param name="Confirmed">Indicates whether the transport confirmed acceptance of the message.</param>
/// <param name="Routed">Indicates whether the message was routed to at least one destination endpoint.</param>
/// <param name="Reason">Optional diagnostic reason when unconfirmed or unrouted.</param>
public sealed record TransportPublishResult(bool Confirmed, bool Routed, string? Reason = null);

/// <summary>
/// Wraps a delivered <see cref="MessageEnvelope"/> with transport delivery metadata.
/// </summary>
public sealed class TransportMessage
{
    /// <summary>
    /// Initializes a new instance of the <see cref="TransportMessage"/> class.
    /// </summary>
    /// <param name="envelope">The delivered message envelope.</param>
    /// <param name="transportName">The name of the transport that delivered the message.</param>
    /// <param name="endpointName">The name of the endpoint receiving the message.</param>
    /// <param name="deliveryCount">The 1-based delivery attempt count.</param>
    /// <exception cref="ArgumentNullException"><paramref name="envelope"/>, <paramref name="transportName"/>, or <paramref name="endpointName"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="transportName"/> or <paramref name="endpointName"/> is empty.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="deliveryCount"/> is less than 1.</exception>
    public TransportMessage(MessageEnvelope envelope, string transportName, string endpointName, int deliveryCount)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        ArgumentException.ThrowIfNullOrEmpty(transportName);
        ArgumentException.ThrowIfNullOrEmpty(endpointName);
        if (deliveryCount < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(deliveryCount), "Delivery count must be at least 1.");
        }

        Envelope = envelope;
        TransportName = transportName;
        EndpointName = endpointName;
        DeliveryCount = deliveryCount;
    }

    /// <summary>
    /// Gets the delivered message envelope.
    /// </summary>
    public MessageEnvelope Envelope { get; }

    /// <summary>
    /// Gets the name of the transport that delivered the message.
    /// </summary>
    public string TransportName { get; }

    /// <summary>
    /// Gets the name of the endpoint receiving the message.
    /// </summary>
    public string EndpointName { get; }

    /// <summary>
    /// Gets the 1-based delivery count for this message.
    /// </summary>
    public int DeliveryCount { get; }
}

/// <summary>
/// Callback invoked by an <see cref="ITransportConsumer"/> for each delivered <see cref="TransportMessage"/>.
/// Completing normally acknowledges the message. Throwing <see cref="OperationCanceledException"/> when the transport stop
/// token is cancelled abandons the message (requeue on durable transports; discarded on non-durable transports).
/// Throwing any other exception dead-letters the message without immediate requeue.
/// </summary>
/// <param name="message">The delivered transport message.</param>
/// <param name="cancellationToken">Token cancelled when the transport aborts in-flight work during shutdown.</param>
/// <returns>A task representing the asynchronous handling of the message.</returns>
public delegate Task TransportMessageHandler(TransportMessage message, CancellationToken cancellationToken);
