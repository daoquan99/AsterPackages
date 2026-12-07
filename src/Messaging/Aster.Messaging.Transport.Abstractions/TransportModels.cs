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
/// <param name="PrefetchCount">Optional transport prefetch count; requires <see cref="ITransportCapabilities.Prefetch"/> when set. When <see langword="null"/>, the transport applies its default (RabbitMQ: <c>Math.Clamp(Math.Max(256, concurrency * 64), 1, 1024)</c> for durable queues or <c>Math.Clamp(Math.Max(16, concurrency * 4), 1, 64)</c> for temporary endpoints, optionally capped by <c>ConsumerPrefetchMemoryBudgetBytes</c>; Redis: 16; Kafka: not applicable).</param>
/// <param name="ConcurrentMessageLimit">Optional maximum concurrent message executions; values greater than 1 require <see cref="ITransportCapabilities.ConcurrentConsumers"/>.</param>
/// <param name="Durable">Optional durability requirement; <see langword="true"/> requires <see cref="ITransportCapabilities.Durable"/>.</param>
public sealed record EndpointDefinition(
    string Name,
    string TransportName,
    IReadOnlyList<MessageContractId> MessageTypes,
    int? PrefetchCount,
    int? ConcurrentMessageLimit,
    bool? Durable)
{
    /// <summary>
    /// Gets the ordered list of delayed redelivery intervals declared in transport topology during provisioning.
    /// </summary>
    public IReadOnlyList<TimeSpan> RedeliveryIntervals { get; init; } = [];

    /// <summary>
    /// Gets a value indicating whether the endpoint is a temporary, non-durable, exclusive reply endpoint without dead-lettering.
    /// </summary>
    public bool Temporary { get; init; }
}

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
    private const int MaxRedeliveryCount = 1_000;

    /// <summary>
    /// Initializes a new instance of the <see cref="TransportMessage"/> class with <see cref="RedeliveryCount"/> set to 0.
    /// </summary>
    /// <param name="envelope">The delivered message envelope.</param>
    /// <param name="transportName">The name of the transport that delivered the message.</param>
    /// <param name="endpointName">The name of the endpoint receiving the message.</param>
    /// <param name="deliveryCount">The 1-based delivery attempt count.</param>
    /// <exception cref="ArgumentNullException"><paramref name="envelope"/>, <paramref name="transportName"/>, or <paramref name="endpointName"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="transportName"/> or <paramref name="endpointName"/> is empty.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="deliveryCount"/> is less than 1.</exception>
    public TransportMessage(MessageEnvelope envelope, string transportName, string endpointName, int deliveryCount)
        : this(envelope, transportName, endpointName, deliveryCount, 0)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="TransportMessage"/> class with an explicit delayed redelivery count.
    /// </summary>
    /// <param name="envelope">The delivered message envelope.</param>
    /// <param name="transportName">The name of the transport that delivered the message.</param>
    /// <param name="endpointName">The name of the endpoint receiving the message.</param>
    /// <param name="deliveryCount">The 1-based delivery attempt count.</param>
    /// <param name="redeliveryCount">The 0-based count of delayed redeliveries already performed (0 to 1000).</param>
    /// <exception cref="ArgumentNullException"><paramref name="envelope"/>, <paramref name="transportName"/>, or <paramref name="endpointName"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="transportName"/> or <paramref name="endpointName"/> is empty.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="deliveryCount"/> is less than 1, or <paramref name="redeliveryCount"/> is outside 0 to 1000.</exception>
    public TransportMessage(MessageEnvelope envelope, string transportName, string endpointName, int deliveryCount, int redeliveryCount)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        ArgumentException.ThrowIfNullOrEmpty(transportName);
        ArgumentException.ThrowIfNullOrEmpty(endpointName);
        if (deliveryCount < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(deliveryCount), "Delivery count must be at least 1.");
        }

        if (redeliveryCount is < 0 or > MaxRedeliveryCount)
        {
            throw new ArgumentOutOfRangeException(nameof(redeliveryCount), redeliveryCount, $"Redelivery count must be between 0 and {MaxRedeliveryCount}.");
        }

        Envelope = envelope;
        TransportName = transportName;
        EndpointName = endpointName;
        DeliveryCount = deliveryCount;
        RedeliveryCount = redeliveryCount;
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

    /// <summary>
    /// Gets the 0-based delayed redelivery count for this message.
    /// </summary>
    public int RedeliveryCount { get; }

    /// <summary>
    /// Gets the validated wire reply-to endpoint address extracted by the transport, or <see langword="null"/> if absent.
    /// </summary>
    public string? ReplyTo { get; init; }

    /// <summary>
    /// Gets the wire in-reply-to message identifier extracted by the transport, or <see langword="null"/> if absent.
    /// </summary>
    public string? InReplyTo { get; init; }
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
