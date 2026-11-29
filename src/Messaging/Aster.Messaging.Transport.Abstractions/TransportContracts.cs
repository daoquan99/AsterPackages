namespace Aster.Messaging.Transport;

/// <summary>
/// Publishes and sends <see cref="MessageEnvelope"/> instances over an <see cref="IMessageTransport"/>.
/// Delivery semantics are at-least-once (not exactly-once).
/// </summary>
/// <remarks>
/// Transport implementations must throw <see cref="TransportUnavailableException"/> when the transport is temporarily
/// not ready or disconnected from its broker (for example, not yet connected, faulted, closed connection/channel,
/// connection-level interruption, or unreachable broker) so infrastructure such as outbox dispatchers can apply
/// circuit backoff without penalizing per-message retry attempts. Reserve <see cref="InvalidOperationException"/>
/// strictly for transport lifecycle state errors (for example, before <see cref="IMessageTransport.Start"/> or
/// while stopping/stopped/disposed).
/// </remarks>
public interface ITransportPublisher
{
    /// <summary>
    /// Publishes an envelope, fanning out to all endpoints bound to its <c>(MessageType, SchemaVersion)</c>.
    /// </summary>
    /// <param name="envelope">The message envelope to publish.</param>
    /// <param name="cancellationToken">A token to observe while publishing.</param>
    /// <returns>A task producing the transport publish result.</returns>
    /// <exception cref="TransportUnavailableException">The transport is temporarily not ready or disconnected from its broker.</exception>
    /// <exception cref="InvalidOperationException">The transport is not in a lifecycle state that accepts publish operations.</exception>
    Task<TransportPublishResult> Publish(MessageEnvelope envelope, CancellationToken cancellationToken = default);

    /// <summary>
    /// Sends an envelope directly to a single named destination endpoint.
    /// </summary>
    /// <param name="envelope">The message envelope to send.</param>
    /// <param name="destination">The destination endpoint name.</param>
    /// <param name="cancellationToken">A token to observe while sending.</param>
    /// <returns>A task producing the transport send result.</returns>
    /// <exception cref="TransportUnavailableException">The transport is temporarily not ready or disconnected from its broker.</exception>
    /// <exception cref="InvalidOperationException">The transport is not in a lifecycle state that accepts send operations.</exception>
    Task<TransportPublishResult> Send(MessageEnvelope envelope, string destination, CancellationToken cancellationToken = default);
}

/// <summary>
/// Idempotently provisions endpoints and contract bindings on an <see cref="IMessageTransport"/>.
/// </summary>
public interface IEndpointProvisioner
{
    /// <summary>
    /// Provisions the specified endpoint definition and its contract bindings.
    /// Re-provisioning the same endpoint name with the same set of message contract IDs is a no-op;
    /// provisioning the same name with a different set of contract IDs throws <see cref="InvalidOperationException"/>.
    /// </summary>
    /// <param name="endpoint">The endpoint definition to provision.</param>
    /// <param name="cancellationToken">A token to observe while provisioning.</param>
    /// <returns>A task representing the asynchronous provisioning operation.</returns>
    Task Provision(EndpointDefinition endpoint, CancellationToken cancellationToken = default);
}

/// <summary>
/// Consumes messages from a provisioned endpoint on an <see cref="IMessageTransport"/>.
/// </summary>
public interface ITransportConsumer : IAsyncDisposable
{
    /// <summary>
    /// Gets the endpoint definition handled by this consumer.
    /// </summary>
    EndpointDefinition Endpoint { get; }

    /// <summary>
    /// Starts receiving and dispatching messages from <see cref="Endpoint"/>.
    /// </summary>
    /// <param name="cancellationToken">A token to observe while starting.</param>
    /// <returns>A task representing the asynchronous start operation.</returns>
    Task Start(CancellationToken cancellationToken = default);

    /// <summary>
    /// Stops receiving new messages and waits for in-flight handlers to finish unless <paramref name="cancellationToken"/> is cancelled.
    /// </summary>
    /// <param name="cancellationToken">A token that, when cancelled, signals in-flight handlers to cancel and stops waiting.</param>
    /// <returns>A task representing the asynchronous stop operation.</returns>
    Task Stop(CancellationToken cancellationToken = default);
}

/// <summary>
/// Abstraction for a messaging transport provider (for example, InMemory or RabbitMQ).
/// Lifecycle transitions strictly one-way: Created → Started → Stopping → Stopped → Disposed; transports cannot be restarted.
/// </summary>
public interface IMessageTransport : IAsyncDisposable
{
    /// <summary>
    /// Gets the capabilities advertised by this transport.
    /// </summary>
    ITransportCapabilities Capabilities { get; }

    /// <summary>
    /// Gets the publisher used to publish and send envelopes over this transport.
    /// </summary>
    ITransportPublisher Publisher { get; }

    /// <summary>
    /// Gets the provisioner used to declare endpoints and message bindings on this transport.
    /// </summary>
    IEndpointProvisioner Provisioner { get; }

    /// <summary>
    /// Starts the transport under the specified logical <paramref name="transportName"/>.
    /// </summary>
    /// <param name="transportName">The registered logical name of this transport.</param>
    /// <param name="cancellationToken">A token to observe while starting.</param>
    /// <returns>A task representing the asynchronous start operation.</returns>
    Task Start(string transportName, CancellationToken cancellationToken = default);

    /// <summary>
    /// Stops the transport idempotently, rejecting new publishes and draining or cancelling in-flight consumers.
    /// </summary>
    /// <param name="cancellationToken">A token that, when cancelled, aborts waiting for in-flight consumers.</param>
    /// <returns>A task representing the asynchronous stop operation.</returns>
    Task Stop(CancellationToken cancellationToken = default);

    /// <summary>
    /// Creates an <see cref="ITransportConsumer"/> bound to the provisioned <paramref name="endpoint"/>.
    /// </summary>
    /// <param name="endpoint">The provisioned endpoint definition.</param>
    /// <param name="handler">The callback invoked for each delivered message.</param>
    /// <returns>The created transport consumer.</returns>
    ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler);
}
