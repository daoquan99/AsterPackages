namespace Aster.Messaging;

/// <summary>
/// Provides metadata, cancellation, and contextual publish/send capabilities while consuming a message.
/// </summary>
public abstract class ConsumeContext
{
    /// <summary>
    /// Initializes a new instance of the <see cref="ConsumeContext"/> class.
    /// </summary>
    protected ConsumeContext()
    {
    }

    /// <summary>
    /// Gets the transport envelope associated with the message being consumed.
    /// </summary>
    public abstract MessageEnvelope Envelope { get; }

    /// <summary>
    /// Gets the cancellation token signalled when message consumption is being aborted during shutdown.
    /// </summary>
    public abstract CancellationToken CancellationToken { get; }

    /// <summary>
    /// Gets a contextual <see cref="IPublishEndpoint"/> that inherits correlation metadata and sets causation to the current message ID.
    /// </summary>
    public abstract IPublishEndpoint PublishEndpoint { get; }

    /// <summary>
    /// Gets a contextual <see cref="ISendEndpointProvider"/> that inherits correlation metadata and sets causation to the current message ID.
    /// </summary>
    public abstract ISendEndpointProvider SendEndpointProvider { get; }

    /// <summary>
    /// Gets delivery attempt and delayed-redelivery metadata for the current consume invocation.
    /// </summary>
    public virtual DeliveryInfo Delivery => new(1, 0, 1);

    /// <summary>
    /// Buffers a request/reply response to be sent after the consume pipeline completes successfully.
    /// </summary>
    /// <typeparam name="TResponse">The response message contract CLR type.</typeparam>
    /// <param name="response">The response payload to send.</param>
    /// <param name="cancellationToken">A token to observe while preparing the response.</param>
    /// <returns>A task representing the asynchronous response preparation operation.</returns>
    /// <exception cref="NotSupportedException">The consume context implementation does not support request/reply responses.</exception>
    public virtual Task Respond<TResponse>(TResponse response, CancellationToken cancellationToken = default)
        where TResponse : notnull =>
        throw new NotSupportedException("This consume context does not support responses.");
}

/// <summary>
/// Provides strongly typed access to a consumed message alongside its <see cref="ConsumeContext"/> metadata.
/// </summary>
/// <typeparam name="TMessage">The deserialized message contract CLR type.</typeparam>
public abstract class ConsumeContext<TMessage> : ConsumeContext
{
    /// <summary>
    /// Initializes a new instance of the <see cref="ConsumeContext{TMessage}"/> class.
    /// </summary>
    protected ConsumeContext()
    {
    }

    /// <summary>
    /// Gets the deserialized message payload.
    /// </summary>
    public abstract TMessage Message { get; }
}
