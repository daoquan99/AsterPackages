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
