namespace Aster.Messaging;

/// <summary>
/// Publishes event messages to all endpoints subscribed to the message's contract on a transport.
/// Delivery is at-least-once (not exactly-once). Publishing with zero subscribers completes normally.
/// </summary>
public interface IPublishEndpoint
{
    /// <summary>
    /// Publishes a message to the configured transport.
    /// </summary>
    /// <typeparam name="TMessage">The message type decorated with <see cref="AsterMessageAttribute"/>.</typeparam>
    /// <param name="message">The message instance to publish.</param>
    /// <param name="options">Optional envelope metadata and custom headers.</param>
    /// <param name="cancellationToken">A token to observe while waiting for the publish operation to complete.</param>
    /// <returns>A task representing the asynchronous publish operation.</returns>
    Task Publish<TMessage>(
        TMessage message,
        PublishOptions? options = null,
        CancellationToken cancellationToken = default)
        where TMessage : notnull;
}

/// <summary>
/// Sends command or point-to-point messages to a single addressed endpoint.
/// Delivery is at-least-once (not exactly-once).
/// </summary>
public interface ISendEndpoint
{
    /// <summary>
    /// Sends a message directly to the target endpoint.
    /// </summary>
    /// <typeparam name="TMessage">The message type decorated with <see cref="AsterMessageAttribute"/>.</typeparam>
    /// <param name="message">The message instance to send.</param>
    /// <param name="options">Optional envelope metadata and custom headers.</param>
    /// <param name="cancellationToken">A token to observe while waiting for the send operation to complete.</param>
    /// <returns>A task representing the asynchronous send operation.</returns>
    Task Send<TMessage>(
        TMessage message,
        SendOptions? options = null,
        CancellationToken cancellationToken = default)
        where TMessage : notnull;
}

/// <summary>
/// Resolves <see cref="ISendEndpoint"/> instances for addressed destinations on a transport.
/// </summary>
public interface ISendEndpointProvider
{
    /// <summary>
    /// Obtains an <see cref="ISendEndpoint"/> targeting the specified <paramref name="address"/>.
    /// </summary>
    /// <param name="address">The destination endpoint address.</param>
    /// <param name="cancellationToken">A token to observe while resolving the send endpoint.</param>
    /// <returns>A value task resolving to the send endpoint.</returns>
    ValueTask<ISendEndpoint> GetSendEndpoint(EndpointAddress address, CancellationToken cancellationToken = default);
}

/// <summary>
/// Resolves publish and send endpoints for named transports in a multi-transport configuration.
/// </summary>
public interface IMessageBusProvider
{
    /// <summary>
    /// Gets the <see cref="IPublishEndpoint"/> bound to the specified named transport.
    /// </summary>
    /// <param name="transportName">The registered transport name.</param>
    /// <returns>The publish endpoint for the specified transport.</returns>
    /// <exception cref="ArgumentException"><paramref name="transportName"/> is not a registered transport.</exception>
    IPublishEndpoint GetPublishEndpoint(string transportName);

    /// <summary>
    /// Gets the <see cref="ISendEndpointProvider"/> bound to the specified named transport.
    /// </summary>
    /// <param name="transportName">The registered transport name.</param>
    /// <returns>The send endpoint provider for the specified transport.</returns>
    /// <exception cref="ArgumentException"><paramref name="transportName"/> is not a registered transport.</exception>
    ISendEndpointProvider GetSendEndpointProvider(string transportName);
}

/// <summary>
/// Represents a validated destination endpoint name on a transport.
/// </summary>
public sealed record EndpointAddress
{
    /// <summary>
    /// Initializes a new instance of the <see cref="EndpointAddress"/> record.
    /// </summary>
    /// <param name="name">
    /// The endpoint name. Must be 1 to 256 characters matching <c>^[a-z0-9]+([._-][a-z0-9]+)*$</c>.
    /// </param>
    /// <exception cref="ArgumentNullException"><paramref name="name"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="name"/> does not satisfy endpoint naming rules.</exception>
    public EndpointAddress(string name)
    {
        ArgumentNullException.ThrowIfNull(name);
        if (!NameValidation.IsValidContractOrEndpointName(name, allowUnderscore: true))
        {
            throw new ArgumentException(
                "Endpoint name must be 1 to 256 characters matching '^[a-z0-9]+([._-][a-z0-9]+)*$'.",
                nameof(name));
        }

        Name = name;
    }

    /// <summary>
    /// Gets the validated endpoint name.
    /// </summary>
    public string Name { get; }

    /// <inheritdoc />
    public override string ToString() => Name;
}
