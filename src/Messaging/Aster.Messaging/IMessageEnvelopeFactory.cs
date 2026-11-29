namespace Aster.Messaging;

/// <summary>
/// Constructs <see cref="MessageEnvelope"/> instances using the exact same contract resolution, validation,
/// serialization, timestamping (<see cref="TimeProvider"/>), and W3C trace propagation as <see cref="IPublishEndpoint"/>
/// without dispatching the message to any transport.
/// </summary>
public interface IMessageEnvelopeFactory
{
    /// <summary>
    /// Creates a validated <see cref="MessageEnvelope"/> for the specified <paramref name="message"/> without sending it.
    /// </summary>
    /// <param name="message">The message instance decorated with <see cref="AsterMessageAttribute"/>.</param>
    /// <param name="options">Optional envelope metadata and custom headers.</param>
    /// <returns>The constructed and validated <see cref="MessageEnvelope"/>.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="message"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">
    /// The message type is missing <see cref="AsterMessageAttribute"/>, conflicts with a registered contract,
    /// exceeds configured body/metadata limits, or contains reserved headers or control characters.
    /// </exception>
    MessageEnvelope Create(object message, MessageOptions? options = null);
}
