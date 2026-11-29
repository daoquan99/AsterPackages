using Aster.Messaging.Transport;

namespace Aster.Messaging;

/// <summary>
/// Provides advanced, low-level publishing and sending of pre-constructed <see cref="MessageEnvelope"/> instances
/// directly against named transports. Intended for outbox dispatchers and messaging infrastructure rather than
/// application code; application code should use <see cref="IPublishEndpoint"/> and <see cref="ISendEndpointProvider"/>.
/// </summary>
public interface ITransportEnvelopePublisher
{
    /// <summary>
    /// Publishes a pre-constructed <see cref="MessageEnvelope"/> directly to the specified named transport.
    /// Validates envelope limits, control characters, reserved headers, content type, and body size before dispatch.
    /// </summary>
    /// <param name="transportName">The registered logical transport name (case-insensitive ordinal).</param>
    /// <param name="envelope">The pre-constructed message envelope to publish.</param>
    /// <param name="cancellationToken">A token to observe while waiting for the transport publish to complete.</param>
    /// <returns>The raw <see cref="TransportPublishResult"/> returned by the underlying transport.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="envelope"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="transportName"/> is not registered or <paramref name="envelope"/> fails validation.</exception>
    /// <exception cref="InvalidOperationException">The messaging bus is not currently in the started state.</exception>
    /// <exception cref="TransportUnavailableException">The target transport is not currently ready to accept publish operations.</exception>
    Task<TransportPublishResult> Publish(
        string transportName,
        MessageEnvelope envelope,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Sends a pre-constructed <see cref="MessageEnvelope"/> directly to a destination endpoint on the specified named transport.
    /// Validates <paramref name="destination"/> against <see cref="EndpointAddress"/> rules and validates envelope limits,
    /// control characters, reserved headers, content type, and body size before dispatch.
    /// </summary>
    /// <param name="transportName">The registered logical transport name (case-insensitive ordinal).</param>
    /// <param name="destination">The destination endpoint name matching <see cref="EndpointAddress"/> naming rules.</param>
    /// <param name="envelope">The pre-constructed message envelope to send.</param>
    /// <param name="cancellationToken">A token to observe while waiting for the transport send to complete.</param>
    /// <returns>The raw <see cref="TransportPublishResult"/> returned by the underlying transport.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="destination"/> or <paramref name="envelope"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="transportName"/> is not registered, <paramref name="destination"/> is invalid, or <paramref name="envelope"/> fails validation.</exception>
    /// <exception cref="InvalidOperationException">The messaging bus is not currently in the started state.</exception>
    /// <exception cref="TransportUnavailableException">The target transport is not currently ready to accept send operations.</exception>
    Task<TransportPublishResult> Send(
        string transportName,
        string destination,
        MessageEnvelope envelope,
        CancellationToken cancellationToken = default);
}
