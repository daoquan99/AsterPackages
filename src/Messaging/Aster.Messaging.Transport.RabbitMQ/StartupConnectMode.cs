using System.ComponentModel;

namespace Aster.Messaging.Transport.RabbitMQ;

/// <summary>
/// Obsolete alias for <see cref="RabbitMqStartupConnectMode"/>. This alias will be removed in 2.0.
/// </summary>
[Obsolete("Use RabbitMqStartupConnectMode. This alias will be removed in 2.0.")]
[EditorBrowsable(EditorBrowsableState.Never)]
public enum StartupConnectMode
{
    /// <summary>
    /// Blocks <see cref="RabbitMqTransport.Start"/> until the initial connection succeeds or the startup cancellation token is cancelled.
    /// This is the default mode so configuration or connectivity failures fail visibly at startup.
    /// </summary>
    Block = 0,

    /// <summary>
    /// Returns from <see cref="RabbitMqTransport.Start"/> immediately and establishes the broker connection in the background.
    /// Publish and send calls fail with <see cref="TransportUnavailableException"/> while disconnected, and consumers attach once connected.
    /// </summary>
    Background = 1,
}
