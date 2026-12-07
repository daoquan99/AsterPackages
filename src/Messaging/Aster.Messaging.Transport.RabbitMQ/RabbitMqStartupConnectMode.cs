namespace Aster.Messaging.Transport.RabbitMQ;

/// <summary>
/// Controls how <see cref="RabbitMqTransport.Start"/> behaves when establishing the initial broker connection.
/// </summary>
public enum RabbitMqStartupConnectMode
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
