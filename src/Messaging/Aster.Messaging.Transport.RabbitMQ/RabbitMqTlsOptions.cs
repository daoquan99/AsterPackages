using System.Security.Authentication;

namespace Aster.Messaging.Transport.RabbitMQ;

/// <summary>
/// TLS configuration options for <see cref="RabbitMqTransport"/> connections using <c>amqps://</c> or explicit TLS.
/// Certificate validation is always enforced and cannot be disabled.
/// </summary>
public sealed class RabbitMqTlsOptions
{
    /// <summary>
    /// Gets or sets the TLS server name (SNI) expected on the broker certificate.
    /// When <see langword="null"/>, the host name from the connection URI is used.
    /// </summary>
    public string? ServerName { get; set; }

    /// <summary>
    /// Gets or sets the allowed TLS protocol versions. Defaults to <see cref="SslProtocols.None"/> so the operating system selects the best available version.
    /// </summary>
    public SslProtocols SslProtocols { get; set; } = SslProtocols.None;

    /// <summary>
    /// Gets or sets an optional file path to a client certificate (PKCS#12 / PFX) for mutual TLS authentication.
    /// </summary>
    public string? ClientCertificatePath { get; set; }

    /// <summary>
    /// Gets or sets an optional callback that provides the passphrase for <see cref="ClientCertificatePath"/> when connecting.
    /// </summary>
    public Func<string?>? ClientCertificatePasswordProvider { get; set; }
}
