namespace Aster.Messaging.Transport.Redis;

/// <summary>
/// Controls how <see cref="RedisTransport"/> establishes initial Redis connectivity during startup.
/// </summary>
public enum RedisStartupConnectMode
{
    /// <summary>
    /// Wait for the initial Redis connection during <see cref="RedisTransport.Start"/>.
    /// </summary>
    Block = 0,

    /// <summary>
    /// Complete <see cref="RedisTransport.Start"/> and establish connectivity in the background.
    /// </summary>
    Background = 1,
}

/// <summary>
/// Authentication and TLS security options for <see cref="RedisTransport"/>.
/// Passwords and passphrases are retrieved via provider delegates once at startup and never logged or serialized.
/// </summary>
public sealed class RedisSecurityOptions
{
    /// <summary>
    /// Gets or sets the optional Redis ACL username.
    /// </summary>
    public string? User { get; set; }

    /// <summary>
    /// Gets or sets a delegate invoked once during startup to supply the Redis password without storing it in static strings.
    /// </summary>
    public Func<string?>? PasswordProvider { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether TLS encryption is enabled.
    /// </summary>
    public bool UseTls { get; set; }

    /// <summary>
    /// Gets or sets the expected TLS server host name for certificate validation.
    /// </summary>
    public string? TlsHost { get; set; }

    /// <summary>
    /// Gets or sets the optional file path to the trusted CA certificate for TLS verification.
    /// </summary>
    public string? CaCertificatePath { get; set; }

    /// <summary>
    /// Gets or sets the optional file path to the client certificate for mTLS authentication.
    /// </summary>
    public string? ClientCertificatePath { get; set; }

    /// <summary>
    /// Gets or sets a delegate invoked once during startup to supply the client certificate password.
    /// </summary>
    public Func<string?>? ClientCertificatePasswordProvider { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether credentials without TLS are explicitly permitted.
    /// Defaults to <see langword="false"/>.
    /// </summary>
    public bool AllowPlaintextCredentials { get; set; }
}
