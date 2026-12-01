namespace Aster.Messaging.Transport.Kafka;

/// <summary>
/// Controls how <see cref="KafkaTransport"/> handles initial broker connectivity during startup.
/// </summary>
public enum KafkaStartupConnectMode
{
    /// <summary>
    /// Block <see cref="KafkaTransport.Start"/> with exponential backoff until initial broker metadata is retrieved or cancelled.
    /// </summary>
    Block = 0,

    /// <summary>
    /// Complete <see cref="KafkaTransport.Start"/> immediately and establish broker connectivity in the background.
    /// </summary>
    Background = 1,
}

/// <summary>
/// Transport-layer security and authentication protocol used when connecting to Apache Kafka brokers.
/// </summary>
public enum KafkaSecurityProtocol
{
    /// <summary>
    /// Unencrypted plaintext connection without SASL authentication.
    /// </summary>
    Plaintext = 0,

    /// <summary>
    /// TLS-encrypted connection without SASL authentication.
    /// </summary>
    Ssl = 1,

    /// <summary>
    /// SASL authentication over an unencrypted connection (requires explicit opt-in when combined with <see cref="KafkaSaslMechanism.Plain"/>).
    /// </summary>
    SaslPlaintext = 2,

    /// <summary>
    /// SASL authentication over a TLS-encrypted connection.
    /// </summary>
    SaslSsl = 3,
}

/// <summary>
/// SASL authentication mechanism used by <see cref="KafkaTransport"/>.
/// </summary>
public enum KafkaSaslMechanism
{
    /// <summary>
    /// SASL PLAIN mechanism.
    /// </summary>
    Plain = 0,

    /// <summary>
    /// SASL SCRAM-SHA-256 mechanism.
    /// </summary>
    ScramSha256 = 1,

    /// <summary>
    /// SASL SCRAM-SHA-512 mechanism.
    /// </summary>
    ScramSha512 = 2,
}

/// <summary>
/// Producer compression codec used by <see cref="KafkaTransport"/>.
/// </summary>
public enum KafkaCompression
{
    /// <summary>
    /// No compression.
    /// </summary>
    None = 0,

    /// <summary>
    /// Gzip compression.
    /// </summary>
    Gzip = 1,

    /// <summary>
    /// Snappy compression.
    /// </summary>
    Snappy = 2,

    /// <summary>
    /// LZ4 compression.
    /// </summary>
    Lz4 = 3,

    /// <summary>
    /// Zstandard compression.
    /// </summary>
    Zstd = 4,
}

/// <summary>
/// Security and TLS/SASL authentication options for <see cref="KafkaTransport"/>.
/// Credentials are retrieved from provider delegates once during startup and are never logged or serialized.
/// </summary>
public sealed class KafkaSecurityOptions
{
    /// <summary>
    /// Gets or sets the Kafka security protocol. Defaults to <see cref="KafkaSecurityProtocol.Plaintext"/>.
    /// </summary>
    public KafkaSecurityProtocol Protocol { get; set; } = KafkaSecurityProtocol.Plaintext;

    /// <summary>
    /// Gets or sets the SASL mechanism when <see cref="Protocol"/> uses SASL.
    /// </summary>
    public KafkaSaslMechanism? SaslMechanism { get; set; }

    /// <summary>
    /// Gets or sets the SASL username.
    /// </summary>
    public string? SaslUsername { get; set; }

    /// <summary>
    /// Gets or sets a delegate invoked once during startup to supply the SASL password without storing it in plain configuration properties.
    /// </summary>
    public Func<string?>? SaslPasswordProvider { get; set; }

    /// <summary>
    /// Gets or sets the file path to the CA certificate bundle used to verify broker TLS certificates.
    /// </summary>
    public string? SslCaLocation { get; set; }

    /// <summary>
    /// Gets or sets the file path to the client TLS certificate for mTLS authentication.
    /// </summary>
    public string? SslCertificateLocation { get; set; }

    /// <summary>
    /// Gets or sets the file path to the client TLS private key for mTLS authentication.
    /// </summary>
    public string? SslKeyLocation { get; set; }

    /// <summary>
    /// Gets or sets a delegate invoked once during startup to supply the TLS private key passphrase.
    /// </summary>
    public Func<string?>? SslKeyPasswordProvider { get; set; }

    /// <summary>
    /// Gets or sets a value indicating whether <see cref="KafkaSecurityProtocol.SaslPlaintext"/> combined with <see cref="KafkaSaslMechanism.Plain"/> is explicitly permitted.
    /// Defaults to <see langword="false"/>.
    /// </summary>
    public bool AllowPlaintextCredentials { get; set; }
}
