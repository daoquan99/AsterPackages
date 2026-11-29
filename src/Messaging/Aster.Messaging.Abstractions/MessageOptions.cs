namespace Aster.Messaging;

/// <summary>
/// Base options shared by publish and send operations for configuring envelope metadata and custom headers.
/// </summary>
public abstract class MessageOptions
{
    /// <summary>
    /// Initializes a new instance of the <see cref="MessageOptions"/> class.
    /// </summary>
    protected MessageOptions()
    {
    }

    /// <summary>
    /// Gets or sets an optional caller-supplied message identifier (1 to 128 characters, no control characters).
    /// When <see langword="null"/>, the runtime generates a 32-character hexadecimal GUID ("N").
    /// </summary>
    public string? MessageId { get; set; }

    /// <summary>
    /// Gets or sets an optional correlation identifier linking related messages (up to 128 characters, no control characters).
    /// </summary>
    public string? CorrelationId { get; set; }

    /// <summary>
    /// Gets or sets an optional causation identifier pointing to the triggering message (up to 128 characters, no control characters).
    /// </summary>
    public string? CausationId { get; set; }

    /// <summary>
    /// Gets or sets optional tenant metadata carried on the envelope (up to 128 characters, no control characters).
    /// This value is informational metadata only and is NOT an authorization boundary.
    /// </summary>
    public string? TenantId { get; set; }

    /// <summary>
    /// Gets or sets an optional partition key for transports supporting partitioned routing (up to 256 characters, no control characters).
    /// </summary>
    public string? PartitionKey { get; set; }

    /// <summary>
    /// Gets the mutable dictionary of custom headers copied onto the outgoing envelope.
    /// </summary>
    public IDictionary<string, string> Headers { get; } = new Dictionary<string, string>(StringComparer.Ordinal);
}

/// <summary>
/// Options for publishing a message through <see cref="IPublishEndpoint"/>.
/// </summary>
public sealed class PublishOptions : MessageOptions
{
}

/// <summary>
/// Options for sending a message through <see cref="ISendEndpoint"/>.
/// </summary>
public sealed class SendOptions : MessageOptions
{
}
