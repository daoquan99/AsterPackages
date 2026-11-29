namespace Aster.Messaging;

/// <summary>
/// Base exception type for ASTER Messaging runtime and transport errors.
/// </summary>
public class MessagingException : Exception
{
    /// <summary>
    /// Initializes a new instance of the <see cref="MessagingException"/> class.
    /// </summary>
    public MessagingException()
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="MessagingException"/> class with a specified error message.
    /// </summary>
    /// <param name="message">The message that describes the error.</param>
    public MessagingException(string? message)
        : base(message)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="MessagingException"/> class with a specified error message and inner exception.
    /// </summary>
    /// <param name="message">The message that describes the error.</param>
    /// <param name="innerException">The exception that is the cause of the current exception.</param>
    public MessagingException(string? message, Exception? innerException)
        : base(message, innerException)
    {
    }
}

/// <summary>
/// Exception thrown when static messaging configuration validation fails during registration.
/// </summary>
public sealed class MessagingConfigurationException : MessagingException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="MessagingConfigurationException"/> class with the collected validation errors.
    /// </summary>
    /// <param name="errors">The list of configuration validation errors.</param>
    /// <exception cref="ArgumentNullException"><paramref name="errors"/> is <see langword="null"/>.</exception>
    public MessagingConfigurationException(IReadOnlyList<string> errors)
        : base(FormatMessage(errors))
    {
        ArgumentNullException.ThrowIfNull(errors);
        Errors = errors.ToArray();
    }

    /// <summary>
    /// Gets the validation errors discovered during messaging configuration.
    /// </summary>
    public IReadOnlyList<string> Errors { get; }

    private static string FormatMessage(IReadOnlyList<string> errors)
    {
        ArgumentNullException.ThrowIfNull(errors);
        return errors.Count == 0
            ? "Invalid messaging configuration."
            : $"Invalid messaging configuration ({errors.Count} error(s)): {string.Join("; ", errors)}";
    }
}

/// <summary>
/// Exception thrown when a point-to-point send cannot be routed to the requested destination endpoint.
/// </summary>
public sealed class UnroutableMessageException : MessagingException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="UnroutableMessageException"/> class.
    /// </summary>
    public UnroutableMessageException()
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="UnroutableMessageException"/> class with a specified error message.
    /// </summary>
    /// <param name="message">The message that describes the error.</param>
    public UnroutableMessageException(string? message)
        : base(message)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="UnroutableMessageException"/> class with a specified error message and inner exception.
    /// </summary>
    /// <param name="message">The message that describes the error.</param>
    /// <param name="innerException">The exception that is the cause of the current exception.</param>
    public UnroutableMessageException(string? message, Exception? innerException)
        : base(message, innerException)
    {
    }
}

/// <summary>
/// Exception thrown at startup when an endpoint or runtime option requires a capability not supported by its transport.
/// </summary>
public sealed class UnsupportedTransportCapabilityException : MessagingException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="UnsupportedTransportCapabilityException"/> class.
    /// </summary>
    public UnsupportedTransportCapabilityException()
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="UnsupportedTransportCapabilityException"/> class with a specified error message.
    /// </summary>
    /// <param name="message">The message that describes the error.</param>
    public UnsupportedTransportCapabilityException(string? message)
        : base(message)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="UnsupportedTransportCapabilityException"/> class with a specified error message and inner exception.
    /// </summary>
    /// <param name="message">The message that describes the error.</param>
    /// <param name="innerException">The exception that is the cause of the current exception.</param>
    public UnsupportedTransportCapabilityException(string? message, Exception? innerException)
        : base(message, innerException)
    {
    }
}

/// <summary>
/// Exception indicating that an incoming message envelope or payload is permanently invalid and must be dead-lettered without retry.
/// </summary>
public sealed class MessageRejectedException : MessagingException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="MessageRejectedException"/> class.
    /// </summary>
    public MessageRejectedException()
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="MessageRejectedException"/> class with a specified error message.
    /// </summary>
    /// <param name="message">A fixed, non-sensitive message describing why the message was rejected.</param>
    public MessageRejectedException(string? message)
        : base(message)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="MessageRejectedException"/> class with a specified error message and inner exception.
    /// </summary>
    /// <param name="message">A fixed, non-sensitive message describing why the message was rejected.</param>
    /// <param name="innerException">The exception that is the cause of the current exception.</param>
    public MessageRejectedException(string? message, Exception? innerException)
        : base(message, innerException)
    {
    }
}
