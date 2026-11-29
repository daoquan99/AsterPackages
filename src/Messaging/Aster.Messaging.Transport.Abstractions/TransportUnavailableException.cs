namespace Aster.Messaging.Transport;

/// <summary>
/// Exception thrown when a messaging transport is temporarily unavailable, not ready, or cannot currently communicate with its broker.
/// </summary>
public sealed class TransportUnavailableException : MessagingException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="TransportUnavailableException"/> class.
    /// </summary>
    public TransportUnavailableException()
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="TransportUnavailableException"/> class with a specified error message.
    /// </summary>
    /// <param name="message">The message that describes the error.</param>
    public TransportUnavailableException(string? message)
        : base(message)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="TransportUnavailableException"/> class with a specified error message and inner exception.
    /// </summary>
    /// <param name="message">The message that describes the error.</param>
    /// <param name="innerException">The exception that is the cause of the current exception.</param>
    public TransportUnavailableException(string? message, Exception? innerException)
        : base(message, innerException)
    {
    }
}
