namespace Aster.Messaging;

/// <summary>
/// Options for sending a request through <see cref="IRequestClient{TRequest, TResponse}"/>.
/// </summary>
public sealed class RequestOptions : MessageOptions
{
    /// <summary>
    /// Gets or sets an optional per-request timeout (1 second to 5 minutes).
    /// When <see langword="null"/>, the client's configured default timeout is used.
    /// </summary>
    public TimeSpan? Timeout { get; set; }
}

/// <summary>
/// Sends a typed request message over a messaging transport and awaits a correlated response.
/// Note that a timeout does not roll back work performed by the remote consumer.
/// </summary>
/// <typeparam name="TRequest">The request message contract CLR type.</typeparam>
/// <typeparam name="TResponse">The response message contract CLR type.</typeparam>
public interface IRequestClient<TRequest, TResponse>
    where TRequest : notnull
    where TResponse : notnull
{
    /// <summary>
    /// Sends <paramref name="request"/> to the configured destination endpoint and awaits the correlated <typeparamref name="TResponse"/>.
    /// </summary>
    /// <param name="request">The request payload.</param>
    /// <param name="options">Optional metadata, headers, and timeout override.</param>
    /// <param name="cancellationToken">A token to observe while waiting for the response.</param>
    /// <returns>The correlated response message.</returns>
    /// <exception cref="RequestTimeoutException">No response arrived before the request timeout elapsed.</exception>
    /// <exception cref="UnroutableMessageException">The destination endpoint could not be routed.</exception>
    Task<TResponse> GetResponse(TRequest request, RequestOptions? options = null, CancellationToken cancellationToken = default);
}

/// <summary>
/// Exception thrown when an <see cref="IRequestClient{TRequest, TResponse}"/> request expires before a response is received.
/// </summary>
public sealed class RequestTimeoutException : MessagingException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="RequestTimeoutException"/> class.
    /// </summary>
    public RequestTimeoutException()
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="RequestTimeoutException"/> class with a specified error message.
    /// </summary>
    /// <param name="message">A non-sensitive description of the timeout without message payloads.</param>
    public RequestTimeoutException(string? message)
        : base(message)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="RequestTimeoutException"/> class with a specified error message and inner exception.
    /// </summary>
    /// <param name="message">A non-sensitive description of the timeout without message payloads.</param>
    /// <param name="innerException">The exception that is the cause of the current exception.</param>
    public RequestTimeoutException(string? message, Exception? innerException)
        : base(message, innerException)
    {
    }
}
