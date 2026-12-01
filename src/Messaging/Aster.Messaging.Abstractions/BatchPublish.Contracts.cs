namespace Aster.Messaging;

/// <summary>
/// Publishes a batch of event messages over a transport using at-least-once delivery (not exactly-once).
/// </summary>
public interface IBatchPublishEndpoint
{
    /// <summary>
    /// Validates all <paramref name="messages"/> and publishes them in index order as a single batch.
    /// </summary>
    /// <typeparam name="TMessage">The message type decorated with <see cref="AsterMessageAttribute"/>.</typeparam>
    /// <param name="messages">The messages to publish (1 to 1000).</param>
    /// <param name="options">Optional callback evaluated once per message in order to supply envelope metadata and custom headers.</param>
    /// <param name="cancellationToken">A token to observe while publishing the batch.</param>
    /// <returns>A task representing the asynchronous batch publish operation.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="messages"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="messages"/> count is 0 or greater than 1000.</exception>
    /// <exception cref="BatchPublishException">One or more items failed confirmation, routing, or transport delivery.</exception>
    Task PublishBatch<TMessage>(
        IReadOnlyList<TMessage> messages,
        Func<TMessage, PublishOptions?>? options = null,
        CancellationToken cancellationToken = default)
        where TMessage : notnull;
}

/// <summary>
/// Describes a single failed item within a <see cref="BatchPublishException"/> without exposing message payloads or secrets.
/// </summary>
/// <param name="Index">The zero-based index of the failed message in the batch.</param>
/// <param name="MessageId">The message identifier assigned to the failed item.</param>
/// <param name="Reason">
/// A fixed failure reason code (<c>"not-confirmed"</c>, <c>"unroutable"</c>, <c>"transport-unavailable"</c>,
/// <c>"timeout"</c>, <c>"rejected"</c>, or <c>"faulted"</c>).
/// </param>
/// <param name="ExceptionType">Optional CLR exception type name associated with the failure, if any.</param>
public sealed record BatchPublishFailure(int Index, string MessageId, string Reason, string? ExceptionType);

/// <summary>
/// Exception thrown when one or more items in an <see cref="IBatchPublishEndpoint.PublishBatch{TMessage}"/> call fail.
/// </summary>
public sealed class BatchPublishException : MessagingException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="BatchPublishException"/> class.
    /// </summary>
    /// <param name="message">A fixed, non-sensitive summary message describing the batch failure.</param>
    /// <param name="failures">The individual item failures (stored sorted by ascending <see cref="BatchPublishFailure.Index"/>).</param>
    /// <param name="succeededCount">The number of items in the batch that completed successfully.</param>
    /// <exception cref="ArgumentNullException"><paramref name="message"/> or <paramref name="failures"/> is <see langword="null"/>.</exception>
    public BatchPublishException(string message, IReadOnlyList<BatchPublishFailure> failures, int succeededCount)
        : base(message)
    {
        ArgumentNullException.ThrowIfNull(message);
        ArgumentNullException.ThrowIfNull(failures);
        Failures = failures.OrderBy(static f => f.Index).ToArray();
        SucceededCount = succeededCount;
    }

    /// <summary>
    /// Gets the per-item failures ordered by ascending <see cref="BatchPublishFailure.Index"/>.
    /// </summary>
    public IReadOnlyList<BatchPublishFailure> Failures { get; }

    /// <summary>
    /// Gets the number of items in the batch that succeeded.
    /// </summary>
    public int SucceededCount { get; }
}
