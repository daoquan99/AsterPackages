namespace Aster.Messaging.Transport;

/// <summary>
/// Represents a single envelope item in a transport-level batch publish/send call.
/// </summary>
/// <param name="Envelope">The pre-validated message envelope to transmit.</param>
/// <param name="Destination">
/// The target endpoint name for point-to-point <c>Send</c>, or <see langword="null"/> to <c>Publish</c> by contract.
/// </param>
public readonly record struct TransportBatchItem(MessageEnvelope Envelope, string? Destination);

/// <summary>
/// Per-item outcome of <see cref="ITransportBatchPublisher.PublishBatch"/>.
/// Exactly one of <see cref="Result"/> or <see cref="Error"/> is non-null.
/// </summary>
public sealed class TransportBatchResult
{
    /// <summary>
    /// Initializes a new instance of <see cref="TransportBatchResult"/> representing a transport result.
    /// </summary>
    /// <param name="result">The transport publish/send result for the item.</param>
    /// <exception cref="ArgumentNullException"><paramref name="result"/> is <see langword="null"/>.</exception>
    public TransportBatchResult(TransportPublishResult result)
    {
        ArgumentNullException.ThrowIfNull(result);
        Result = result;
    }

    /// <summary>
    /// Initializes a new instance of <see cref="TransportBatchResult"/> representing a per-item failure.
    /// </summary>
    /// <param name="error">The exception describing why publishing or sending this item failed.</param>
    /// <exception cref="ArgumentNullException"><paramref name="error"/> is <see langword="null"/>.</exception>
    public TransportBatchResult(Exception error)
    {
        ArgumentNullException.ThrowIfNull(error);
        Error = error;
    }

    /// <summary>
    /// Gets the transport publish/send result, or <see langword="null"/> when <see cref="Error"/> is set.
    /// </summary>
    public TransportPublishResult? Result { get; }

    /// <summary>
    /// Gets the per-item failure exception, or <see langword="null"/> when <see cref="Result"/> is set.
    /// </summary>
    public Exception? Error { get; }
}

/// <summary>
/// Constants governing transport-level batch publishing.
/// </summary>
public static class TransportBatch
{
    /// <summary>
    /// The maximum number of items accepted in a single <see cref="ITransportBatchPublisher.PublishBatch"/> call (1000).
    /// </summary>
    public const int MaxItems = 1000;
}

/// <summary>
/// Optional capability interface implemented on <see cref="IMessageTransport.Publisher"/> for native batch publishing/sending.
/// </summary>
public interface ITransportBatchPublisher
{
    /// <summary>
    /// Publishes or sends all items in index order and awaits confirmation for the batch.
    /// <c>results[i]</c> matches the result or exception class of a single <c>Publish</c>/<c>Send</c> call for item <c>i</c>.
    /// </summary>
    /// <param name="items">The ordered batch items (1 to <see cref="TransportBatch.MaxItems"/>).</param>
    /// <param name="cancellationToken">A token to observe while publishing and awaiting confirmations.</param>
    /// <returns>An ordered list of <see cref="TransportBatchResult"/> entries matching <paramref name="items"/> by index.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="items"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="items"/> count is 0 or exceeds <see cref="TransportBatch.MaxItems"/>.</exception>
    /// <exception cref="TransportUnavailableException">The transport is disconnected and no item in the batch was emitted.</exception>
    /// <exception cref="OperationCanceledException"><paramref name="cancellationToken"/> was cancelled; per-item status is indeterminate.</exception>
    Task<IReadOnlyList<TransportBatchResult>> PublishBatch(
        IReadOnlyList<TransportBatchItem> items,
        CancellationToken cancellationToken = default);
}
