using Aster.Messaging.Transport;

namespace Aster.Messaging;

/// <summary>
/// Runtime batch facade implemented alongside <see cref="ITransportEnvelopePublisher"/> for outbox dispatchers and batch publishers.
/// Resolve via <c>publisher is ITransportEnvelopeBatchPublisher</c>.
/// </summary>
public interface ITransportEnvelopeBatchPublisher
{
    /// <summary>
    /// Returns a value indicating whether the named transport's publisher natively implements <see cref="ITransportBatchPublisher"/>.
    /// </summary>
    /// <param name="transportName">The registered logical transport name.</param>
    /// <returns><see langword="true"/> if the transport supports native batch publishing; otherwise <see langword="false"/>.</returns>
    bool SupportsNativeBatch(string transportName);

    /// <summary>
    /// Publishes or sends a batch of pre-constructed envelopes against the specified named transport.
    /// Transports without native batch support fall back sequentially item-by-item while preserving per-item outcomes.
    /// </summary>
    /// <param name="transportName">The registered logical transport name.</param>
    /// <param name="items">The ordered batch items.</param>
    /// <param name="cancellationToken">A token to observe while publishing the batch.</param>
    /// <returns>An ordered list of <see cref="TransportBatchResult"/> entries matching <paramref name="items"/> by index.</returns>
    Task<IReadOnlyList<TransportBatchResult>> PublishBatch(
        string transportName,
        IReadOnlyList<TransportBatchItem> items,
        CancellationToken cancellationToken = default);
}
