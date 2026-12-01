using Aster.Messaging.Persistence;

namespace Aster.Messaging.Persistence.ConformanceTests;

/// <summary>
/// Abstract provider conformance contract for <see cref="IOutboxBatchStore"/> (tech-design-p10 §5.6).
/// </summary>
public abstract class OutboxBatchStoreConformanceTests
{
    protected abstract Task<(IOutboxStore Store, IOutboxBatchStore BatchStore)> CreateStoreAsync(
        CancellationToken cancellationToken = default);

    protected abstract Task SeedAsync(IReadOnlyList<OutboxSeed> seeds, CancellationToken cancellationToken = default);

    protected abstract Task<DeliverySnapshot?> ReadDeliveryAsync(Guid deliveryId, CancellationToken cancellationToken = default);
}
