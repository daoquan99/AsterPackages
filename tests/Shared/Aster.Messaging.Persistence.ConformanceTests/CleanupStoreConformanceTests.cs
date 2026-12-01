using Aster.Messaging.Persistence;

namespace Aster.Messaging.Persistence.ConformanceTests;

/// <summary>
/// Abstract provider conformance contract for <see cref="IMessagingCleanupStore"/> and <see cref="ISagaCleanupStore"/> (tech-design-p10 §5.6).
/// </summary>
public abstract class CleanupStoreConformanceTests
{
    protected abstract Task<(IMessagingCleanupStore OutboxInboxCleanup, ISagaCleanupStore? SagaCleanup)> CreateStoreAsync(
        CancellationToken cancellationToken = default);

    protected abstract Task SeedAsync(IReadOnlyList<OutboxSeed> seeds, CancellationToken cancellationToken = default);

    protected abstract Task<DeliverySnapshot?> ReadDeliveryAsync(Guid deliveryId, CancellationToken cancellationToken = default);
}
