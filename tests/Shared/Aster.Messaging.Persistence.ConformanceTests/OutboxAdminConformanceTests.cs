using Aster.Messaging.Persistence;

namespace Aster.Messaging.Persistence.ConformanceTests;

/// <summary>
/// Abstract provider conformance contract for <see cref="IOutboxAdmin"/> (tech-design-p10 §5.6).
/// </summary>
public abstract class OutboxAdminConformanceTests
{
    protected abstract Task<IOutboxAdmin> CreateStoreAsync(CancellationToken cancellationToken = default);

    protected abstract Task SeedAsync(IReadOnlyList<OutboxSeed> seeds, CancellationToken cancellationToken = default);

    protected abstract Task<DeliverySnapshot?> ReadDeliveryAsync(Guid deliveryId, CancellationToken cancellationToken = default);
}
