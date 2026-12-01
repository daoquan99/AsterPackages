using Aster.Messaging.Persistence;

namespace Aster.Messaging.Persistence.ConformanceTests;

/// <summary>
/// Abstract provider conformance contract for <see cref="IOutboxStore"/> (tech-design-p10 §5.6).
/// Provider-specific test suites implement the hooks and inherit conformance cases added in W3.
/// </summary>
public abstract class OutboxStoreConformanceTests
{
    protected abstract Task<IOutboxStore> CreateStoreAsync(CancellationToken cancellationToken = default);

    protected abstract Task SeedAsync(IReadOnlyList<OutboxSeed> seeds, CancellationToken cancellationToken = default);

    protected abstract Task<DeliverySnapshot?> ReadDeliveryAsync(Guid deliveryId, CancellationToken cancellationToken = default);

    protected abstract Task AdvanceDbClockAsync(
        TimeSpan delta,
        IReadOnlyCollection<Guid>? deliveryIds = null,
        CancellationToken cancellationToken = default);
}
