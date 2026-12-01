using Aster.Messaging.Sagas;

namespace Aster.Messaging.Persistence.ConformanceTests;

/// <summary>
/// Abstract provider conformance contract for <see cref="ISagaStore"/> (tech-design-p10 §5.6).
/// </summary>
public abstract class SagaStoreConformanceTests
{
    protected abstract Task<ISagaStore> CreateStoreAsync(
        IReadOnlyCollection<Type> sagaTypes,
        CancellationToken cancellationToken = default);
}
