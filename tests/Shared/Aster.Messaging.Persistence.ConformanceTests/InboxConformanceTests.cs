using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Aster.Messaging.Persistence.ConformanceTests;

/// <summary>
/// Abstract provider conformance contract for transactional inbox deduplication and rollback (tech-design-p10 §5.6).
/// </summary>
public abstract class InboxConformanceTests
{
    protected abstract Task<IHost> CreateConsumeHostAsync(
        Type consumerType,
        Action<IServiceCollection>? configureServices = null,
        CancellationToken cancellationToken = default);

    protected abstract Task<int> ReadInboxCountAsync(
        string consumerName,
        string transportName,
        string messageId,
        CancellationToken cancellationToken = default);
}
