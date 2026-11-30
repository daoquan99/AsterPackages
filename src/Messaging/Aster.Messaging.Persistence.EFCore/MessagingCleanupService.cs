using Microsoft.Extensions.Hosting;

namespace Aster.Messaging.Persistence.EntityFrameworkCore;

/// <summary>
/// Internal seam declaration for the background messaging cleanup hosted service (tech-design-p6-p9 §2.6 / §R1.13).
/// </summary>
internal sealed class MessagingCleanupService : BackgroundService
{
    protected override Task ExecuteAsync(CancellationToken stoppingToken) =>
        throw new NotImplementedException("Planned: w2-persistence");

    internal Task<int> RunOnceAsync(CancellationToken cancellationToken = default) =>
        throw new NotImplementedException("Planned: w2-persistence");
}
