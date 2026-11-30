using Aster.Messaging.Persistence.EntityFrameworkCore;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Dependency injection extensions for registering the ASTER Messaging persistence cleanup hosted service.
/// </summary>
public static class AsterMessagingCleanupServiceCollectionExtensions
{
    /// <summary>
    /// Registers the background cleanup hosted service that deletes expired published outbox, processed inbox,
    /// and optionally completed saga rows in bounded batches.
    /// </summary>
    /// <param name="services">The target service collection.</param>
    /// <param name="configure">Callback to configure cleanup retention windows and batch settings.</param>
    /// <returns>The <paramref name="services"/> collection for chaining.</returns>
    public static IServiceCollection AddAsterMessagingCleanup(
        this IServiceCollection services,
        Action<MessagingCleanupOptions> configure) =>
        throw new NotImplementedException("Planned: w2-persistence");
}
