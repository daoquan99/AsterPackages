using Aster.Messaging.Persistence.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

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
    /// <exception cref="ArgumentNullException"><paramref name="services"/> or <paramref name="configure"/> is <see langword="null"/>.</exception>
    public static IServiceCollection AddAsterMessagingCleanup(
        this IServiceCollection services,
        Action<MessagingCleanupOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        services.AddOptions<MessagingCleanupOptions>();
        services.Configure(configure);
        services.TryAddSingleton<PersistenceTelemetry>();
        services.TryAddSingleton<MessagingCleanupService>();

        if (!services.Any(d => d.ServiceType == typeof(CleanupHostedMarker)))
        {
            services.AddSingleton<CleanupHostedMarker>();
            services.AddSingleton<IHostedService>(sp => sp.GetRequiredService<MessagingCleanupService>());
        }

        return services;
    }

    private sealed class CleanupHostedMarker;
}
