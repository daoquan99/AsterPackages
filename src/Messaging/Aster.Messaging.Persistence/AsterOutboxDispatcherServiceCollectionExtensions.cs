using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Dependency injection registration extensions for the ASTER Messaging background outbox dispatcher.
/// </summary>
public static class AsterOutboxDispatcherServiceCollectionExtensions
{
    /// <summary>
    /// Registers the background outbox dispatcher hosted service that claims and publishes persisted outbox deliveries.
    /// Requires an <see cref="IOutboxStore"/> implementation (for example from <c>Aster.Messaging.Persistence.SqlServer</c>).
    /// </summary>
    /// <remarks>
    /// Validates <c>PublisherConfirms == true</c> across every transport registered in the messaging topology
    /// (fail-closed), failing startup if any registered transport advertises <c>PublisherConfirms == false</c>.
    /// Transport-unavailability circuit backoff (1 s to 30 s) applies globally across the dispatcher instance.
    /// </remarks>
    /// <param name="services">The target service collection.</param>
    /// <param name="configure">Optional callback to configure <see cref="OutboxDispatcherOptions"/>.</param>
    /// <returns>The <paramref name="services"/> collection for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> is <see langword="null"/>.</exception>
    public static IServiceCollection AddAsterOutboxDispatcher(
        this IServiceCollection services,
        Action<OutboxDispatcherOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        services.AddOptions<OutboxDispatcherOptions>();
        if (configure is not null)
        {
            services.Configure(configure);
        }

        services.TryAddSingleton<OutboxDispatcherTelemetry>();
        services.TryAddSingleton<OutboxDispatcher>();
        services.TryAddKeyedSingleton<Func<OutboxStatistics?>>(
            "aster.outbox.statistics-snapshot",
            (sp, _) => sp.GetRequiredService<OutboxDispatcher>().GetCachedStatisticsSnapshot);
        if (!services.Any(d => d.ServiceType == typeof(OutboxDispatcherHostedMarker)))
        {
            services.AddSingleton<OutboxDispatcherHostedMarker>();
            services.AddSingleton<IHostedService>(sp => sp.GetRequiredService<OutboxDispatcher>());
        }

        return services;
    }

    private sealed class OutboxDispatcherHostedMarker;
}
