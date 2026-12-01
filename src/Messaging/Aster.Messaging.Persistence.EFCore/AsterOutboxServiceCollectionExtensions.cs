using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Dependency injection registration extensions for EF Core ASTER Messaging outbox, inbox, and dispatcher services.
/// </summary>
public static class AsterOutboxServiceCollectionExtensions
{
    /// <summary>
    /// Registers the typed transactional <see cref="IOutboxPublisher{TDbContext}"/> for <typeparamref name="TDbContext"/>.
    /// </summary>
    /// <typeparam name="TDbContext">The module <see cref="DbContext"/> type.</typeparam>
    /// <param name="services">The target service collection.</param>
    /// <param name="configure">Optional callback to configure <see cref="AsterOutboxOptions"/>.</param>
    /// <returns>The <paramref name="services"/> collection for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">The configured schema name is invalid.</exception>
    /// <exception cref="InvalidOperationException"><see cref="AddAsterOutbox{TDbContext}"/> has already been called for <typeparamref name="TDbContext"/>.</exception>
    public static IServiceCollection AddAsterOutbox<TDbContext>(
        this IServiceCollection services,
        Action<AsterOutboxOptions>? configure = null)
        where TDbContext : DbContext
    {
        ArgumentNullException.ThrowIfNull(services);

        if (services.Any(d => d.ServiceType == typeof(OutboxRegistrationMarker<TDbContext>)))
        {
            throw new InvalidOperationException(
                $"AddAsterOutbox<{typeof(TDbContext).Name}> has already been called on this IServiceCollection.");
        }

        var options = new AsterOutboxOptions();
        configure?.Invoke(options);
        PersistenceSchemaValidation.ValidateSchema(options.Schema, nameof(AsterOutboxOptions.Schema));

        services.AddSingleton<OutboxRegistrationMarker<TDbContext>>();
        services.AddSingleton(new OutboxOptionsHolder<TDbContext>(options));
        services.AddSingleton(new OutboxRegistrationDescriptor(typeof(TDbContext), options.Schema));
        services.AddScoped<IOutboxPublisher<TDbContext>, OutboxPublisher<TDbContext>>();

        RegisterValidationHostedService(services);
        return services;
    }

    /// <summary>
    /// Registers the innermost transactional inbox <see cref="IConsumeMiddleware"/> for the configured consumers
    /// using <typeparamref name="TDbContext"/>.
    /// </summary>
    /// <remarks>
    /// The inbox middleware calls <c>ChangeTracker.Clear()</c> on the scoped <typeparamref name="TDbContext"/> at the
    /// start of every execution-strategy attempt (and on duplicate suppression), which clears any entities tracked by
    /// outer middleware sharing the same <typeparamref name="TDbContext"/> scope. <see cref="InboxMessage.ProcessedAtUtc"/>
    /// is recorded using the application's <see cref="TimeProvider"/>.
    /// </remarks>
    /// <typeparam name="TDbContext">The module <see cref="DbContext"/> type owning the inbox transaction.</typeparam>
    /// <param name="services">The target service collection.</param>
    /// <param name="configure">Callback to configure <see cref="AsterInboxOptions"/> and target consumer types.</param>
    /// <returns>The <paramref name="services"/> collection for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> or <paramref name="configure"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">The configured schema name is invalid.</exception>
    public static IServiceCollection AddAsterInbox<TDbContext>(
        this IServiceCollection services,
        Action<AsterInboxOptions> configure)
        where TDbContext : DbContext
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var options = new AsterInboxOptions();
        configure(options);
        PersistenceSchemaValidation.ValidateSchema(options.Schema, nameof(AsterInboxOptions.Schema));

        services.AddSingleton(new InboxOptionsHolder<TDbContext>(options));
        services.AddSingleton(new InboxRegistrationDescriptor(typeof(TDbContext), options.Schema, options.Consumers.ToArray()));
        services.AddAsterConsumeMiddleware<InboxConsumeMiddleware<TDbContext>>(ConsumeMiddlewarePosition.Innermost);

        RegisterValidationHostedService(services);
        return services;
    }

    /// <summary>
    /// Registers the background outbox dispatcher hosted service that claims and publishes persisted outbox deliveries.
    /// Requires an <see cref="Aster.Messaging.Persistence.IOutboxStore"/> implementation (for example from <c>Aster.Messaging.Persistence.SqlServer</c>).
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

        services.TryAddSingleton<PersistenceTelemetry>();
        services.TryAddSingleton<OutboxDispatcher>();
        services.TryAddKeyedSingleton<Func<OutboxStatistics?>>(
            "aster.outbox.statistics-snapshot",
            (sp, _) => sp.GetRequiredService<OutboxDispatcher>().GetCachedStatisticsSnapshot);
        if (!services.Any(d => d.ServiceType == typeof(OutboxDispatcherHostedMarker)))
        {
            services.AddSingleton<OutboxDispatcherHostedMarker>();
            services.AddSingleton<IHostedService>(sp => sp.GetRequiredService<OutboxDispatcher>());
        }

        RegisterValidationHostedService(services);
        return services;
    }

    private static void RegisterValidationHostedService(IServiceCollection services)
    {
        if (!services.Any(d => d.ServiceType == typeof(PersistenceValidationHostedMarker)))
        {
            services.AddSingleton<PersistenceValidationHostedMarker>();
            services.AddSingleton<IHostedService, AsterPersistenceValidationHostedService>();
        }
    }

    private sealed class OutboxRegistrationMarker<TDbContext>;

    private sealed class OutboxDispatcherHostedMarker;

    private sealed class PersistenceValidationHostedMarker;
}
