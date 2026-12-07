using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.Dapper;
using Aster.Messaging.Sagas;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Provider-neutral dependency injection extensions for composing ASTER Messaging Dapper persistence features.
/// </summary>
public static class AsterDapperPersistenceServiceCollectionExtensions
{
    /// <summary>
    /// Registers or configures the Dapper transactional outbox store, publisher, and batch publisher.
    /// Requires a Dapper provider (<c>AddAsterDapperSqlServer</c> or <c>AddAsterDapperPostgreSql</c>).
    /// </summary>
    /// <remarks>
    /// Outbox lease, claim, reschedule, publish, dead-letter, and replay timestamps use the database server clock
    /// (<c>SYSUTCDATETIME()</c> / <c>now()</c>) for consistency across dispatcher instances, whereas any injected
    /// <see cref="TimeProvider"/> controls retry backoff waits, message <c>CreatedAtUtc</c>, and <c>NotBefore</c> validation.
    /// </remarks>
    /// <param name="services">The target service collection.</param>
    /// <param name="configure">Optional callback configuring <see cref="AsterDapperMessagingOptions"/>.</param>
    /// <returns>The <paramref name="services"/> collection for chaining.</returns>
    public static IServiceCollection AddAsterDapperOutbox(
        this IServiceCollection services,
        Action<AsterDapperMessagingOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);

        services.AddOptions<AsterDapperMessagingOptions>();
        if (configure is not null)
        {
            services.Configure(configure);
        }

        RegisterSharedDapperCore(services);
        return services;
    }

    /// <summary>
    /// Registers the Dapper transactional inbox consume middleware for the specified consumers.
    /// </summary>
    /// <param name="services">The target service collection.</param>
    /// <param name="configure">Callback registering the consumer types protected by inbox deduplication.</param>
    /// <returns>The <paramref name="services"/> collection for chaining.</returns>
    public static IServiceCollection AddAsterDapperInbox(
        this IServiceCollection services,
        Action<AsterDapperInboxOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var probe = new AsterDapperInboxOptions();
        configure(probe);
        var errors = new List<string>();
        DapperSchemaValidation.ValidateInboxOptions(probe, errors);
        DapperSchemaValidation.ThrowIfErrors(errors);

        services.AddOptions<AsterDapperInboxOptions>();
        services.Configure(configure);
        RegisterSharedDapperCore(services);

        if (!services.Any(static sd => sd.ServiceType == typeof(DapperInboxMiddlewareMarker)))
        {
            services.AddSingleton<DapperInboxMiddlewareMarker>();
            services.TryAddScoped(static sp => new DapperInboxConsumeMiddleware(
                sp,
                RequireProvider(sp),
                sp.GetRequiredService<IOptions<AsterDapperMessagingOptions>>(),
                sp.GetRequiredService<IOptions<AsterDapperInboxOptions>>(),
                sp.GetRequiredService<IDapperConsumeSession>(),
                sp.GetService<TimeProvider>() ?? TimeProvider.System,
                sp.GetService<ILogger<DapperInboxConsumeMiddleware>>() ?? NullLogger<DapperInboxConsumeMiddleware>.Instance));
            services.AddAsterConsumeMiddleware<DapperInboxConsumeMiddleware>(ConsumeMiddlewarePosition.Innermost);
        }

        return services;
    }

    /// <summary>
    /// Registers a Dapper-backed <see cref="ISagaStore"/> for the specified saga handler types (<c>TSaga</c>).
    /// </summary>
    /// <param name="services">The target service collection.</param>
    /// <param name="configure">Callback registering the saga handler CLR types (<c>TSaga</c>) checked by <see cref="ISagaStore.CanStore(Type)"/> and persisted by Dapper.</param>
    /// <returns>The <paramref name="services"/> collection for chaining.</returns>
    public static IServiceCollection AddAsterDapperSagaStore(
        this IServiceCollection services,
        Action<AsterDapperSagaStoreOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var probe = new AsterDapperSagaStoreOptions();
        configure(probe);
        var errors = new List<string>();
        DapperSchemaValidation.ValidateSagaStoreOptions(probe, errors);
        DapperSchemaValidation.ThrowIfErrors(errors);

        services.AddOptions<AsterDapperSagaStoreOptions>();
        services.Configure(configure);
        RegisterSharedDapperCore(services);

        if (!services.Any(static sd => sd.ServiceType == typeof(DapperSagaStoreMarker)))
        {
            services.AddSingleton<DapperSagaStoreMarker>();
            services.AddSingleton<ISagaStore>(sp => new DapperSagaStore(
                sp,
                RequireProvider(sp),
                sp.GetRequiredService<IOptions<AsterDapperMessagingOptions>>(),
                sp.GetRequiredService<IOptions<AsterDapperSagaStoreOptions>>(),
                sp.GetService<TimeProvider>() ?? TimeProvider.System,
                sp.GetService<ILogger<DapperSagaStore>>() ?? NullLogger<DapperSagaStore>.Instance));
        }

        return services;
    }

    /// <summary>
    /// Registers the background retention cleanup hosted service backed by the Dapper persistence stores.
    /// </summary>
    /// <remarks>
    /// Retention cutoff queries evaluate against the database server clock (<c>SYSUTCDATETIME()</c> / <c>now()</c>), while
    /// sweep scheduling and deadlock retry backoff timers observe any injected <see cref="TimeProvider"/>.
    /// </remarks>
    /// <param name="services">The target service collection.</param>
    /// <param name="configure">Callback configuring retention windows, batch size, and sweep interval.</param>
    /// <returns>The <paramref name="services"/> collection for chaining.</returns>
    public static IServiceCollection AddAsterDapperMessagingCleanup(
        this IServiceCollection services,
        Action<AsterDapperCleanupOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var probe = new AsterDapperCleanupOptions();
        configure(probe);
        var errors = new List<string>();
        DapperSchemaValidation.ValidateCleanupOptions(probe, errors);
        DapperSchemaValidation.ThrowIfErrors(errors);

        services.AddOptions<AsterDapperCleanupOptions>();
        services.Configure(configure);
        RegisterSharedDapperCore(services);

        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, DapperMessagingCleanupService>(sp =>
            new DapperMessagingCleanupService(
                sp.GetRequiredService<IMessagingCleanupStore>(),
                sp.GetRequiredService<IOptions<AsterDapperCleanupOptions>>(),
                sp.GetService<TimeProvider>() ?? TimeProvider.System,
                sp.GetService<ILogger<DapperMessagingCleanupService>>() ?? NullLogger<DapperMessagingCleanupService>.Instance,
                sp.GetServices<ISagaCleanupStore>(),
                sp.GetService<IMessagingTopology>())));

        return services;
    }

    internal static void RegisterProviderCore(
        IServiceCollection services,
        string providerName,
        Action<string?, List<string>> validateSchemaName,
        Func<IServiceProvider, IDapperPersistenceProvider> providerFactory,
        Action<AsterDapperMessagingOptions> configureOptions)
    {
        var existing = services.FirstOrDefault(static sd => sd.ServiceType == typeof(DapperProviderMarker))
            ?.ImplementationInstance as DapperProviderMarker;

        if (existing is not null && !string.Equals(existing.ProviderName, providerName, StringComparison.Ordinal))
        {
            throw new MessagingConfigurationException(
                [$"Cannot register Dapper provider '{providerName}' because Dapper provider '{existing.ProviderName}' is already registered."]);
        }

        var snapshot = new AsterDapperMessagingOptions();
        configureOptions(snapshot);
        var errors = new List<string>();
        DapperSchemaValidation.ValidateMessagingOptions(snapshot, providerName, validateSchemaName, errors);
        DapperSchemaValidation.ThrowIfErrors(errors);

        services.TryAddSingleton(new DapperProviderMarker(providerName));
        services.TryAddSingleton(providerFactory);
        services.AddOptions<AsterDapperMessagingOptions>().Configure(configureOptions);

        RegisterSharedDapperCore(services);
    }

    private static void RegisterSharedDapperCore(IServiceCollection services)
    {
        services.TryAddSingleton(TimeProvider.System);
        services.TryAddScoped<IDapperConsumeSession, DapperConsumeSession>();

        services.TryAddSingleton<DapperOutboxStore>(sp => new DapperOutboxStore(
            sp,
            RequireProvider(sp),
            sp.GetRequiredService<IOptions<AsterDapperMessagingOptions>>(),
            sp.GetService<TimeProvider>() ?? TimeProvider.System,
            sp.GetService<ILogger<DapperOutboxStore>>() ?? NullLogger<DapperOutboxStore>.Instance));

        services.TryAddSingleton<IOutboxStore>(static sp => sp.GetRequiredService<DapperOutboxStore>());
        services.TryAddSingleton<IOutboxBatchStore>(static sp => sp.GetRequiredService<DapperOutboxStore>());
        services.TryAddSingleton<IOutboxAdmin>(static sp => sp.GetRequiredService<DapperOutboxStore>());
        services.TryAddSingleton<IMessagingCleanupStore>(static sp => sp.GetRequiredService<DapperOutboxStore>());
        services.TryAddSingleton<ISagaCleanupStore>(static sp => sp.GetRequiredService<DapperOutboxStore>());

        services.TryAddSingleton<DapperOutboxPublisher>(sp => new DapperOutboxPublisher(
            RequireProvider(sp),
            sp.GetRequiredService<IOptions<AsterDapperMessagingOptions>>(),
            sp.GetRequiredService<IMessageEnvelopeFactory>(),
            sp.GetService<TimeProvider>() ?? TimeProvider.System,
            sp.GetService<ILogger<DapperOutboxPublisher>>() ?? NullLogger<DapperOutboxPublisher>.Instance,
            sp.GetService<IMessagingTopology>(),
            sp.GetService<IOutboxIdGenerator>()));

        services.TryAddSingleton<IDapperOutboxPublisher>(static sp => sp.GetRequiredService<DapperOutboxPublisher>());
        services.TryAddSingleton<IDapperOutboxBatchPublisher>(static sp => sp.GetRequiredService<DapperOutboxPublisher>());

        services.TryAddSingleton<IDapperMessagingSchemaInitializer>(sp => new DapperMessagingSchemaInitializer(
            sp,
            RequireProvider(sp),
            sp.GetRequiredService<IOptions<AsterDapperMessagingOptions>>(),
            sp.GetService<ILogger<DapperMessagingSchemaInitializer>>() ?? NullLogger<DapperMessagingSchemaInitializer>.Instance));

        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, DapperStartupValidator>(sp =>
            new DapperStartupValidator(
                sp,
                sp.GetRequiredService<IOptions<AsterDapperMessagingOptions>>(),
                sp.GetService<ILogger<DapperStartupValidator>>() ?? NullLogger<DapperStartupValidator>.Instance)));
    }

    private static IDapperPersistenceProvider RequireProvider(IServiceProvider sp)
    {
        return sp.GetService<IDapperPersistenceProvider>()
            ?? throw new MessagingConfigurationException(
                ["No Dapper persistence provider is registered. Call AddAsterDapperSqlServer or AddAsterDapperPostgreSql."]);
    }

    private sealed class DapperInboxMiddlewareMarker;

    private sealed class DapperSagaStoreMarker;
}
