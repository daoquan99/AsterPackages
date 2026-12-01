using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Sagas;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Dependency injection extensions for registering an EF Core-backed ASTER Messaging saga store.
/// </summary>
public static class AsterSagaStoreServiceCollectionExtensions
{
    /// <summary>
    /// Registers an EF Core <see cref="ISagaStore"/> bound to <typeparamref name="TDbContext"/>.
    /// </summary>
    /// <typeparam name="TDbContext">The EF Core <see cref="DbContext"/> hosting the mapped <see cref="SagaStateEntity"/>.</typeparam>
    /// <param name="services">The target service collection.</param>
    /// <param name="configure">Callback to configure schema and the set of sagas managed by this store.</param>
    /// <returns>The <paramref name="services"/> collection for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> or <paramref name="configure"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">The configured schema name is invalid.</exception>
    public static IServiceCollection AddAsterSagaStore<TDbContext>(
        this IServiceCollection services,
        Action<AsterSagaStoreOptions> configure)
        where TDbContext : DbContext
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var options = new AsterSagaStoreOptions();
        configure(options);
        PersistenceSchemaValidation.ValidateSchema(options.Schema, nameof(AsterSagaStoreOptions.Schema));

        services.AddSingleton(new SagaStoreOptionsHolder<TDbContext>(options));
        services.AddSingleton(new SagaStoreRegistrationDescriptor(typeof(TDbContext), options.Schema, options.Sagas.ToArray()));
        services.TryAddEnumerable(ServiceDescriptor.Scoped<ISagaStore, EfCoreSagaStore<TDbContext>>());

        if (!services.Any(d => d.ServiceType == typeof(SagaValidationHostedMarker)))
        {
            services.AddSingleton<SagaValidationHostedMarker>();
            services.AddSingleton<IHostedService, SagaStoreValidationHostedService>();
        }

        return services;
    }

    private sealed class SagaValidationHostedMarker;
}
