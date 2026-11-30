using Aster.Messaging.Persistence.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Dependency injection extensions for registering an EF Core-backed ASTER Messaging saga store.
/// </summary>
public static class AsterSagaStoreServiceCollectionExtensions
{
    /// <summary>
    /// Registers an EF Core <see cref="Aster.Messaging.Sagas.ISagaStore"/> bound to <typeparamref name="TDbContext"/>.
    /// </summary>
    /// <typeparam name="TDbContext">The EF Core <see cref="DbContext"/> hosting the mapped <see cref="SagaStateEntity"/>.</typeparam>
    /// <param name="services">The target service collection.</param>
    /// <param name="configure">Callback to configure schema and the set of sagas managed by this store.</param>
    /// <returns>The <paramref name="services"/> collection for chaining.</returns>
    public static IServiceCollection AddAsterSagaStore<TDbContext>(
        this IServiceCollection services,
        Action<AsterSagaStoreOptions> configure)
        where TDbContext : DbContext =>
        throw new NotImplementedException("Planned: w3-saga-store");
}
