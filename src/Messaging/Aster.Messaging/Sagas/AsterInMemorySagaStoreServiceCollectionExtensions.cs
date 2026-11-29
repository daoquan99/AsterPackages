using Aster.Messaging.Sagas;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Dependency injection extensions for registering the in-memory ASTER Messaging saga store.
/// </summary>
public static class AsterInMemorySagaStoreServiceCollectionExtensions
{
    /// <summary>
    /// Registers an in-memory <see cref="ISagaStore"/> intended for automated testing and local development.
    /// </summary>
    /// <param name="services">The target service collection.</param>
    /// <param name="configure">Optional callback to scope the store to specific saga CLR types.</param>
    /// <returns>The <paramref name="services"/> collection for chaining.</returns>
    public static IServiceCollection AddAsterInMemorySagaStore(
        this IServiceCollection services,
        Action<InMemorySagaStoreOptions>? configure = null) =>
        throw new NotImplementedException("Planned: w3-runtime-adv");
}
