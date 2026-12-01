using Aster.Messaging.Persistence.MongoDb;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Dependency injection registration extensions for MongoDB ASTER Messaging outbox, inbox, and saga persistence.
/// </summary>
public static class AsterMongoMessagingServiceCollectionExtensions
{
    /// <summary>
    /// Registers MongoDB outbox persistence (<see cref="Aster.Messaging.Persistence.IOutboxStore"/>,
    /// <see cref="Aster.Messaging.Persistence.IOutboxBatchStore"/>, <see cref="Aster.Messaging.Persistence.IOutboxAdmin"/>,
    /// scoped <see cref="IMongoOutboxPublisher"/>) and startup topology/index validation.
    /// </summary>
    /// <param name="services">The target service collection.</param>
    /// <param name="configure">Callback to configure <see cref="AsterMongoMessagingOptions"/>.</param>
    /// <returns>The <paramref name="services"/> collection for chaining.</returns>
    public static IServiceCollection AddAsterMongoMessaging(
        this IServiceCollection services,
        Action<AsterMongoMessagingOptions> configure)
    {
        throw new NotImplementedException("Planned: w4-mongodb");
    }

    /// <summary>
    /// Registers MongoDB transactional inbox middleware and scoped <see cref="IMongoConsumeSession"/> support.
    /// </summary>
    /// <param name="services">The target service collection.</param>
    /// <param name="configure">Callback to configure <see cref="AsterMongoInboxOptions"/>.</param>
    /// <returns>The <paramref name="services"/> collection for chaining.</returns>
    public static IServiceCollection AddAsterMongoInbox(
        this IServiceCollection services,
        Action<AsterMongoInboxOptions> configure)
    {
        throw new NotImplementedException("Planned: w4-mongodb");
    }

    /// <summary>
    /// Registers the MongoDB <see cref="Aster.Messaging.Sagas.ISagaStore"/> implementation.
    /// </summary>
    /// <param name="services">The target service collection.</param>
    /// <param name="configure">Callback to configure <see cref="AsterMongoSagaStoreOptions"/>.</param>
    /// <returns>The <paramref name="services"/> collection for chaining.</returns>
    public static IServiceCollection AddAsterMongoSagaStore(
        this IServiceCollection services,
        Action<AsterMongoSagaStoreOptions> configure)
    {
        throw new NotImplementedException("Planned: w4-mongodb");
    }
}
