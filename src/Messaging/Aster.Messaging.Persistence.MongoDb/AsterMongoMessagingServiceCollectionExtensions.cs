using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.MongoDb;
using Aster.Messaging.Sagas;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using MongoDB.Driver;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Dependency injection registration extensions for ASTER Messaging MongoDB persistence.
/// </summary>
public static class AsterMongoMessagingServiceCollectionExtensions
{
    /// <summary>
    /// Registers MongoDB outbox persistence (<see cref="IMongoOutboxPublisher"/>, <see cref="IOutboxStore"/>,
    /// <see cref="IOutboxBatchStore"/>, <see cref="IOutboxAdmin"/>) and startup topology/index validation.
    /// </summary>
    /// <param name="services">The DI service collection.</param>
    /// <param name="configure">Delegate configuring <see cref="AsterMongoMessagingOptions"/>.</param>
    /// <returns>The updated <see cref="IServiceCollection"/>.</returns>
    public static IServiceCollection AddAsterMongoMessaging(
        this IServiceCollection services,
        Action<AsterMongoMessagingOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var preview = new AsterMongoMessagingOptions();
        configure(preview);
        MongoValidation.ValidateCollectionNamespaces(preview.DatabaseName, preview.CollectionPrefix);

        services.AddOptions<AsterMongoMessagingOptions>().Configure(configure);
        services.TryAddSingleton(TimeProvider.System);
        services.TryAddSingleton<MongoMessagingRegistrationMarker>();
        services.TryAddScoped<MongoConsumeSessionAccessor>();
        services.TryAddScoped<IMongoConsumeSession>(sp => sp.GetRequiredService<MongoConsumeSessionAccessor>());
        services.TryAddScoped<IMongoOutboxPublisher>(sp => new MongoOutboxPublisher(
            sp.GetRequiredService<IMongoClient>(),
            sp.GetRequiredService<IOptions<AsterMongoMessagingOptions>>(),
            sp.GetRequiredService<IMessageEnvelopeFactory>(),
            sp.GetRequiredService<TimeProvider>()));

        services.TryAddSingleton(sp => new MongoOutboxStore(
            sp.GetRequiredService<IMongoClient>(),
            sp.GetRequiredService<IOptions<AsterMongoMessagingOptions>>(),
            sp.GetRequiredService<TimeProvider>(),
            sp.GetRequiredService<ILogger<MongoOutboxStore>>(),
            sp.GetService<MongoTestHooks>()));
        services.TryAddSingleton<IOutboxStore>(sp => sp.GetRequiredService<MongoOutboxStore>());
        services.TryAddSingleton<IOutboxBatchStore>(sp => sp.GetRequiredService<MongoOutboxStore>());
        services.TryAddSingleton<IOutboxAdmin>(sp => sp.GetRequiredService<MongoOutboxStore>());

        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, MongoMessagingStartupValidator>(
            sp => new MongoMessagingStartupValidator(
                sp,
                sp.GetRequiredService<ILogger<MongoMessagingStartupValidator>>())));

        return services;
    }

    /// <summary>
    /// Registers MongoDB transactional inbox consume middleware
    /// and scoped session access (<see cref="IMongoConsumeSession"/>).
    /// </summary>
    /// <param name="services">The DI service collection.</param>
    /// <param name="configure">Delegate configuring <see cref="AsterMongoInboxOptions"/>.</param>
    /// <returns>The updated <see cref="IServiceCollection"/>.</returns>
    public static IServiceCollection AddAsterMongoInbox(
        this IServiceCollection services,
        Action<AsterMongoInboxOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var preview = new AsterMongoInboxOptions();
        configure(preview);
        ValidateConcreteTypes(preview.Consumers, "consumer");

        services.TryAddSingleton<MongoInboxRegistrationMarker>();
        services.TryAddSingleton(TimeProvider.System);
        services.TryAddScoped<MongoConsumeSessionAccessor>();
        services.TryAddScoped<IMongoConsumeSession>(sp => sp.GetRequiredService<MongoConsumeSessionAccessor>());

        services.AddOptions<AsterMongoInboxOptions>().Configure(o =>
        {
            var batch = new AsterMongoInboxOptions();
            configure(batch);
            foreach (var c in batch.Consumers)
            {
                if (!o.Consumers.Add(c))
                {
                    throw new MessagingConfigurationException(
                        [$"Consumer type '{c.FullName ?? c.Name}' is registered more than once with AddAsterMongoInbox."]);
                }
            }

            o.DuplicateCheck = batch.DuplicateCheck;
        });

        services.AddScoped<IConsumeMiddleware>(sp => new MongoInboxConsumeMiddleware(
            sp.GetRequiredService<IMongoClient>(),
            sp.GetRequiredService<IOptions<AsterMongoMessagingOptions>>(),
            sp.GetRequiredService<IOptions<AsterMongoInboxOptions>>(),
            sp.GetRequiredService<MongoConsumeSessionAccessor>(),
            sp.GetRequiredService<TimeProvider>(),
            sp.GetRequiredService<ILogger<MongoInboxConsumeMiddleware>>(),
            sp.GetService<MongoTestHooks>()));

        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, MongoMessagingStartupValidator>(
            sp => new MongoMessagingStartupValidator(
                sp,
                sp.GetRequiredService<ILogger<MongoMessagingStartupValidator>>())));

        return services;
    }

    /// <summary>
    /// Registers the MongoDB optimistic-concurrency saga store (<see cref="ISagaStore"/>).
    /// </summary>
    /// <param name="services">The DI service collection.</param>
    /// <param name="configure">Delegate configuring <see cref="AsterMongoSagaStoreOptions"/>.</param>
    /// <returns>The updated <see cref="IServiceCollection"/>.</returns>
    public static IServiceCollection AddAsterMongoSagaStore(
        this IServiceCollection services,
        Action<AsterMongoSagaStoreOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        var preview = new AsterMongoSagaStoreOptions();
        configure(preview);
        ValidateConcreteTypes(preview.Sagas, "saga state");

        services.TryAddSingleton<MongoSagaStoreRegistrationMarker>();
        services.TryAddSingleton(TimeProvider.System);
        services.TryAddScoped<MongoConsumeSessionAccessor>();
        services.TryAddScoped<IMongoConsumeSession>(sp => sp.GetRequiredService<MongoConsumeSessionAccessor>());

        services.AddOptions<AsterMongoSagaStoreOptions>().Configure(o =>
        {
            var batch = new AsterMongoSagaStoreOptions();
            configure(batch);
            foreach (var s in batch.Sagas)
            {
                if (!o.Sagas.Add(s))
                {
                    throw new MessagingConfigurationException(
                        [$"Saga state type '{s.FullName ?? s.Name}' is registered more than once with AddAsterMongoSagaStore."]);
                }
            }
        });

        services.TryAddScoped<ISagaStore>(sp => new MongoSagaStore(
            sp.GetRequiredService<IMongoClient>(),
            sp.GetRequiredService<IOptions<AsterMongoMessagingOptions>>(),
            sp.GetRequiredService<IOptions<AsterMongoSagaStoreOptions>>(),
            sp.GetRequiredService<MongoConsumeSessionAccessor>(),
            sp.GetRequiredService<TimeProvider>()));

        services.TryAddEnumerable(ServiceDescriptor.Singleton<IHostedService, MongoMessagingStartupValidator>(
            sp => new MongoMessagingStartupValidator(
                sp,
                sp.GetRequiredService<ILogger<MongoMessagingStartupValidator>>())));

        return services;
    }

    private static void ValidateConcreteTypes(ISet<Type> types, string kind)
    {
        foreach (var type in types)
        {
            if (type is null || type.IsAbstract || type.IsInterface || type.IsGenericTypeDefinition)
            {
                throw new MessagingConfigurationException(
                    [$"Invalid MongoDB {kind} type '{type?.FullName ?? "<null>"}': must be a concrete closed CLR type."]);
            }
        }
    }
}
