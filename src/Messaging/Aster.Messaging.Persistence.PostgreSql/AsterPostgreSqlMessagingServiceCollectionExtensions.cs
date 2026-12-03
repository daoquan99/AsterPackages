using Aster.Messaging.Persistence.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Aster.Messaging.Persistence.PostgreSql;

/// <summary>
/// Dependency injection registration extensions for PostgreSQL ASTER Messaging persistence and schema migrations.
/// </summary>
public static class AsterPostgreSqlMessagingServiceCollectionExtensions
{
    /// <summary>
    /// Registers PostgreSQL implementations of <see cref="IOutboxStore"/>, <see cref="IOutboxBatchStore"/>,
    /// <see cref="IOutboxAdmin"/>, <see cref="IMessagingCleanupStore"/>, <see cref="ISagaCleanupStore"/>,
    /// and <c>IDbUniqueViolationClassifier</c>, along with startup schema validation.
    /// </summary>
    /// <param name="services">The target service collection.</param>
    /// <param name="connectionString">The PostgreSQL connection string. Enforced with <c>Include Error Detail=false</c> and <c>Enlist=false</c>; never logged.</param>
    /// <param name="schema">The database schema hosting the messaging tables. Defaults to <c>"messaging"</c>.</param>
    /// <returns>The <paramref name="services"/> collection for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/>, <paramref name="connectionString"/>, or <paramref name="schema"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="connectionString"/> or <paramref name="schema"/> is invalid.</exception>
    public static IServiceCollection AddAsterPostgreSqlOutboxStore(
        this IServiceCollection services,
        string connectionString,
        string schema = "messaging")
    {
        ArgumentNullException.ThrowIfNull(services);
        PostgreSqlSchemaValidation.ValidateSchema(schema, nameof(schema));
        var storeConnectionString = PostgreSqlSchemaValidation.ValidateAndBuildStoreConnectionString(
            connectionString,
            disableEnlist: true,
            out var requestedIncludeErrorDetail);

        services.AddSingleton(sp => new PostgreSqlOutboxStore(
            storeConnectionString,
            schema,
            sp.GetService<ILogger<PostgreSqlOutboxStore>>() ?? NullLogger<PostgreSqlOutboxStore>.Instance,
            sp.GetService<PostgreSqlTestHooks>()));

        services.AddSingleton<IOutboxStore>(sp => sp.GetRequiredService<PostgreSqlOutboxStore>());
        services.AddSingleton<IOutboxBatchStore>(sp => sp.GetRequiredService<PostgreSqlOutboxStore>());
        services.AddSingleton<IOutboxAdmin>(sp => sp.GetRequiredService<PostgreSqlOutboxStore>());

        services.AddSingleton(sp => new PostgreSqlMessagingCleanupStore(
            storeConnectionString,
            schema,
            sp.GetService<ILogger<PostgreSqlMessagingCleanupStore>>() ?? NullLogger<PostgreSqlMessagingCleanupStore>.Instance));

        services.AddSingleton<IMessagingCleanupStore>(sp => sp.GetRequiredService<PostgreSqlMessagingCleanupStore>());
        services.AddSingleton<ISagaCleanupStore>(sp => sp.GetRequiredService<PostgreSqlMessagingCleanupStore>());

        services.TryAddSingleton<IDbUniqueViolationClassifier, PostgreSqlUniqueViolationClassifier>();

        services.AddSingleton<IHostedService>(sp =>
        {
            var (moduleContexts, outboxContexts) = CollectModuleDbContextTypes(services);
            return new PostgreSqlStoreSchemaValidator(
                sp,
                sp.GetService<ILogger<PostgreSqlStoreSchemaValidator>>() ?? NullLogger<PostgreSqlStoreSchemaValidator>.Instance,
                schema,
                storeConnectionString,
                requestedIncludeErrorDetail,
                moduleContexts,
                outboxContexts);
        });

        return services;
    }

    /// <summary>
    /// Registers <see cref="AsterPostgreSqlMessagingSchemaDbContext"/> configured for PostgreSQL with migration history
    /// table <c>__EFMigrationsHistory</c> in <paramref name="schema"/>.
    /// </summary>
    /// <param name="services">The target service collection.</param>
    /// <param name="connectionString">The PostgreSQL connection string. Never logged or exposed in exception messages.</param>
    /// <param name="schema">The database schema for migrations. Defaults to <c>"messaging"</c>.</param>
    /// <returns>The <paramref name="services"/> collection for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/>, <paramref name="connectionString"/>, or <paramref name="schema"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="connectionString"/> or <paramref name="schema"/> is invalid.</exception>
    public static IServiceCollection AddAsterPostgreSqlMessagingSchema(
        this IServiceCollection services,
        string connectionString,
        string schema = "messaging")
    {
        ArgumentNullException.ThrowIfNull(services);
        PostgreSqlSchemaValidation.ValidateSchema(schema, nameof(schema));
        var validatedConnectionString = PostgreSqlSchemaValidation.ValidateAndBuildStoreConnectionString(
            connectionString,
            disableEnlist: false,
            out _);

        services.AddSingleton(new AsterPostgreSqlMessagingSchemaOptions(schema));
        services.TryAddSingleton<IDbUniqueViolationClassifier, PostgreSqlUniqueViolationClassifier>();

        var migrationsAssembly = typeof(AsterPostgreSqlMessagingSchemaDbContext).Assembly.GetName().Name;
        services.AddDbContext<AsterPostgreSqlMessagingSchemaDbContext>(options =>
            options.UseNpgsql(
                validatedConnectionString,
                sql => sql.MigrationsHistoryTable("__EFMigrationsHistory", schema)
                    .MigrationsAssembly(migrationsAssembly)));

        return services;
    }

    private static (List<Type> AllModuleContexts, HashSet<Type> OutboxContexts) CollectModuleDbContextTypes(IServiceCollection services)
    {
        var result = new List<Type>();
        var seen = new HashSet<Type>();
        var outboxContexts = new HashSet<Type>();

        foreach (var descriptor in services)
        {
            var serviceType = descriptor.ServiceType;
            if (typeof(DbContext).IsAssignableFrom(serviceType)
                && !serviceType.IsAbstract
                && serviceType != typeof(DbContext)
                && serviceType != typeof(AsterPostgreSqlMessagingSchemaDbContext)
                && seen.Add(serviceType))
            {
                result.Add(serviceType);
            }
            else if (serviceType.IsGenericType
                && (serviceType.GetGenericTypeDefinition() == typeof(IOutboxPublisher<>)
                    || serviceType.GetGenericTypeDefinition() == typeof(IOutboxBatchPublisher<>)))
            {
                var dbType = serviceType.GetGenericArguments()[0];
                if (dbType != typeof(AsterPostgreSqlMessagingSchemaDbContext))
                {
                    outboxContexts.Add(dbType);
                }
            }
        }

        foreach (var outboxType in outboxContexts)
        {
            if (seen.Add(outboxType))
            {
                result.Add(outboxType);
            }
        }

        return (result, outboxContexts);
    }
}
