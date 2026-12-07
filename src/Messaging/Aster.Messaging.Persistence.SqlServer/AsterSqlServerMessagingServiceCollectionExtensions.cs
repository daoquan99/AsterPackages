using System.ComponentModel;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

namespace Aster.Messaging.Persistence.SqlServer;

/// <summary>
/// Dependency injection registration extensions for SQL Server ASTER Messaging persistence and schema migrations.
/// </summary>
public static class AsterSqlServerMessagingServiceCollectionExtensions
{
    /// <summary>
    /// Registers SQL Server implementations of <see cref="IOutboxStore"/>, <see cref="IOutboxBatchStore"/>, <see cref="IOutboxAdmin"/>,
    /// <see cref="IMessagingCleanupStore"/>, <see cref="ISagaCleanupStore"/>, and <see cref="IDbUniqueViolationClassifier"/>.
    /// </summary>
    /// <remarks>
    /// Startup validation enforces (fail-closed) that every outbox <see cref="DbContext"/> targets the same SQL Server
    /// instance and database as <paramref name="connectionString"/>. Normalized local aliases (<c>.</c>, <c>(local)</c>,
    /// <c>localhost</c>, <c>127.0.0.1</c>, <c>::1</c>), optional <c>tcp:</c> prefixes, and default port <c>,1433</c>
    /// are matched without network I/O; non-matching strings are verified asynchronously against both connections
    /// using <c>SERVERPROPERTY('ServerName')</c> and <c>DB_NAME()</c> with a 10-second timeout.
    /// </remarks>
    /// <param name="services">The target service collection.</param>
    /// <param name="connectionString">The SQL Server connection string. Never logged or exposed in exception messages.</param>
    /// <param name="schema">The database schema containing the outbox/inbox tables. Defaults to <c>"messaging"</c>.</param>
    /// <returns>The <paramref name="services"/> collection for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> or <paramref name="schema"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="schema"/> does not match <c>\A[A-Za-z_][A-Za-z0-9_]{0,127}\z</c>.</exception>
    /// <exception cref="MessagingConfigurationException"><paramref name="connectionString"/> is missing or invalid.</exception>
    public static IServiceCollection AddAsterSqlServerOutboxStore(
        this IServiceCollection services,
        string connectionString,
        string schema = "messaging")
    {
        ArgumentNullException.ThrowIfNull(services);
        SqlServerSchemaValidation.ValidateSchema(schema, nameof(schema));
        var storeConnectionString = SqlServerSchemaValidation.ValidateAndBuildStoreConnectionString(connectionString, disableEnlist: true);

        services.AddSingleton(_ => new SqlServerOutboxStore(storeConnectionString, schema));
        services.AddSingleton<IOutboxStore>(sp => sp.GetRequiredService<SqlServerOutboxStore>());
        services.AddSingleton<IOutboxBatchStore>(sp => sp.GetRequiredService<SqlServerOutboxStore>());
        services.AddSingleton<IOutboxAdmin>(sp => sp.GetRequiredService<SqlServerOutboxStore>());
        services.AddSingleton(_ => new SqlServerMessagingCleanupStore(storeConnectionString, schema));
        services.AddSingleton<IMessagingCleanupStore>(sp => sp.GetRequiredService<SqlServerMessagingCleanupStore>());
        services.AddSingleton<ISagaCleanupStore>(sp => sp.GetRequiredService<SqlServerMessagingCleanupStore>());
        services.TryAddSingleton<IDbUniqueViolationClassifier, SqlServerUniqueViolationClassifier>();

        services.AddSingleton<IHostedService>(sp =>
        {
            var (dbContextTypes, outboxDbContextTypes) = CollectModuleDbContextTypes(services);
            return new SqlServerStoreSchemaValidator(
                sp.GetRequiredService<IServiceScopeFactory>(),
                schema,
                storeConnectionString,
                dbContextTypes,
                outboxDbContextTypes);
        });

        return services;
    }

    /// <summary>
    /// Registers <see cref="AsterMessagingSchemaDbContext"/> configured against SQL Server with migration history table
    /// <c>__EFMigrationsHistory</c> in <paramref name="schema"/>.
    /// </summary>
    /// <param name="services">The target service collection.</param>
    /// <param name="connectionString">The SQL Server connection string. Never logged or exposed in exception messages.</param>
    /// <param name="schema">The database schema for migrations (v1 migrations only support <c>"messaging"</c>).</param>
    /// <returns>The <paramref name="services"/> collection for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> or <paramref name="schema"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="schema"/> does not match <c>\A[A-Za-z_][A-Za-z0-9_]{0,127}\z</c>.</exception>
    /// <exception cref="MessagingConfigurationException"><paramref name="connectionString"/> is missing or invalid.</exception>
    public static IServiceCollection AddAsterSqlServerMessagingSchema(
        this IServiceCollection services,
        string connectionString,
        string schema = "messaging")
    {
        ArgumentNullException.ThrowIfNull(services);
        SqlServerSchemaValidation.ValidateSchema(schema, nameof(schema));
        var validatedConnectionString = SqlServerSchemaValidation.ValidateAndBuildStoreConnectionString(connectionString, disableEnlist: false);

        services.AddSingleton(new AsterMessagingSchemaOptions(schema));
        services.TryAddSingleton<IDbUniqueViolationClassifier, SqlServerUniqueViolationClassifier>();

        var migrationsAssembly = typeof(AsterMessagingSchemaDbContext).Assembly.GetName().Name;
        services.AddDbContext<AsterMessagingSchemaDbContext>(options =>
            options.UseSqlServer(
                validatedConnectionString,
                sql => sql.MigrationsHistoryTable("__EFMigrationsHistory", schema)
                    .MigrationsAssembly(migrationsAssembly)));

        return services;
    }

    /// <summary>
    /// Obsolete alias for <see cref="AddAsterSqlServerMessagingSchema"/>. This alias will be removed in 2.0.
    /// </summary>
    /// <param name="services">The target service collection.</param>
    /// <param name="connectionString">The SQL Server connection string. Never logged or exposed in exception messages.</param>
    /// <param name="schema">The database schema for migrations (v1 migrations only support <c>"messaging"</c>).</param>
    /// <returns>The <paramref name="services"/> collection for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> or <paramref name="schema"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="schema"/> does not match <c>\A[A-Za-z_][A-Za-z0-9_]{0,127}\z</c>.</exception>
    /// <exception cref="MessagingConfigurationException"><paramref name="connectionString"/> is missing or invalid.</exception>
    [Obsolete("Use AddAsterSqlServerMessagingSchema. This alias will be removed in 2.0.")]
    [EditorBrowsable(EditorBrowsableState.Never)]
    public static IServiceCollection AddAsterMessagingSchema(
        this IServiceCollection services,
        string connectionString,
        string schema = "messaging") =>
        AddAsterSqlServerMessagingSchema(services, connectionString, schema);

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
                && serviceType != typeof(AsterMessagingSchemaDbContext)
                && seen.Add(serviceType))
            {
                result.Add(serviceType);
            }
            else if (serviceType.IsGenericType
                && (serviceType.GetGenericTypeDefinition() == typeof(IOutboxPublisher<>)
                    || serviceType.GetGenericTypeDefinition() == typeof(IOutboxBatchPublisher<>)))
            {
                var dbType = serviceType.GetGenericArguments()[0];
                if (dbType != typeof(AsterMessagingSchemaDbContext))
                {
                    outboxContexts.Add(dbType);
                    if (seen.Add(dbType))
                    {
                        result.Add(dbType);
                    }
                }
            }
        }

        return (result, outboxContexts);
    }
}
