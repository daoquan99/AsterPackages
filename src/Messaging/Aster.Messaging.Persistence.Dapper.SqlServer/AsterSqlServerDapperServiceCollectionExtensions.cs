using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.Dapper;
using Aster.Messaging.Persistence.Dapper.SqlServer;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Dependency injection extensions for registering the SQL Server Dapper persistence provider for ASTER Messaging.
/// </summary>
public static class AsterSqlServerDapperServiceCollectionExtensions
{
    /// <summary>
    /// Registers the SQL Server Dapper persistence provider and stores using the supplied connection string.
    /// </summary>
    /// <param name="services">The target service collection.</param>
    /// <param name="connectionString">The SQL Server connection string.</param>
    /// <param name="configure">Optional callback configuring <see cref="AsterDapperMessagingOptions"/>.</param>
    /// <returns>The <paramref name="services"/> collection for chaining.</returns>
    public static IServiceCollection AddAsterDapperSqlServer(
        this IServiceCollection services,
        string connectionString,
        Action<AsterDapperMessagingOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);

        return AddAsterDapperSqlServer(services, options =>
        {
            options.ConnectionString = connectionString;
            configure?.Invoke(options);
        });
    }

    /// <summary>
    /// Registers the SQL Server Dapper persistence provider and stores using options configuration.
    /// </summary>
    /// <param name="services">The target service collection.</param>
    /// <param name="configure">Callback configuring connection details, schema, and thresholds.</param>
    /// <returns>The <paramref name="services"/> collection for chaining.</returns>
    public static IServiceCollection AddAsterDapperSqlServer(
        this IServiceCollection services,
        Action<AsterDapperMessagingOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        AsterDapperPersistenceServiceCollectionExtensions.RegisterProviderCore(
            services,
            SqlServerDapperPersistenceProvider.ProviderNameValue,
            SqlServerDapperPersistenceProvider.ValidateSchemaNameStatic,
            static _ => new SqlServerDapperPersistenceProvider(),
            configure);

        services.TryAddSingleton<IOutboxIdGenerator>(SqlServerOutboxIdGenerator.Shared);

        return services;
    }
}
