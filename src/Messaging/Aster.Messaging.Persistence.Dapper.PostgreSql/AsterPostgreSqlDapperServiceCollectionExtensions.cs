using Aster.Messaging.Persistence.Dapper;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Dependency injection extensions for registering the PostgreSQL Dapper persistence provider for ASTER Messaging.
/// </summary>
public static class AsterPostgreSqlDapperServiceCollectionExtensions
{
    /// <summary>
    /// Registers the PostgreSQL Dapper persistence provider and stores using the supplied connection string.
    /// </summary>
    /// <param name="services">The target service collection.</param>
    /// <param name="connectionString">The PostgreSQL connection string.</param>
    /// <param name="configure">Optional callback configuring <see cref="AsterDapperMessagingOptions"/>.</param>
    /// <returns>The <paramref name="services"/> collection for chaining.</returns>
    public static IServiceCollection AddAsterDapperPostgreSql(
        this IServiceCollection services,
        string connectionString,
        Action<AsterDapperMessagingOptions>? configure = null)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
        throw new NotImplementedException();
    }

    /// <summary>
    /// Registers the PostgreSQL Dapper persistence provider and stores using options configuration.
    /// </summary>
    /// <param name="services">The target service collection.</param>
    /// <param name="configure">Callback configuring connection details, schema, and thresholds.</param>
    /// <returns>The <paramref name="services"/> collection for chaining.</returns>
    public static IServiceCollection AddAsterDapperPostgreSql(
        this IServiceCollection services,
        Action<AsterDapperMessagingOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);
        throw new NotImplementedException();
    }
}
