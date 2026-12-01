using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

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
    public static IServiceCollection AddAsterPostgreSqlOutboxStore(
        this IServiceCollection services,
        string connectionString,
        string schema = "messaging")
    {
        throw new NotImplementedException("Planned: w3-postgres");
    }

    /// <summary>
    /// Registers <see cref="AsterPostgreSqlMessagingSchemaDbContext"/> configured for PostgreSQL with migration history
    /// table <c>__EFMigrationsHistory</c> in <paramref name="schema"/>.
    /// </summary>
    /// <param name="services">The target service collection.</param>
    /// <param name="connectionString">The PostgreSQL connection string. Never logged or exposed in exception messages.</param>
    /// <param name="schema">The database schema for migrations. Defaults to <c>"messaging"</c>.</param>
    /// <returns>The <paramref name="services"/> collection for chaining.</returns>
    public static IServiceCollection AddAsterPostgreSqlMessagingSchema(
        this IServiceCollection services,
        string connectionString,
        string schema = "messaging")
    {
        throw new NotImplementedException("Planned: w3-postgres");
    }
}
