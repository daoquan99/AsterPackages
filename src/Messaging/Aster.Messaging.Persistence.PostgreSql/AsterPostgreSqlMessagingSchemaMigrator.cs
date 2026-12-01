namespace Aster.Messaging.Persistence.PostgreSql;

/// <summary>
/// Explicit migration runner for <see cref="AsterPostgreSqlMessagingSchemaDbContext"/>.
/// Migrations are never applied automatically on startup; applications call <see cref="MigrateAsync"/> deliberately.
/// </summary>
public static class AsterPostgreSqlMessagingSchemaMigrator
{
    /// <summary>
    /// Applies pending EF Core migrations for <see cref="AsterPostgreSqlMessagingSchemaDbContext"/> against the configured PostgreSQL database.
    /// </summary>
    /// <param name="services">The application <see cref="IServiceProvider"/> containing <see cref="AsterPostgreSqlMessagingSchemaDbContext"/>.</param>
    /// <param name="cancellationToken">A token to observe while applying migrations.</param>
    /// <returns>A task representing the asynchronous migration operation.</returns>
    public static Task MigrateAsync(IServiceProvider services, CancellationToken cancellationToken = default)
    {
        throw new NotImplementedException("Planned: w3-postgres");
    }
}
