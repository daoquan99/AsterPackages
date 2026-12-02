using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Messaging.Persistence.PostgreSql;

internal sealed record AsterPostgreSqlMessagingSchemaOptions(string Schema);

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
    /// <exception cref="ArgumentNullException"><paramref name="services"/> is <see langword="null"/>.</exception>
    /// <exception cref="NotSupportedException">The configured schema is not <c>"messaging"</c>.</exception>
    public static async Task MigrateAsync(IServiceProvider services, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(services);

        var schemaOptions = services.GetService<AsterPostgreSqlMessagingSchemaOptions>();
        var schema = schemaOptions?.Schema ?? PostgreSqlSchemaValidation.DefaultSchema;
        if (!string.Equals(schema, PostgreSqlSchemaValidation.DefaultSchema, StringComparison.Ordinal))
        {
            throw new NotSupportedException(
                $"ASTER Messaging v1 PostgreSQL schema migrations only support the '{PostgreSqlSchemaValidation.DefaultSchema}' schema (configured: '{schema}').");
        }

        var scope = services.CreateAsyncScope();
        await using (scope.ConfigureAwait(false))
        {
            var dbContext = scope.ServiceProvider.GetRequiredService<AsterPostgreSqlMessagingSchemaDbContext>();
            await dbContext.Database.MigrateAsync(cancellationToken).ConfigureAwait(false);
        }
    }
}
