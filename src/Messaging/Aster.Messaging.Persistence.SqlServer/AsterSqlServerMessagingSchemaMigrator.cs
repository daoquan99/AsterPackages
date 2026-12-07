using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Messaging.Persistence.SqlServer;

internal sealed record AsterMessagingSchemaOptions(string Schema);

/// <summary>
/// Explicit migration runner for <see cref="AsterMessagingSchemaDbContext"/>.
/// Migrations are never executed automatically on startup; applications invoke <see cref="MigrateAsync"/> deliberately.
/// </summary>
public static class AsterSqlServerMessagingSchemaMigrator
{
    /// <summary>
    /// Applies pending EF Core migrations for <see cref="AsterMessagingSchemaDbContext"/> against the configured SQL Server database.
    /// In v1, only the <c>"messaging"</c> schema is supported for migrations.
    /// </summary>
    /// <param name="services">The application <see cref="IServiceProvider"/> containing <see cref="AsterMessagingSchemaDbContext"/>.</param>
    /// <param name="cancellationToken">A token to observe while applying migrations.</param>
    /// <returns>A task representing the asynchronous migration operation.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> is <see langword="null"/>.</exception>
    /// <exception cref="NotSupportedException">The configured schema is not <c>"messaging"</c>.</exception>
    public static async Task MigrateAsync(IServiceProvider services, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(services);

        var schemaOptions = services.GetService<AsterMessagingSchemaOptions>();
        var schema = schemaOptions?.Schema ?? SqlServerSchemaValidation.DefaultSchema;
        if (!string.Equals(schema, SqlServerSchemaValidation.DefaultSchema, StringComparison.Ordinal))
        {
            throw new NotSupportedException(
                $"ASTER Messaging v1 schema migrations only support the '{SqlServerSchemaValidation.DefaultSchema}' schema (configured: '{schema}').");
        }

        var scope = services.CreateAsyncScope();
        await using (scope.ConfigureAwait(false))
        {
            var dbContext = scope.ServiceProvider.GetRequiredService<AsterMessagingSchemaDbContext>();
            await dbContext.Database.MigrateAsync(cancellationToken).ConfigureAwait(false);
        }
    }
}
