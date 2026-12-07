using System.ComponentModel;

namespace Aster.Messaging.Persistence.SqlServer;

/// <summary>
/// Obsolete alias for <see cref="AsterSqlServerMessagingSchemaMigrator"/>. This alias will be removed in 2.0.
/// </summary>
[Obsolete("Use AsterSqlServerMessagingSchemaMigrator. This alias will be removed in 2.0.")]
[EditorBrowsable(EditorBrowsableState.Never)]
public static class AsterMessagingSchemaMigrator
{
    /// <summary>
    /// Obsolete alias for <see cref="AsterSqlServerMessagingSchemaMigrator.MigrateAsync(IServiceProvider, CancellationToken)"/>. This alias will be removed in 2.0.
    /// </summary>
    /// <param name="services">The application <see cref="IServiceProvider"/> containing <see cref="AsterMessagingSchemaDbContext"/>.</param>
    /// <param name="cancellationToken">A token to observe while applying migrations.</param>
    /// <returns>A task representing the asynchronous migration operation.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> is <see langword="null"/>.</exception>
    /// <exception cref="NotSupportedException">The configured schema is not <c>"messaging"</c>.</exception>
    public static Task MigrateAsync(IServiceProvider services, CancellationToken cancellationToken = default) =>
        AsterSqlServerMessagingSchemaMigrator.MigrateAsync(services, cancellationToken);
}
