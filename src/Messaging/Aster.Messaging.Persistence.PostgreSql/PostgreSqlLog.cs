using Microsoft.Extensions.Logging;

namespace Aster.Messaging.Persistence.PostgreSql;

internal static partial class PostgreSqlLog
{
    [LoggerMessage(
        EventId = 3501,
        Level = LogLevel.Error,
        Message = "PostgreSQL messaging schema migration is not applied for schema '{Schema}'. Run AsterPostgreSqlMessagingSchemaMigrator.")]
    public static partial void MigrationNotApplied(ILogger logger, string schema);

    [LoggerMessage(
        EventId = 3502,
        Level = LogLevel.Error,
        Message = "Module DbContext '{ContextName}' database target does not match the configured PostgreSQL messaging store.")]
    public static partial void DatabaseTargetMismatch(ILogger logger, string contextName);

    [LoggerMessage(
        EventId = 3503,
        Level = LogLevel.Warning,
        Message = "PostgreSQL transient transaction conflict (SqlState '{SqlState}') encountered; retrying attempt {Attempt} of {MaxRetries}.")]
    public static partial void RetryingTransientConflict(ILogger logger, string sqlState, int attempt, int maxRetries);

    [LoggerMessage(
        EventId = 3504,
        Level = LogLevel.Warning,
        Message = "Include Error Detail was forced to false or is missing explicit false on '{TargetName}' to prevent PostgreSQL error detail leakage.")]
    public static partial void IncludeErrorDetailForcedFalse(ILogger logger, string targetName);
}
