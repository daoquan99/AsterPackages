using Microsoft.Extensions.Logging;

namespace Aster.Messaging.Persistence.Dapper;

internal static partial class DapperLog
{
    [LoggerMessage(
        EventId = 3701,
        Level = LogLevel.Critical,
        Message = "Dapper {ProviderName} schema validation failed for schema '{Schema}' ({IssueCount} issue(s)): {Summary}")]
    public static partial void StartupValidationFailed(ILogger logger, string providerName, string schema, int issueCount, string summary);

    [LoggerMessage(
        EventId = 3702,
        Level = LogLevel.Information,
        Message = "Dapper {ProviderName} schema validation passed for schema '{Schema}'.")]
    public static partial void StartupValidationSucceeded(ILogger logger, string providerName, string schema);

    [LoggerMessage(
        EventId = 3703,
        Level = LogLevel.Information,
        Message = "Dapper {ProviderName} schema initializer ensured messaging tables and indexes in schema '{Schema}'.")]
    public static partial void SchemaInitialized(ILogger logger, string providerName, string schema);

    [LoggerMessage(
        EventId = 3704,
        Level = LogLevel.Warning,
        Message = "PostgreSQL connection string omitted 'Include Error Detail=false' or enabled detailed errors; forcing 'Include Error Detail=false' and 'Enlist=false' to avoid leaking row values in error messages.")]
    public static partial void PostgreSqlErrorDetailForcedOff(ILogger logger);

    [LoggerMessage(
        EventId = 3705,
        Level = LogLevel.Information,
        Message = "Dapper inbox skipped duplicate message '{MessageId}' on transport '{TransportName}' for consumer '{ConsumerName}'.")]
    public static partial void InboxDuplicateSkipped(ILogger logger, string messageId, string transportName, string consumerName);

    [LoggerMessage(
        EventId = 3706,
        Level = LogLevel.Warning,
        Message = "Dapper {ProviderName} transient conflict during '{Operation}' (attempt {Attempt}); retrying after {DelayMs}ms.")]
    public static partial void TransientConflictRetried(ILogger logger, string providerName, string operation, int attempt, int delayMs);

    [LoggerMessage(
        EventId = 3707,
        Level = LogLevel.Error,
        Message = "Dapper {ProviderName} transient conflict retries exhausted during '{Operation}' after {Attempts} attempt(s).")]
    public static partial void TransientConflictExhausted(ILogger logger, string providerName, string operation, int attempts);

    [LoggerMessage(
        EventId = 3708,
        Level = LogLevel.Warning,
        Message = "Dapper {ProviderName} outbox batch enqueue ({DeliveryCount} deliveries) fell back to parameterized multi-row INSERT because {Reason}.")]
    public static partial void BulkInsertFallback(ILogger logger, string providerName, int deliveryCount, string reason);

    [LoggerMessage(
        EventId = 3709,
        Level = LogLevel.Debug,
        Message = "Dapper {ProviderName} bulk-inserted {MessageCount} outbox message(s) and {DeliveryCount} delivery row(s).")]
    public static partial void BulkInsertCompleted(ILogger logger, string providerName, int messageCount, int deliveryCount);

    [LoggerMessage(
        EventId = 3710,
        Level = LogLevel.Information,
        Message = "Dapper messaging cleanup service started (interval: {IntervalSeconds}s, batchSize: {BatchSize}).")]
    public static partial void CleanupStarted(ILogger logger, double intervalSeconds, int batchSize);

    [LoggerMessage(
        EventId = 3711,
        Level = LogLevel.Debug,
        Message = "Dapper messaging cleanup sweep deleted {OutboxCount} outbox, {InboxCount} inbox, and {SagaCount} saga record(s).")]
    public static partial void CleanupSweepCompleted(ILogger logger, int outboxCount, int inboxCount, int sagaCount);

    [LoggerMessage(
        EventId = 3712,
        Level = LogLevel.Warning,
        Message = "Dapper messaging cleanup sweep deferred after database deadlock retries were exhausted.")]
    public static partial void CleanupDeferredDeadlock(ILogger logger);

    [LoggerMessage(
        EventId = 3713,
        Level = LogLevel.Error,
        Message = "Dapper messaging cleanup sweep failed with {ExceptionType}.")]
    public static partial void CleanupFailed(ILogger logger, string exceptionType);

    [LoggerMessage(
        EventId = 3714,
        Level = LogLevel.Information,
        Message = "Dapper messaging cleanup service is disabled via AsterDapperCleanupOptions.Enabled=false.")]
    public static partial void CleanupDisabled(ILogger logger);

    [LoggerMessage(
        EventId = 3715,
        Level = LogLevel.Debug,
        Message = "Dapper {ProviderName} startup schema validation skipped (ValidateSchemaOnStartup=false).")]
    public static partial void StartupValidationSkipped(ILogger logger, string providerName);

    [LoggerMessage(
        EventId = 3716,
        Level = LogLevel.Warning,
        Message = "ProcessedInboxRetention ({InboxRetentionSeconds}s) is shorter than the effective replay horizon ({EffectiveHorizonSeconds}s). Duplicate messages redelivered after inbox cleanup may re-execute consumers.")]
    public static partial void InboxRetentionBelowHorizon(ILogger logger, long inboxRetentionSeconds, long effectiveHorizonSeconds);

    [LoggerMessage(
        EventId = 3717,
        Level = LogLevel.Warning,
        Message = "AddAsterDapperSagaStore is registered without AddAsterDapperInbox. Register the Dapper transactional inbox for at-least-once consumer idempotency with sagas.")]
    public static partial void SagaStoreWithoutInbox(ILogger logger);
}
