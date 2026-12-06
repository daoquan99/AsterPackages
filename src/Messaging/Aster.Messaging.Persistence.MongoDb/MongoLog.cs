using Microsoft.Extensions.Logging;

namespace Aster.Messaging.Persistence.MongoDb;

internal static partial class MongoLog
{
    [LoggerMessage(
        EventId = 3201,
        Level = LogLevel.Warning,
        Message = "MongoDB ProcessedInboxRetention ({RetentionSeconds}s) is shorter than ReplayHorizon ({HorizonSeconds}s); messages replayed after retention expiry may be reprocessed.")]
    public static partial void InboxRetentionShorterThanHorizon(ILogger logger, double retentionSeconds, double horizonSeconds);

    [LoggerMessage(
        EventId = 3601,
        Level = LogLevel.Error,
        Message = "MongoDB database '{DatabaseName}' is running on a standalone topology that does not support multi-document transactions; a replica set or sharded cluster is required.")]
    public static partial void StandaloneTopologyNotSupported(ILogger logger, string databaseName);

    [LoggerMessage(
        EventId = 3602,
        Level = LogLevel.Warning,
        Message = "Updated MongoDB TTL index '{IndexName}' on collection '{CollectionName}' in database '{DatabaseName}' to expireAfterSeconds={ExpireAfterSeconds}.")]
    public static partial void TtlIndexModified(ILogger logger, string indexName, string collectionName, string databaseName, long expireAfterSeconds);

    [LoggerMessage(
        EventId = 3603,
        Level = LogLevel.Error,
        Message = "Required MongoDB index '{IndexName}' is missing or mismatched on collection '{CollectionName}' in database '{DatabaseName}' while CreateIndexes is false. Provision the required index before startup or set CreateIndexes = true.")]
    public static partial void RequiredIndexMissing(ILogger logger, string indexName, string collectionName, string databaseName);

    [LoggerMessage(
        EventId = 3604,
        Level = LogLevel.Warning,
        Message = "Inbox consumer '{ConsumerType}' has AttemptTimeout {AttemptTimeoutSeconds:F1}s exceeding 50s safety threshold for MongoDB's default 60s transactionLifetimeLimitSeconds.")]
    public static partial void AttemptTimeoutExceedsSafeTransactionWindow(ILogger logger, string consumerType, double attemptTimeoutSeconds);

    [LoggerMessage(
        EventId = 3605,
        Level = LogLevel.Error,
        Message = "MongoDB persistence registration '{FeatureName}' requires AddAsterMongoMessaging to be registered first.")]
    public static partial void MissingMongoMessagingRegistration(ILogger logger, string featureName);

    [LoggerMessage(
        EventId = 3606,
        Level = LogLevel.Error,
        Message = "Required MongoDB claim index '{IndexName}' does not match the expected key or partial filter definition.")]
    public static partial void ClaimIndexDefinitionMismatch(ILogger logger, string indexName);

    [LoggerMessage(
        EventId = 3607,
        Level = LogLevel.Warning,
        Message = "Existing MongoDB index '{IndexName}' does not match the expected key or partial filter definition.")]
    public static partial void IndexDefinitionMismatchWarning(ILogger logger, string indexName);

    [LoggerMessage(
        EventId = 3608,
        Level = LogLevel.Warning,
        Message = "Legacy MongoDB outbox claim index '{LegacyIndexName}' exists on collection '{CollectionName}' alongside '{ReplacementIndexName}'. Consider dropping '{LegacyIndexName}' after verifying upgrade to avoid redundant index write overhead.")]
    public static partial void LegacyClaimIndexPresent(ILogger logger, string legacyIndexName, string collectionName, string replacementIndexName);

    [LoggerMessage(
        EventId = 3609,
        Level = LogLevel.Error,
        Message = "MongoDB TTL index '{IndexName}' does not match the expected key or partial filter definition.")]
    public static partial void TtlIndexDefinitionMismatch(ILogger logger, string indexName);

    [LoggerMessage(
        EventId = 3610,
        Level = LogLevel.Debug,
        Message = "Duplicate delivery suppressed by MongoDB inbox for consumer '{ConsumerType}'.")]
    public static partial void InboxDuplicateSuppressed(ILogger logger, string consumerType);

    [LoggerMessage(
        EventId = 3611,
        Level = LogLevel.Warning,
        Message = "Retrying MongoDB inbox CommitTransaction after UnknownTransactionCommitResult (attempt {Attempt}/{MaxAttempts}).")]
    public static partial void InboxCommitRetry(ILogger logger, int attempt, int maxAttempts);

    [LoggerMessage(
        EventId = 3612,
        Level = LogLevel.Warning,
        Message = "Retrying MongoDB outbox CancelScheduled CommitTransaction after UnknownTransactionCommitResult (attempt {Attempt}/{MaxAttempts}).")]
    public static partial void OutboxCancelCommitRetry(ILogger logger, int attempt, int maxAttempts);

    [LoggerMessage(
        EventId = 3613,
        Level = LogLevel.Warning,
        Message = "Recorded {SkippedCount} non-UUID binary _id skip event(s) in MongoDB outbox collection '{CollectionName}'; inspect and remediate out-of-band.")]
    public static partial void SkippedNonUuidOutboxDocumentsWarning(ILogger logger, string collectionName, long skippedCount);
}
