using Microsoft.Extensions.Logging;

namespace Aster.Messaging.Persistence.EntityFrameworkCore;

internal static partial class OutboxDispatcherLog
{
    [LoggerMessage(
        EventId = 2001,
        Level = LogLevel.Warning,
        Message = "Outbox delivery {DeliveryId} on transport '{TransportName}' lost its lease during {Operation}; skipping.")]
    public static partial void LeaseLost(ILogger logger, Guid deliveryId, string transportName, string operation);

    [LoggerMessage(
        EventId = 2002,
        Level = LogLevel.Error,
        Message = "Outbox delivery {DeliveryId} on transport '{TransportName}' was confirmed by transport but MarkPublished failed ({Reason}) with {ExceptionType}; leaving lease to expire (at-least-once duplicate possible).")]
    public static partial void MarkPublishedFailed(ILogger logger, Guid deliveryId, string transportName, string reason, string exceptionType);

    [LoggerMessage(
        EventId = 2003,
        Level = LogLevel.Warning,
        Message = "Outbox delivery {DeliveryId} on transport '{TransportName}' failed attempt {AttemptCount} with {ErrorCode}; rescheduled after {DelayMs}ms.")]
    public static partial void DeliveryRescheduled(ILogger logger, Guid deliveryId, string transportName, int attemptCount, string errorCode, long delayMs);

    [LoggerMessage(
        EventId = 2004,
        Level = LogLevel.Error,
        Message = "Outbox delivery {DeliveryId} on transport '{TransportName}' dead-lettered after {AttemptCount} attempt(s) with {ErrorCode}.")]
    public static partial void DeliveryDeadLettered(ILogger logger, Guid deliveryId, string transportName, int attemptCount, string errorCode);

    [LoggerMessage(
        EventId = 2005,
        Level = LogLevel.Warning,
        Message = "Outbox dispatcher lease budget exhausted after {ElapsedMs}ms; releasing {RemainingCount} remaining delivery lease(s).")]
    public static partial void LeaseBudgetExhausted(ILogger logger, long elapsedMs, int remainingCount);

    [LoggerMessage(
        EventId = 2006,
        Level = LogLevel.Warning,
        Message = "Outbox dispatcher transport '{TransportName}' unavailable ({ErrorCode}); releasing {RemainingCount} lease(s) without attempt penalty and backing off {BackoffMs}ms.")]
    public static partial void TransportUnavailable(ILogger logger, string transportName, string errorCode, int remainingCount, long backoffMs);

    [LoggerMessage(
        EventId = 2007,
        Level = LogLevel.Error,
        Message = "Outbox store operation failed with {ExceptionType}; backing off {BackoffMs}ms.")]
    public static partial void StoreError(ILogger logger, string exceptionType, long backoffMs);

    [LoggerMessage(
        EventId = 2008,
        Level = LogLevel.Warning,
        Message = "Failed to release lease for outbox delivery {DeliveryId} with {ExceptionType}.")]
    public static partial void ReleaseLeaseFailed(ILogger logger, Guid deliveryId, string exceptionType);

    [LoggerMessage(
        EventId = 2010,
        Level = LogLevel.Information,
        Message = "Outbox dispatcher is disabled via OutboxDispatcherOptions.Enabled=false.")]
    public static partial void DispatcherDisabled(ILogger logger);

    [LoggerMessage(
        EventId = 2011,
        Level = LogLevel.Critical,
        Message = "Outbox dispatcher cannot start because target transport(s) '{TransportNames}' do not support publisher confirms.")]
    public static partial void TransportMissingPublisherConfirms(ILogger logger, string transportNames);

    [LoggerMessage(
        EventId = 3060,
        Level = LogLevel.Information,
        Message = "Outbox dispatcher publish concurrency {Concurrency}; claim order is preserved only per (transport, PartitionKey) and only for consecutive successes; a failure releases the rest of that key.")]
    public static partial void PublishConcurrencyEnabled(ILogger logger, int concurrency);

    [LoggerMessage(
        EventId = 3061,
        Level = LogLevel.Warning,
        Message = "Outbox dispatcher MarkPublishedBatch failed ({Reason}) with {ExceptionType}; leaving buffered leases to expire (at-least-once duplicate possible).")]
    public static partial void BatchMarkFailed(ILogger logger, string reason, string exceptionType);

    [LoggerMessage(
        EventId = 3062,
        Level = LogLevel.Warning,
        Message = "Outbox dispatcher MarkPublishedBatch lost {LostCount} lease(s); skipping.")]
    public static partial void BatchMarkLeaseLost(ILogger logger, int lostCount);

    [LoggerMessage(
        EventId = 3063,
        Level = LogLevel.Warning,
        Message = "Outbox dispatcher MaxPublishConcurrency={Concurrency} ignored because store does not implement IOutboxBatchStore; falling back to sequential dispatch (1).")]
    public static partial void MissingBatchStoreFallback(ILogger logger, int concurrency);

    [LoggerMessage(
        EventId = 3064,
        Level = LogLevel.Warning,
        Message = "Outbox dispatcher received {ActualCount} batch result(s) for transport '{TransportName}' when {ExpectedCount} were expected; releasing chunk without attempt penalty.")]
    public static partial void BatchResultCountMismatch(ILogger logger, string transportName, int expectedCount, int actualCount);

    [LoggerMessage(
        EventId = 3065,
        Level = LogLevel.Debug,
        Message = "Outbox dispatcher pass {PassNumber} (concurrency={Concurrency}, claimed={ClaimedCount}, processed={ProcessedCount}, chunks={ChunkCount}): claim={ClaimMs:F1}ms, publish={PublishMs:F1}ms, mark={MarkMs:F1}ms, release={ReleaseMs:F1}ms, total={TotalMs:F1}ms.")]
    public static partial void PassDiagnostics(
        ILogger logger,
        long passNumber,
        int concurrency,
        int claimedCount,
        int processedCount,
        int chunkCount,
        double claimMs,
        double publishMs,
        double markMs,
        double releaseMs,
        double totalMs);

    [LoggerMessage(
        EventId = 3066,
        Level = LogLevel.Information,
        Message = "Outbox delivery {DeliveryId} on transport '{TransportName}' returned not-found during {Operation} retry after an earlier timed-out or interrupted attempt; outcome is unknown (likely already marked published).")]
    public static partial void MarkOutcomeUnknown(ILogger logger, Guid deliveryId, string transportName, string operation);

    [LoggerMessage(
        EventId = 3067,
        Level = LogLevel.Information,
        Message = "Outbox dispatcher MarkPublishedBatch returned {UnknownCount} delivery(s) not-found on retry after an earlier timed-out or interrupted attempt; outcome is unknown (likely already marked published).")]
    public static partial void BatchMarkOutcomeUnknown(ILogger logger, int unknownCount);

    [LoggerMessage(
        EventId = 3068,
        Level = LogLevel.Warning,
        Message = "Outbox delivery {DeliveryId} on transport '{TransportName}' failed deferred {Operation} flush with {ExceptionType}; leaving lease to expire.")]
    public static partial void DeferredFailureFlushFailed(ILogger logger, Guid deliveryId, string transportName, string operation, string exceptionType);

    [LoggerMessage(
        EventId = 3204,
        Level = LogLevel.Warning,
        Message = "Outbox dispatcher failed to refresh outbox statistics snapshot with {ExceptionType}.")]
    public static partial void OutboxStatisticsRefreshFailed(ILogger logger, string exceptionType);
}
