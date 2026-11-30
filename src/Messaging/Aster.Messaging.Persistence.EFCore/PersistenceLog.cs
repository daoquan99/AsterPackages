using Microsoft.Extensions.Logging;

namespace Aster.Messaging.Persistence.EntityFrameworkCore;

internal static partial class PersistenceLog
{
    [LoggerMessage(
        EventId = 2001,
        Level = LogLevel.Warning,
        Message = "Outbox delivery {DeliveryId} on transport '{TransportName}' lost its lease during {Operation}; skipping.")]
    public static partial void LeaseLost(ILogger logger, Guid deliveryId, string transportName, string operation);

    [LoggerMessage(
        EventId = 2002,
        Level = LogLevel.Error,
        Message = "Outbox delivery {DeliveryId} on transport '{TransportName}' was confirmed by transport but MarkPublished failed with {ExceptionType}; leaving lease to expire (at-least-once duplicate possible).")]
    public static partial void MarkPublishedFailed(ILogger logger, Guid deliveryId, string transportName, string exceptionType);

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
        EventId = 2009,
        Level = LogLevel.Debug,
        Message = "Inbox suppressed duplicate message {MessageId} of type '{MessageType}' for endpoint '{EndpointName}' on transport '{TransportName}'.")]
    public static partial void InboxDuplicateSuppressed(ILogger logger, string messageId, string messageType, string endpointName, string transportName);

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
        EventId = 3005,
        Level = LogLevel.Warning,
        Message = "Inbox DbContext '{DbContextType}' uses a retrying EF Core execution strategy while consumer '{ConsumerType}' on endpoint '{EndpointName}' has MaxAttempts > 1 ({MaxAttempts}); effective attempts = MaxAttempts × (1 + provider retries).")]
    public static partial void InboxRetryingExecutionStrategyConflict(
        ILogger logger,
        string dbContextType,
        string? consumerType,
        string endpointName,
        string maxAttempts);

    [LoggerMessage(
        EventId = 3200,
        Level = LogLevel.Information,
        Message = "Messaging persistence cleanup is disabled via MessagingCleanupOptions.Enabled=false.")]
    public static partial void CleanupDisabled(ILogger logger);

    [LoggerMessage(
        EventId = 3201,
        Level = LogLevel.Warning,
        Message = "MessagingCleanupOptions.ProcessedInboxRetention ({RetentionSeconds}s) is shorter than the effective redelivery and replay horizon ({HorizonSeconds}s); duplicate suppression may miss replayed or redelivered messages.")]
    public static partial void InboxRetentionBelowHorizon(ILogger logger, long retentionSeconds, long horizonSeconds);

    [LoggerMessage(
        EventId = 3202,
        Level = LogLevel.Warning,
        Message = "Messaging cleanup aborted batch due to repeated database deadlock ({ExceptionType}); will retry on the next interval.")]
    public static partial void CleanupDeadlockExhausted(ILogger logger, string exceptionType);

    [LoggerMessage(
        EventId = 3203,
        Level = LogLevel.Error,
        Message = "Messaging cleanup sweep failed with {ExceptionType}; will retry on the next interval.")]
    public static partial void CleanupSweepFailed(ILogger logger, string exceptionType);

    [LoggerMessage(
        EventId = 3204,
        Level = LogLevel.Warning,
        Message = "Outbox dispatcher failed to refresh outbox statistics snapshot with {ExceptionType}.")]
    public static partial void OutboxStatisticsRefreshFailed(ILogger logger, string exceptionType);
}
