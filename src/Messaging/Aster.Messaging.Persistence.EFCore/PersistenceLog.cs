using Microsoft.Extensions.Logging;

namespace Aster.Messaging.Persistence.EntityFrameworkCore;

internal static partial class PersistenceLog
{
    [LoggerMessage(
        EventId = 2009,
        Level = LogLevel.Debug,
        Message = "Inbox suppressed duplicate message {MessageId} of type '{MessageType}' for endpoint '{EndpointName}' on transport '{TransportName}'.")]
    public static partial void InboxDuplicateSuppressed(ILogger logger, string messageId, string messageType, string endpointName, string transportName);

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
}
