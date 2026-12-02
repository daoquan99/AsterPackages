using System.Text;
using Microsoft.Extensions.Logging;

namespace Aster.Messaging.Transport.Redis;

internal static partial class RedisTransportLog
{
    public static string SanitizeForLog(string? value)
    {
        if (string.IsNullOrEmpty(value))
        {
            return string.Empty;
        }

        var len = Math.Min(value.Length, 256);
        var sb = new StringBuilder(len);
        for (var i = 0; i < len; i++)
        {
            var c = value[i];
            sb.Append(char.IsControl(c) ? '_' : c);
        }

        return sb.ToString();
    }

    [LoggerMessage(
        EventId = 2801,
        Level = LogLevel.Information,
        Message = "Redis transport '{TransportName}' connection state transitioned to '{State}'.")]
    public static partial void ConnectionStateChanged(
        ILogger logger,
        string transportName,
        string state);

    [LoggerMessage(
        EventId = 2802,
        Level = LogLevel.Warning,
        Message = "Redis transport '{TransportName}' detected maxmemory-policy '{Policy}' instead of 'noeviction'; streams may lose unacknowledged messages under memory pressure.")]
    public static partial void EvictionPolicyUnsafe(
        ILogger logger,
        string transportName,
        string policy);

    [LoggerMessage(
        EventId = 2803,
        Level = LogLevel.Warning,
        Message = "Redis transport '{TransportName}' could not verify server maxmemory-policy ({Reason}); health is marked degraded until verified.")]
    public static partial void EvictionPolicyUnknown(
        ILogger logger,
        string transportName,
        string reason);

    [LoggerMessage(
        EventId = 2804,
        Level = LogLevel.Warning,
        Message = "Redis transport '{TransportName}' consumer on endpoint '{EndpointName}' failed to acknowledge message '{MessageId}' ({ExceptionType}).")]
    public static partial void AckFailed(
        ILogger logger,
        string transportName,
        string endpointName,
        string messageId,
        string exceptionType);

    [LoggerMessage(
        EventId = 2805,
        Level = LogLevel.Information,
        Message = "Redis transport '{TransportName}' consumer on endpoint '{EndpointName}' abandoned message '{MessageId}' ({Reason}).")]
    public static partial void MessageAbandoned(
        ILogger logger,
        string transportName,
        string endpointName,
        string messageId,
        string reason);

    [LoggerMessage(
        EventId = 2806,
        Level = LogLevel.Warning,
        Message = "Redis transport '{TransportName}' consumer loop on endpoint '{EndpointName}' encountered '{ExceptionType}'.")]
    public static partial void ConsumerLoopError(
        ILogger logger,
        string transportName,
        string endpointName,
        string exceptionType);

    [LoggerMessage(
        EventId = 2807,
        Level = LogLevel.Information,
        Message = "Redis transport '{TransportName}' deleted idle empty consumer from group '{EndpointName}'.")]
    public static partial void IdleConsumerDeleted(
        ILogger logger,
        string transportName,
        string endpointName);

    [LoggerMessage(
        EventId = 2808,
        Level = LogLevel.Warning,
        Message = "Redis transport '{TransportName}' health ping failed ({ExceptionType}).")]
    public static partial void HealthPingFailed(
        ILogger logger,
        string transportName,
        string exceptionType);

    [LoggerMessage(
        EventId = 2809,
        Level = LogLevel.Warning,
        Message = "Redis transport '{TransportName}' background maintenance step '{StepName}' failed ({ExceptionType}).")]
    public static partial void BackgroundMaintenanceStepFailed(
        ILogger logger,
        string transportName,
        string stepName,
        string exceptionType);

    [LoggerMessage(
        EventId = 2810,
        Level = LogLevel.Warning,
        Message = "Redis transport '{TransportName}' dead-lettered message '{MessageId}' on endpoint '{EndpointName}' with reason '{Reason}' ({ExceptionType}).")]
    public static partial void MessageDeadLettered(
        ILogger logger,
        string transportName,
        string endpointName,
        string messageId,
        string reason,
        string? exceptionType);

    [LoggerMessage(
        EventId = 2811,
        Level = LogLevel.Warning,
        Message = "Redis transport '{TransportName}' failed writing to dead-letter stream for endpoint '{EndpointName}' message '{MessageId}' ({ExceptionType}); retrying with backoff.")]
    public static partial void DeadLetterWriteFailed(
        ILogger logger,
        string transportName,
        string endpointName,
        string messageId,
        string exceptionType);

    [LoggerMessage(
        EventId = 2812,
        Level = LogLevel.Warning,
        Message = "Redis transport '{TransportName}' consumer on endpoint '{EndpointName}' detected missing consumer group (NOGROUP); attempting recreation.")]
    public static partial void ConsumerGroupMissing(
        ILogger logger,
        string transportName,
        string endpointName);

    [LoggerMessage(
        EventId = 2813,
        Level = LogLevel.Warning,
        Message = "Redis transport '{TransportName}' failed to recreate consumer group for endpoint '{EndpointName}' ({ExceptionType}).")]
    public static partial void ConsumerGroupRecreateFailed(
        ILogger logger,
        string transportName,
        string endpointName,
        string exceptionType);

    [LoggerMessage(
        EventId = 2820,
        Level = LogLevel.Debug,
        Message = "Redis transport '{TransportName}' trim sweep checked {StreamsChecked} stream(s) and deleted {DeletedCount} entry(ies).")]
    public static partial void TrimCompleted(
        ILogger logger,
        string transportName,
        int streamsChecked,
        int deletedCount);

    [LoggerMessage(
        EventId = 2821,
        Level = LogLevel.Warning,
        Message = "Redis transport '{TransportName}' best-effort dead-letter trim failed for endpoint '{EndpointName}' ({ExceptionType}).")]
    public static partial void DeadLetterTrimFailed(
        ILogger logger,
        string transportName,
        string endpointName,
        string exceptionType);

    [LoggerMessage(
        EventId = 2830,
        Level = LogLevel.Information,
        Message = "Redis transport '{TransportName}' auto-claimed {ClaimedCount} pending message(s) for endpoint '{EndpointName}'.")]
    public static partial void AutoClaimCompleted(
        ILogger logger,
        string transportName,
        string endpointName,
        int claimedCount);

    [LoggerMessage(
        EventId = 2831,
        Level = LogLevel.Warning,
        Message = "Redis transport '{TransportName}' could not determine delivery count from XPENDING for reclaimed entry on endpoint '{EndpointName}'; using safe bound {FallbackCount}.")]
    public static partial void DeliveryCountLookupMissing(
        ILogger logger,
        string transportName,
        string endpointName,
        int fallbackCount);
}
