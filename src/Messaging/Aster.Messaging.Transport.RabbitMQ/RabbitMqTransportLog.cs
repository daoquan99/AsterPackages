using Microsoft.Extensions.Logging;

namespace Aster.Messaging.Transport.RabbitMQ;

/// <summary>
/// Safe structured logging definitions for <see cref="RabbitMqTransport"/>.
/// Never logs message payloads, connection URIs, or credentials.
/// </summary>
internal static partial class RabbitMqTransportLog
{
    [LoggerMessage(
        EventId = 4001,
        Level = LogLevel.Warning,
        Message = "RabbitMQ transport '{TransportName}' connection attempt {Attempt} failed ({ExceptionType}, inner='{InnerExceptionType}'); retrying in {DelayMs} ms.")]
    public static partial void ConnectAttemptFailed(
        ILogger logger,
        string transportName,
        int attempt,
        string exceptionType,
        string innerExceptionType,
        double delayMs);

    [LoggerMessage(
        EventId = 4002,
        Level = LogLevel.Information,
        Message = "RabbitMQ transport '{TransportName}' connected to broker.")]
    public static partial void Connected(ILogger logger, string transportName);

    [LoggerMessage(
        EventId = 4003,
        Level = LogLevel.Critical,
        Message = "RabbitMQ transport '{TransportName}' lost broker connection with AutomaticRecovery disabled (replyCode={ReplyCode}); transport transitioned to Faulted.")]
    public static partial void ConnectionFaulted(ILogger logger, string transportName, ushort replyCode);

    [LoggerMessage(
        EventId = 4004,
        Level = LogLevel.Information,
        Message = "RabbitMQ transport '{TransportName}' recovered broker connection.")]
    public static partial void ConnectionRecovered(ILogger logger, string transportName);

    [LoggerMessage(
        EventId = 4005,
        Level = LogLevel.Warning,
        Message = "Message '{MessageId}' of type '{MessageType}' on transport '{TransportName}' endpoint '{EndpointName}' was dead-lettered (reason='{Reason}', exceptionType='{ExceptionType}').")]
    public static partial void MessageDeadLettered(
        ILogger logger,
        string transportName,
        string endpointName,
        string messageId,
        string messageType,
        string reason,
        string? exceptionType);

    [LoggerMessage(
        EventId = 4006,
        Level = LogLevel.Information,
        Message = "Message '{MessageId}' of type '{MessageType}' on transport '{TransportName}' endpoint '{EndpointName}' was abandoned due to transport shutdown and requeued.")]
    public static partial void MessageAbandoned(
        ILogger logger,
        string transportName,
        string endpointName,
        string messageId,
        string messageType);

    [LoggerMessage(
        EventId = 4007,
        Level = LogLevel.Error,
        Message = "Dead-letter republish failed on transport '{TransportName}' endpoint '{EndpointName}' ({ExceptionType}); rejecting delivery without requeue so broker DLX handles it.")]
    public static partial void DeadLetterRepublishFailed(
        ILogger logger,
        string transportName,
        string endpointName,
        string? exceptionType);

    [LoggerMessage(
        EventId = 4008,
        Level = LogLevel.Error,
        Message = "Consumer channel or subscription interrupted on transport '{TransportName}' endpoint '{EndpointName}' (trigger='{Trigger}'); starting consumer recovery.")]
    public static partial void ConsumerRecoveryStarted(
        ILogger logger,
        string transportName,
        string endpointName,
        string trigger);

    [LoggerMessage(
        EventId = 4009,
        Level = LogLevel.Warning,
        Message = "Consumer recovery attempt {Attempt} failed on transport '{TransportName}' endpoint '{EndpointName}' ({ExceptionType}); retrying in {DelayMs} ms.")]
    public static partial void ConsumerRecoveryAttemptFailed(
        ILogger logger,
        string transportName,
        string endpointName,
        int attempt,
        string exceptionType,
        double delayMs);

    [LoggerMessage(
        EventId = 4010,
        Level = LogLevel.Information,
        Message = "Consumer recovered on transport '{TransportName}' endpoint '{EndpointName}'.")]
    public static partial void ConsumerRecovered(
        ILogger logger,
        string transportName,
        string endpointName);

    [LoggerMessage(
        EventId = 4011,
        Level = LogLevel.Warning,
        Message = "Publisher channel closed unexpectedly on transport '{TransportName}' (replyCode={ReplyCode}); topology cache cleared for channel recreation.")]
    public static partial void PublisherChannelShutdown(
        ILogger logger,
        string transportName,
        ushort replyCode);

    [LoggerMessage(
        EventId = 4012,
        Level = LogLevel.Warning,
        Message = "Message '{MessageId}' on transport '{TransportName}' endpoint '{EndpointName}' was handled successfully, but broker ACK failed ({ExceptionType}); message was not dead-lettered and may be redelivered by broker.")]
    public static partial void MessageAckFailed(
        ILogger logger,
        string transportName,
        string endpointName,
        string messageId,
        string exceptionType);

    [LoggerMessage(
        EventId = 4013,
        Level = LogLevel.Warning,
        Message = "Background topology provision attempt {Attempt} failed on transport '{TransportName}' endpoint '{EndpointName}' ({ExceptionType}); retrying in {DelayMs} ms.")]
    public static partial void EndpointProvisionAttemptFailed(
        ILogger logger,
        string transportName,
        string endpointName,
        int attempt,
        string exceptionType,
        double delayMs);

    [LoggerMessage(
        EventId = 4014,
        Level = LogLevel.Error,
        Message = "Topology configuration error on transport '{TransportName}' endpoint '{EndpointName}': existing broker queue or exchange has incompatible arguments (406 PRECONDITION_FAILED); stopping background retries for this endpoint.")]
    public static partial void EndpointConfigurationError(
        ILogger logger,
        string transportName,
        string endpointName);

    [LoggerMessage(
        EventId = 4015,
        Level = LogLevel.Warning,
        Message = "Message '{MessageId}' on transport '{TransportName}' endpoint '{EndpointName}' exceeds the maximum size ({SizeBytes} > {MaxSizeBytes} bytes); rejected without requeue so the broker dead-letters the original message intact (see x-death).")]
    public static partial void OversizedMessageRejected(
        ILogger logger,
        string transportName,
        string endpointName,
        string messageId,
        int sizeBytes,
        int maxSizeBytes);

    [LoggerMessage(
        EventId = 4016,
        Level = LogLevel.Information,
        Message = "RabbitMQ transport '{TransportName}' consumer connection connected to broker.")]
    public static partial void ConsumerConnectionConnected(ILogger logger, string transportName);

    [LoggerMessage(
        EventId = 4017,
        Level = LogLevel.Information,
        Message = "RabbitMQ transport '{TransportName}' recovered consumer connection.")]
    public static partial void ConsumerConnectionRecovered(ILogger logger, string transportName);

    [LoggerMessage(
        EventId = 4018,
        Level = LogLevel.Warning,
        Message = "RabbitMQ transport '{TransportName}' publish connection was blocked by the broker (reason='{Reason}'); pausing durable consumers.")]
    public static partial void PublishConnectionBlocked(ILogger logger, string transportName, string reason);

    [LoggerMessage(
        EventId = 4019,
        Level = LogLevel.Information,
        Message = "RabbitMQ transport '{TransportName}' publish connection was unblocked by the broker; resuming durable consumers.")]
    public static partial void PublishConnectionUnblocked(ILogger logger, string transportName);

    [LoggerMessage(
        EventId = 4020,
        Level = LogLevel.Warning,
        Message = "RabbitMQ transport '{TransportName}' configures {PublisherChannelCount} publisher channels plus {DeadLetterChannelCount} dead-letter channels, exceeding negotiated broker channel_max ({ChannelMax}); concurrent operations may encounter ChannelAllocationException.")]
    public static partial void PublisherChannelsExceedBrokerChannelMax(
        ILogger logger,
        string transportName,
        int publisherChannelCount,
        int deadLetterChannelCount,
        ushort channelMax);

    [LoggerMessage(
        EventId = 4021,
        Level = LogLevel.Debug,
        Message = "ChannelAckBatcher counter drift reconciled on transport '{TransportName}' endpoint '{EndpointName}' (expectedAboveWatermark={ExpectedCount}, drained={DrainedCount}).")]
    public static partial void AckBatcherCounterDrift(
        ILogger logger,
        string transportName,
        string endpointName,
        int expectedCount,
        int drainedCount);

    [LoggerMessage(
        EventId = 4022,
        Level = LogLevel.Warning,
        Message = "Durable consumer on transport '{TransportName}' endpoint '{EndpointName}' paused because publish connection is unavailable or blocked.")]
    public static partial void DurableConsumerPausedForPublishUnavailable(
        ILogger logger,
        string transportName,
        string endpointName);

    [LoggerMessage(
        EventId = 4023,
        Level = LogLevel.Information,
        Message = "Durable consumer on transport '{TransportName}' endpoint '{EndpointName}' resumed after publish connection became available.")]
    public static partial void DurableConsumerResumedAfterPublishAvailable(
        ILogger logger,
        string transportName,
        string endpointName);

    [LoggerMessage(
        EventId = 4024,
        Level = LogLevel.Information,
        Message = "Automatic consumer prefetch on transport '{TransportName}' endpoint '{EndpointName}' was capped by ConsumerPrefetchMemoryBudgetBytes from {DesiredPrefetch} to {EffectivePrefetch} (budgetBytes={BudgetBytes}, maxMessageSizeBytes={MaxMessageSizeBytes}).")]
    public static partial void ConsumerPrefetchCappedByMemoryBudget(
        ILogger logger,
        string transportName,
        string endpointName,
        int desiredPrefetch,
        ushort effectivePrefetch,
        long budgetBytes,
        int maxMessageSizeBytes);

    [LoggerMessage(
        EventId = 4025,
        Level = LogLevel.Debug,
        Message = "Consumer channel opened on transport '{TransportName}' endpoint '{EndpointName}' with effective prefetch {EffectivePrefetch} (source='{Source}').")]
    public static partial void ConsumerEffectivePrefetch(
        ILogger logger,
        string transportName,
        string endpointName,
        ushort effectivePrefetch,
        string source);

    private const int MaxLoggedValueLength = 128;

    /// <summary>
    /// Sanitizes a broker-supplied (untrusted) value for logging: truncates it and replaces control characters to prevent log forging.
    /// </summary>
    public static string SanitizeForLog(string? value)
    {
        if (string.IsNullOrEmpty(value))
        {
            return string.Empty;
        }

        var length = Math.Min(value.Length, MaxLoggedValueLength);
        var needsCopy = length < value.Length;
        for (var i = 0; i < length && !needsCopy; i++)
        {
            needsCopy = char.IsControl(value[i]);
        }

        if (!needsCopy)
        {
            return value;
        }

        return string.Create(length, value, static (span, source) =>
        {
            for (var i = 0; i < span.Length; i++)
            {
                var ch = source[i];
                span[i] = char.IsControl(ch) ? '?' : ch;
            }
        });
    }
}