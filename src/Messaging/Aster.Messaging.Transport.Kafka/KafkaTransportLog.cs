using Confluent.Kafka;
using Microsoft.Extensions.Logging;

namespace Aster.Messaging.Transport.Kafka;

/// <summary>
/// Safe structured logging definitions for <see cref="KafkaTransport"/> in EventId range 2400–2599 (tech-design-p6-p9 §2.10).
/// Never logs message payloads, user headers, bootstrap servers, credentials, or raw exception messages.
/// </summary>
internal static partial class KafkaTransportLog
{
    [LoggerMessage(
        EventId = 2401,
        Level = LogLevel.Warning,
        Message = "Kafka transport '{TransportName}' metadata connect attempt {Attempt} failed (errorCode={ErrorCode}); retrying in {DelayMs} ms.")]
    public static partial void ConnectAttemptFailed(
        ILogger logger,
        string transportName,
        int attempt,
        ErrorCode errorCode,
        double delayMs);

    [LoggerMessage(
        EventId = 2402,
        Level = LogLevel.Information,
        Message = "Kafka transport '{TransportName}' connected to broker metadata.")]
    public static partial void Connected(ILogger logger, string transportName);

    [LoggerMessage(
        EventId = 2403,
        Level = LogLevel.Warning,
        Message = "Kafka client non-fatal error on transport '{TransportName}' component '{Component}' (errorCode={ErrorCode}, isBrokerError={IsBrokerError}).")]
    public static partial void ClientError(
        ILogger logger,
        string transportName,
        string component,
        ErrorCode errorCode,
        bool isBrokerError);

    [LoggerMessage(
        EventId = 2404,
        Level = LogLevel.Error,
        Message = "Kafka client fatal error on transport '{TransportName}' component '{Component}' (errorCode={ErrorCode}, isBrokerError={IsBrokerError}); scheduling client recreation.")]
    public static partial void ClientFatalError(
        ILogger logger,
        string transportName,
        string component,
        ErrorCode errorCode,
        bool isBrokerError);

    [LoggerMessage(
        EventId = 2405,
        Message = "Kafka client log on transport '{TransportName}': {Message}")]
    public static partial void ClientLog(
        ILogger logger,
        LogLevel level,
        string transportName,
        string message);

    [LoggerMessage(
        EventId = 2406,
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
        EventId = 2407,
        Level = LogLevel.Information,
        Message = "Message '{MessageId}' of type '{MessageType}' on transport '{TransportName}' endpoint '{EndpointName}' was abandoned due to shutdown, rebalance, or crash simulation.")]
    public static partial void MessageAbandoned(
        ILogger logger,
        string transportName,
        string endpointName,
        string messageId,
        string messageType);

    [LoggerMessage(
        EventId = 2408,
        Level = LogLevel.Warning,
        Message = "Dead-letter produce failed transiently on transport '{TransportName}' endpoint '{EndpointName}' for message '{MessageId}' (errorCode={ErrorCode}); partition paused and retrying in {DelayMs} ms.")]
    public static partial void DeadLetterTransientRetry(
        ILogger logger,
        string transportName,
        string endpointName,
        string messageId,
        ErrorCode errorCode,
        double delayMs);

    [LoggerMessage(
        EventId = 2409,
        Level = LogLevel.Warning,
        Message = "Dead-letter produce failed with non-retryable payload/record error on transport '{TransportName}' endpoint '{EndpointName}' for message '{MessageId}' (errorCode={ErrorCode}); producing reduced dead-letter copy without body.")]
    public static partial void DeadLetterProducingReducedCopy(
        ILogger logger,
        string transportName,
        string endpointName,
        string messageId,
        ErrorCode errorCode);

    [LoggerMessage(
        EventId = 2410,
        Level = LogLevel.Warning,
        Message = "Existing Kafka topic '{TopicName}' on transport '{TransportName}' has max.message.bytes={ActualBytes}, which is smaller than configured MaxMessageBytes={ConfiguredBytes}.")]
    public static partial void TopicMaxMessageBytesSmaller(
        ILogger logger,
        string transportName,
        string topicName,
        long actualBytes,
        int configuredBytes);

    [LoggerMessage(
        EventId = 2411,
        Level = LogLevel.Warning,
        Message = "Kafka transport '{TransportName}' has librdkafka 'debug' enabled via ClientProperties; diagnostic logs may be verbose.")]
    public static partial void DebugLoggingEnabled(ILogger logger, string transportName);

    [LoggerMessage(
        EventId = 2412,
        Level = LogLevel.Warning,
        Message = "Kafka transport '{TransportName}' has no ConsumerGroupPrefix configured; consumer groups will use bare endpoint names.")]
    public static partial void ConsumerGroupPrefixNull(ILogger logger, string transportName);

    [LoggerMessage(
        EventId = 2413,
        Level = LogLevel.Information,
        Message = "Kafka consumer rebalance on transport '{TransportName}' endpoint '{EndpointName}' ({Kind}, partitions={PartitionCount}).")]
    public static partial void RebalanceEvent(
        ILogger logger,
        string transportName,
        string endpointName,
        string kind,
        int partitionCount);

    [LoggerMessage(
        EventId = 2414,
        Level = LogLevel.Warning,
        Message = "Kafka rebalance revoke drain timed out on transport '{TransportName}' endpoint '{EndpointName}' for {PartitionCount} partition(s); abandoning unfinished deliveries.")]
    public static partial void RebalanceRevokeDrainTimedOut(
        ILogger logger,
        string transportName,
        string endpointName,
        int partitionCount);

    [LoggerMessage(
        EventId = 2415,
        Level = LogLevel.Warning,
        Message = "Kafka offset commit failed on transport '{TransportName}' endpoint '{EndpointName}' (errorCode={ErrorCode}).")]
    public static partial void OffsetCommitFailed(
        ILogger logger,
        string transportName,
        string endpointName,
        ErrorCode errorCode);

    [LoggerMessage(
        EventId = 2416,
        Level = LogLevel.Warning,
        Message = "Kafka periodic health metadata check failed on transport '{TransportName}' (errorCode={ErrorCode}).")]
    public static partial void HealthMetadataCheckFailed(
        ILogger logger,
        string transportName,
        ErrorCode errorCode);

    [LoggerMessage(
        EventId = 2417,
        Level = LogLevel.Information,
        Message = "Kafka consumer recovered on transport '{TransportName}' endpoint '{EndpointName}'.")]
    public static partial void ConsumerRecovered(
        ILogger logger,
        string transportName,
        string endpointName);

    [LoggerMessage(
        EventId = 2418,
        Level = LogLevel.Information,
        Message = "Kafka producer recreated on transport '{TransportName}'.")]
    public static partial void ProducerRecovered(
        ILogger logger,
        string transportName);

    [LoggerMessage(
        EventId = 2420,
        Level = LogLevel.Error,
        Message = "Dead-letter produce blocked on transport '{TransportName}' endpoint '{EndpointName}' (errorCode={ErrorCode}); partition paused and transport health reported Unhealthy.")]
    public static partial void DeadLetterBlocked(
        ILogger logger,
        string transportName,
        string endpointName,
        ErrorCode errorCode);

    [LoggerMessage(
        EventId = 2421,
        Level = LogLevel.Debug,
        Message = "Kafka consumer diagnostics on transport '{TransportName}' endpoint '{EndpointName}': consumed={Consumed}, emptyPolls={EmptyPolls}, eofPolls={EofPolls}, accepted={Accepted}, rejected={Rejected} (guard={RejectGuard}, blocked={RejectBlocked}, overflow={RejectOverflow}, inactive={RejectInactive}), seeks={SeekAttempts} (ok={SeekSuccesses}, fail={SeekFailures}), nativePauses={NativePauses} (poll={PollPauses}, reconcile={ReconcilePauses}), nativeResumes={NativeResumes} (assigned={AssignedResumes}, reconcile={ReconcileResumes}), storedOffsets={StoredOffsets}.")]
    public static partial void ConsumerDiagnostics(
        ILogger logger,
        string transportName,
        string endpointName,
        long consumed,
        long emptyPolls,
        long eofPolls,
        long accepted,
        long rejected,
        long rejectGuard,
        long rejectBlocked,
        long rejectOverflow,
        long rejectInactive,
        long seekAttempts,
        long seekSuccesses,
        long seekFailures,
        long nativePauses,
        long pollPauses,
        long reconcilePauses,
        long nativeResumes,
        long assignedResumes,
        long reconcileResumes,
        long storedOffsets);
}
