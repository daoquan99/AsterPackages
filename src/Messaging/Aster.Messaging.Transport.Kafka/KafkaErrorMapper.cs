using Confluent.Kafka;

namespace Aster.Messaging.Transport.Kafka;

/// <summary>
/// Disposition for a failed dead-letter produce attempt (tech-design-p6-p9 §R1.5 B6, §R2 N2).
/// </summary>
internal enum DeadLetterProduceDisposition
{
    Transient = 0,
    ReducedCopy = 1,
    BlockedUnhealthy = 2,
    Abandon = 3,
}

/// <summary>
/// Pure error classification and exception mapping for Confluent.Kafka errors (tech-design-p6-p9 §3.4, §R1.5 Q1.6, §R2 N2).
/// Never includes <see cref="Error.Reason"/> or broker addresses in exception messages.
/// </summary>
internal static class KafkaErrorMapper
{
    public static MessagingException ToException(Error error)
    {
        ArgumentNullException.ThrowIfNull(error);

        if (IsTransientConnectivityCode(error.Code))
        {
            return new TransportUnavailableException(
                $"Kafka transport operation unavailable (errorCode={error.Code}, isBrokerError={error.IsBrokerError}).");
        }

        return new MessagingException(
            $"Kafka operation failed (errorCode={error.Code}, isBrokerError={error.IsBrokerError}).");
    }

    public static Error ExtractError(Exception exception) => exception switch
    {
        ProduceException<byte[]?, byte[]> pe => pe.Error,
        ConsumeException ce => ce.Error,
        KafkaException ke => ke.Error,
        _ => new Error(ErrorCode.Local_Fail),
    };

    public static bool IsTransientConnectivityCode(ErrorCode code) => code switch
    {
        ErrorCode.Local_Transport
        or ErrorCode.Local_AllBrokersDown
        or ErrorCode.Local_MsgTimedOut
        or ErrorCode.Local_TimedOut
        or ErrorCode.Local_TimedOutQueue
        or ErrorCode.Local_Resolve
        or ErrorCode.Local_WaitCoord
        or ErrorCode.Local_WaitCache
        or ErrorCode.Local_Retry
        or ErrorCode.Local_QueueFull
        or ErrorCode.Local_Ssl
        or ErrorCode.Local_Destroy
        or ErrorCode.Local_DestroyBroker
        or ErrorCode.Local_Fatal
        or ErrorCode.BrokerNotAvailable
        or ErrorCode.NetworkException
        or ErrorCode.RequestTimedOut
        or ErrorCode.LeaderNotAvailable
        or ErrorCode.NotLeaderForPartition
        or ErrorCode.GroupCoordinatorNotAvailable
        or ErrorCode.NotCoordinatorForGroup
        or ErrorCode.NotEnoughReplicas
        or ErrorCode.NotEnoughReplicasAfterAppend => true,
        _ => false,
    };

    /// <summary>
    /// Classifies a dead-letter produce failure according to §R2 N2:
    /// stop/purge/destroy => Abandon; explicit size/corrupt allow-list => ReducedCopy;
    /// authorization/missing-topic-without-auto-create => BlockedUnhealthy; all other codes (including unknown) => Transient.
    /// Note: Confluent.Kafka 2.16.0 maps wire CORRUPT_MESSAGE (2) to <see cref="ErrorCode.InvalidMsg"/>, and librdkafka reports
    /// a locally oversized record (the spec's <c>Local_MsgSizeTooLarge</c>) with <see cref="ErrorCode.MsgSizeTooLarge"/>.
    /// <see cref="ErrorCode.InvalidMsgSize"/> (wire code 4) is not on the allow-list and therefore stays transient.
    /// </summary>
    public static DeadLetterProduceDisposition ClassifyDeadLetterProduce(
        Error error,
        bool createTopics,
        bool stopRequested)
    {
        ArgumentNullException.ThrowIfNull(error);

        if (stopRequested)
        {
            return DeadLetterProduceDisposition.Abandon;
        }

        return error.Code switch
        {
            ErrorCode.Local_PurgeQueue
            or ErrorCode.Local_PurgeInflight
            or ErrorCode.Local_Destroy
            or ErrorCode.Local_DestroyBroker => DeadLetterProduceDisposition.Abandon,

            ErrorCode.MsgSizeTooLarge
            or ErrorCode.RecordListTooLarge
            or ErrorCode.InvalidRecord
            or ErrorCode.InvalidMsg => DeadLetterProduceDisposition.ReducedCopy,

            ErrorCode.TopicAuthorizationFailed
            or ErrorCode.ClusterAuthorizationFailed
            or ErrorCode.GroupAuthorizationFailed
            or ErrorCode.TransactionalIdAuthorizationFailed
            or ErrorCode.DelegationTokenAuthorizationFailed
            or ErrorCode.SaslAuthenticationFailed
            or ErrorCode.Local_Authentication => DeadLetterProduceDisposition.BlockedUnhealthy,

            ErrorCode.UnknownTopicOrPart or ErrorCode.Local_UnknownTopic when !createTopics =>
                DeadLetterProduceDisposition.BlockedUnhealthy,

            _ => DeadLetterProduceDisposition.Transient,
        };
    }
}
