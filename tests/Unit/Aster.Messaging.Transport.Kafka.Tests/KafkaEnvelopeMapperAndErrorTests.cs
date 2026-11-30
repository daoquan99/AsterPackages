using System.Text;
using Aster.Messaging;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.Kafka;
using Confluent.Kafka;
using Microsoft.Extensions.Logging;

namespace Aster.Messaging.Transport.Kafka.Tests;

public sealed class KafkaEnvelopeMapperAndErrorTests
{
    private const string Sentinel = "ASTER-SECRET-SENTINEL";

    private static MessageEnvelope CreateEnvelope(
        byte[]? body = null,
        IReadOnlyDictionary<string, string>? headers = null,
        string? partitionKey = "pk-1") =>
        new(
            MessageId: "msg-123",
            MessageType: "orders.created",
            SchemaVersion: 2,
            ContentType: "application/json",
            CreatedAtUtc: new DateTimeOffset(2026, 11, 30, 12, 34, 56, 789, TimeSpan.Zero),
            CorrelationId: "corr-456",
            CausationId: "cause-789",
            TraceParent: "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01",
            TenantId: "tenant-1",
            PartitionKey: partitionKey,
            Headers: headers ?? new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["x-one"] = "alpha",
                ["tracestate"] = "k=v",
            },
            Body: body ?? "{\"v\":1}"u8.ToArray());

    [Fact]
    public void Envelope_HeaderMapping_RoundTrip_PreservesMetadata_AndMovesReplyHeaders()
    {
        var originalBody = "{\"orderId\":42}"u8.ToArray();
        var env = CreateEnvelope(body: originalBody);
        var kafkaMsg = KafkaEnvelopeMapper.ToKafkaMessage(env);

        // Caller mutates original buffer; Kafka message must hold a copy.
        Array.Fill(originalBody, (byte)'Z');

        Assert.Equal("pk-1"u8.ToArray(), kafkaMsg.Key);
        Assert.Equal("{\"orderId\":42}"u8.ToArray(), kafkaMsg.Value);
        Assert.Equal(TimestampType.CreateTime, kafkaMsg.Timestamp.Type);

        // Simulate runtime-set reply headers + an unknown aster-* header on wire.
        kafkaMsg.Headers.Add(AsterHeaders.ReplyTo, "aster.reply.0123456789abcdef0123456789abcdef"u8.ToArray());
        kafkaMsg.Headers.Add(AsterHeaders.InReplyTo, "req-001"u8.ToArray());
        kafkaMsg.Headers.Add(AsterHeaders.RedeliveryCount, "3"u8.ToArray());
        kafkaMsg.Headers.Add("aster-future-unknown", "ignored"u8.ToArray());

        var cr = new ConsumeResult<byte[]?, byte[]>
        {
            Topic = "orders",
            Partition = new Partition(1),
            Offset = new Offset(10),
            Message = kafkaMsg,
        };

        var delivered = KafkaEnvelopeMapper.FromConsumeResult(cr, "kafka", "orders", deliveryCount: 1);

        Assert.Equal("msg-123", delivered.Envelope.MessageId);
        Assert.Equal("orders.created", delivered.Envelope.MessageType);
        Assert.Equal(2, delivered.Envelope.SchemaVersion);
        Assert.Equal("application/json", delivered.Envelope.ContentType);
        Assert.Equal(env.CreatedAtUtc, delivered.Envelope.CreatedAtUtc);
        Assert.Equal("corr-456", delivered.Envelope.CorrelationId);
        Assert.Equal("cause-789", delivered.Envelope.CausationId);
        Assert.Equal("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01", delivered.Envelope.TraceParent);
        Assert.Equal("tenant-1", delivered.Envelope.TenantId);
        Assert.Equal("pk-1", delivered.Envelope.PartitionKey);
        Assert.Equal("alpha", delivered.Envelope.Headers["x-one"]);
        Assert.Equal("k=v", delivered.Envelope.Headers["tracestate"]);

        Assert.Equal("aster.reply.0123456789abcdef0123456789abcdef", delivered.ReplyTo);
        Assert.Equal("req-001", delivered.InReplyTo);
        Assert.Equal(3, delivered.RedeliveryCount);
        Assert.False(delivered.Envelope.Headers.ContainsKey(AsterHeaders.ReplyTo));
        Assert.False(delivered.Envelope.Headers.ContainsKey(AsterHeaders.InReplyTo));
        Assert.False(delivered.Envelope.Headers.ContainsKey(AsterHeaders.RedeliveryCount));
        Assert.False(delivered.Envelope.Headers.ContainsKey("aster-future-unknown"));
    }

    [Fact]
    public void Envelope_DuplicateHeaderKeyOnWire_ThrowsMessageRejectedException()
    {
        var msg = KafkaEnvelopeMapper.ToKafkaMessage(CreateEnvelope());
        msg.Headers.Add("x-dup", "one"u8.ToArray());
        msg.Headers.Add("x-dup", "two"u8.ToArray());

        var cr = new ConsumeResult<byte[]?, byte[]>
        {
            Topic = "orders",
            Partition = new Partition(0),
            Offset = new Offset(1),
            Message = msg,
        };

        Assert.Throws<MessageRejectedException>(() =>
            KafkaEnvelopeMapper.FromConsumeResult(cr, "kafka", "orders", deliveryCount: 1));
    }

    [Theory]
    [InlineData("aster-message-id")]
    [InlineData("aster-message-type")]
    [InlineData("aster-schema-version")]
    [InlineData("aster-content-type")]
    public void Envelope_MissingRequiredHeader_ThrowsMessageRejectedException(string missingHeader)
    {
        var msg = KafkaEnvelopeMapper.ToKafkaMessage(CreateEnvelope());
        msg.Headers.Remove(missingHeader);

        var cr = new ConsumeResult<byte[]?, byte[]>
        {
            Topic = "orders",
            Partition = new Partition(0),
            Offset = new Offset(1),
            Message = msg,
        };

        Assert.Throws<MessageRejectedException>(() =>
            KafkaEnvelopeMapper.FromConsumeResult(cr, "kafka", "orders", deliveryCount: 1));
    }

    [Fact]
    public void Envelope_InvalidUtf8HeaderOrInvalidRedeliveryCount_ThrowsMessageRejectedException()
    {
        var badUtf8Msg = KafkaEnvelopeMapper.ToKafkaMessage(CreateEnvelope());
        badUtf8Msg.Headers.Add("x-bad", new byte[] { 0xFF, 0xFE, 0xFD });
        var cr1 = new ConsumeResult<byte[]?, byte[]> { Topic = "orders", Partition = 0, Offset = 0, Message = badUtf8Msg };
        Assert.Throws<MessageRejectedException>(() => KafkaEnvelopeMapper.FromConsumeResult(cr1, "kafka", "orders", 1));

        var badRedeliveryMsg = KafkaEnvelopeMapper.ToKafkaMessage(CreateEnvelope());
        badRedeliveryMsg.Headers.Add(AsterHeaders.RedeliveryCount, "1001"u8.ToArray());
        var cr2 = new ConsumeResult<byte[]?, byte[]> { Topic = "orders", Partition = 0, Offset = 1, Message = badRedeliveryMsg };
        Assert.Throws<MessageRejectedException>(() => KafkaEnvelopeMapper.FromConsumeResult(cr2, "kafka", "orders", 1));
    }

    [Fact]
    public async Task MaxPayload_ExceedsBudget_RejectedBeforeProduce()
    {
        var ports = new FakeKafkaPortFactory();
        await using var transport = new KafkaTransport().BootstrapServers("127.0.0.1:9092");
        transport.PortFactory = ports;
        transport.MaxMessageBytes = 1_376_256; // Min: 1 MiB payload + 320 KiB headers
        await transport.Start("kafka");

        var maxPayload = transport.Capabilities.MaxPayloadBytes!.Value;
        Assert.Equal(1_048_576, maxPayload);

        var oversized = CreateEnvelope(body: new byte[maxPayload + 1]);
        await Assert.ThrowsAsync<ArgumentException>(() => transport.Publisher.Publish(oversized));
        await Assert.ThrowsAsync<ArgumentException>(() => transport.Publisher.Send(oversized, "orders"));
        Assert.Empty(ports.DefaultProducer.Produced);

        await transport.Stop();
    }

    [Theory]
    [InlineData(ErrorCode.Local_Transport, true)]
    [InlineData(ErrorCode.Local_AllBrokersDown, true)]
    [InlineData(ErrorCode.Local_MsgTimedOut, true)]
    [InlineData(ErrorCode.RequestTimedOut, true)]
    [InlineData(ErrorCode.NetworkException, true)]
    [InlineData(ErrorCode.MsgSizeTooLarge, false)]
    [InlineData(ErrorCode.InvalidMsgSize, false)]
    [InlineData(ErrorCode.TopicAuthorizationFailed, false)]
    [InlineData(ErrorCode.ClusterAuthorizationFailed, false)]
    [InlineData(ErrorCode.InvalidRecord, false)]
    public void KafkaErrorMapper_ToException_MapsCorrectType_AndNeverLeaksReason(ErrorCode code, bool expectUnavailable)
    {
        var error = new Error(code, $"reason with {Sentinel} and bootstrap host:9092");
        var mapped = KafkaErrorMapper.ToException(error);

        if (expectUnavailable)
        {
            Assert.IsType<TransportUnavailableException>(mapped);
        }
        else
        {
            Assert.IsType<MessagingException>(mapped);
        }

        Assert.DoesNotContain(Sentinel, mapped.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(Sentinel, mapped.ToString(), StringComparison.Ordinal);
        Assert.Contains(code.ToString(), mapped.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(ErrorCode.Local_Transport)]
    [InlineData(ErrorCode.TopicAuthorizationFailed)]
    [InlineData(ErrorCode.SaslAuthenticationFailed)]
    [InlineData((ErrorCode)9999)]
    public void KafkaErrorMapper_ToException_NoReasonText(ErrorCode code)
    {
        const string reason = "broker-reason-text kafka-01.internal:9093 sasl.password=" + Sentinel;
        var mapped = KafkaErrorMapper.ToException(new Error(code, reason));

        Assert.DoesNotContain("broker-reason-text", mapped.ToString(), StringComparison.Ordinal);
        Assert.DoesNotContain("kafka-01.internal", mapped.ToString(), StringComparison.Ordinal);
        Assert.DoesNotContain(Sentinel, mapped.ToString(), StringComparison.Ordinal);
        Assert.Null(mapped.InnerException);
    }

    [Theory]
    [InlineData(ErrorCode.Local_Transport, true, nameof(DeadLetterProduceDisposition.Transient))]
    [InlineData(ErrorCode.Local_AllBrokersDown, true, nameof(DeadLetterProduceDisposition.Transient))]
    [InlineData(ErrorCode.Local_MsgTimedOut, true, nameof(DeadLetterProduceDisposition.Transient))]
    [InlineData(ErrorCode.Local_QueueFull, true, nameof(DeadLetterProduceDisposition.Transient))]
    [InlineData(ErrorCode.NotEnoughReplicas, true, nameof(DeadLetterProduceDisposition.Transient))]
    [InlineData(ErrorCode.NotEnoughReplicasAfterAppend, true, nameof(DeadLetterProduceDisposition.Transient))]
    [InlineData(ErrorCode.LeaderNotAvailable, true, nameof(DeadLetterProduceDisposition.Transient))]
    [InlineData(ErrorCode.NotLeaderForPartition, true, nameof(DeadLetterProduceDisposition.Transient))]
    [InlineData(ErrorCode.RequestTimedOut, true, nameof(DeadLetterProduceDisposition.Transient))]
    [InlineData(ErrorCode.NetworkException, true, nameof(DeadLetterProduceDisposition.Transient))]
    [InlineData(ErrorCode.UnknownTopicOrPart, true, nameof(DeadLetterProduceDisposition.Transient))]
    [InlineData(ErrorCode.UnknownTopicOrPart, false, nameof(DeadLetterProduceDisposition.BlockedUnhealthy))]
    [InlineData(ErrorCode.TopicAuthorizationFailed, true, nameof(DeadLetterProduceDisposition.BlockedUnhealthy))]
    [InlineData(ErrorCode.ClusterAuthorizationFailed, true, nameof(DeadLetterProduceDisposition.BlockedUnhealthy))]
    [InlineData(ErrorCode.GroupAuthorizationFailed, true, nameof(DeadLetterProduceDisposition.BlockedUnhealthy))]
    [InlineData(ErrorCode.MsgSizeTooLarge, true, nameof(DeadLetterProduceDisposition.ReducedCopy))]
    [InlineData(ErrorCode.InvalidMsgSize, true, nameof(DeadLetterProduceDisposition.Transient))]
    [InlineData(ErrorCode.RecordListTooLarge, true, nameof(DeadLetterProduceDisposition.ReducedCopy))]
    [InlineData(ErrorCode.InvalidRecord, true, nameof(DeadLetterProduceDisposition.ReducedCopy))]
    [InlineData(ErrorCode.InvalidMsg, true, nameof(DeadLetterProduceDisposition.ReducedCopy))]
    [InlineData(ErrorCode.Local_PurgeQueue, true, nameof(DeadLetterProduceDisposition.Transient))]
    [InlineData(ErrorCode.Local_PurgeInflight, true, nameof(DeadLetterProduceDisposition.Transient))]
    [InlineData(ErrorCode.Local_Destroy, true, nameof(DeadLetterProduceDisposition.Transient))]
    [InlineData(ErrorCode.Local_DestroyBroker, true, nameof(DeadLetterProduceDisposition.Transient))]
    public void ClassifyDeadLetterProduce_Table(ErrorCode code, bool createTopics, string expectedName)
    {
        var expected = Enum.Parse<DeadLetterProduceDisposition>(expectedName);
        var actual = KafkaErrorMapper.ClassifyDeadLetterProduce(new Error(code), createTopics, stopRequested: false);
        Assert.Equal(expected, actual);
    }

    [Theory]
    [InlineData(ErrorCode.Local_PurgeQueue, false, nameof(DeadLetterProduceDisposition.Transient))]
    [InlineData(ErrorCode.Local_PurgeInflight, false, nameof(DeadLetterProduceDisposition.Transient))]
    [InlineData(ErrorCode.Local_Destroy, false, nameof(DeadLetterProduceDisposition.Transient))]
    [InlineData(ErrorCode.Local_DestroyBroker, false, nameof(DeadLetterProduceDisposition.Transient))]
    [InlineData(ErrorCode.Local_PurgeQueue, true, nameof(DeadLetterProduceDisposition.Abandon))]
    [InlineData(ErrorCode.Local_PurgeInflight, true, nameof(DeadLetterProduceDisposition.Abandon))]
    [InlineData(ErrorCode.Local_Destroy, true, nameof(DeadLetterProduceDisposition.Abandon))]
    public void ClassifyDeadLetterProduce_PurgeOrDestroy_AbandonsOnlyOnStop(ErrorCode code, bool stopRequested, string expectedName)
    {
        var expected = Enum.Parse<DeadLetterProduceDisposition>(expectedName);
        var actual = KafkaErrorMapper.ClassifyDeadLetterProduce(new Error(code), createTopics: true, stopRequested: stopRequested);
        Assert.Equal(expected, actual);
    }

    [Fact]
    public void CreateReducedDeadLetterMessage_AllowListOnly_DropsUnknownAsterAndTraceState_TruncatesTo256()
    {
        var longValue = new string('v', 400);
        var oversizedAsterX = new byte[4_521_984 - 300];
        Array.Fill(oversizedAsterX, (byte)'x');

        var headers = new Headers
        {
            { KafkaEnvelopeMapper.HeaderMessageId, Encoding.UTF8.GetBytes(longValue) },
            { KafkaEnvelopeMapper.HeaderMessageType, Encoding.UTF8.GetBytes(longValue) },
            { KafkaEnvelopeMapper.HeaderSchemaVersion, Encoding.UTF8.GetBytes("1") },
            { KafkaEnvelopeMapper.HeaderContentType, Encoding.UTF8.GetBytes(longValue) },
            { KafkaEnvelopeMapper.HeaderCreatedAt, Encoding.UTF8.GetBytes("2026-11-30T12:00:00.0000000+00:00") },
            { KafkaEnvelopeMapper.HeaderCorrelationId, Encoding.UTF8.GetBytes(longValue) },
            { KafkaEnvelopeMapper.HeaderCausationId, Encoding.UTF8.GetBytes(longValue) },
            { KafkaEnvelopeMapper.HeaderTenantId, Encoding.UTF8.GetBytes(longValue) },
            { KafkaEnvelopeMapper.HeaderPartitionKey, Encoding.UTF8.GetBytes(longValue) },
            { KafkaEnvelopeMapper.HeaderTraceParent, Encoding.UTF8.GetBytes(longValue) },
            { KafkaEnvelopeMapper.HeaderTraceState, Encoding.UTF8.GetBytes("vendor=secret-large") },
            { "aster-x", oversizedAsterX },
            { "aster-reply-to", Encoding.UTF8.GetBytes("aster.reply.0123456789abcdef0123456789abcdef") },
            { "x-user-header", Encoding.UTF8.GetBytes("user-val") },
        };

        var source = new ConsumeResult<byte[]?, byte[]>
        {
            Topic = "orders",
            Partition = new Partition(2),
            Offset = new Offset(42),
            Message = new Message<byte[]?, byte[]>
            {
                Key = "pk"u8.ToArray(),
                Value = new byte[1024],
                Headers = headers,
            },
        };

        var reduced = KafkaEnvelopeMapper.CreateReducedDeadLetterMessage(source, "orders", "rejected", new string('E', 400));

        Assert.Null(reduced.Key);
        Assert.Empty(reduced.Value);

        Assert.False(reduced.Headers.TryGetLastBytes("aster-x", out _));
        Assert.False(reduced.Headers.TryGetLastBytes("aster-reply-to", out _));
        Assert.False(reduced.Headers.TryGetLastBytes(KafkaEnvelopeMapper.HeaderTraceState, out _));
        Assert.False(reduced.Headers.TryGetLastBytes("x-user-header", out _));

        string[] expectedAllowList =
        [
            KafkaEnvelopeMapper.HeaderMessageId,
            KafkaEnvelopeMapper.HeaderMessageType,
            KafkaEnvelopeMapper.HeaderSchemaVersion,
            KafkaEnvelopeMapper.HeaderContentType,
            KafkaEnvelopeMapper.HeaderCreatedAt,
            KafkaEnvelopeMapper.HeaderCorrelationId,
            KafkaEnvelopeMapper.HeaderCausationId,
            KafkaEnvelopeMapper.HeaderTenantId,
            KafkaEnvelopeMapper.HeaderPartitionKey,
            KafkaEnvelopeMapper.HeaderTraceParent,
            AsterHeaders.DeadLetterReason,
            AsterHeaders.ExceptionType,
            AsterHeaders.OriginalEndpoint,
            KafkaEnvelopeMapper.HeaderOriginalTopic,
            KafkaEnvelopeMapper.HeaderOriginalPartition,
            KafkaEnvelopeMapper.HeaderOriginalOffset,
            AsterHeaders.DeadLetterBodyDropped,
        ];

        foreach (var key in expectedAllowList)
        {
            Assert.True(reduced.Headers.TryGetLastBytes(key, out var val), $"Missing expected header '{key}'.");
            var str = Encoding.UTF8.GetString(val);
            Assert.True(str.Length <= 256, $"Header '{key}' exceeded 256 chars (actual: {str.Length}).");
        }

        Assert.True(reduced.Headers.TryGetLastBytes(KafkaEnvelopeMapper.HeaderMessageId, out var idBytes));
        Assert.Equal(256, Encoding.UTF8.GetString(idBytes).Length);
        Assert.True(reduced.Headers.TryGetLastBytes(AsterHeaders.ExceptionType, out var exBytes));
        Assert.Equal(256, Encoding.UTF8.GetString(exBytes).Length);
    }

    [Theory]
    [InlineData((ErrorCode)9999)]
    [InlineData(ErrorCode.BrokerNotAvailable)]
    [InlineData(ErrorCode.PolicyViolation)]
    [InlineData(ErrorCode.UnsupportedForMessageFormat)]
    public void ClassifyDeadLetterProduce_UnknownCode_Transient(ErrorCode code)
    {
        var actual = KafkaErrorMapper.ClassifyDeadLetterProduce(new Error(code), createTopics: true, stopRequested: false);
        Assert.Equal(DeadLetterProduceDisposition.Transient, actual);
    }

    [Theory]
    [InlineData(ErrorCode.MsgSizeTooLarge, true)]
    [InlineData(ErrorCode.InvalidMsgSize, false)]
    [InlineData(ErrorCode.RecordListTooLarge, true)]
    [InlineData(ErrorCode.InvalidRecord, true)]
    [InlineData(ErrorCode.InvalidMsg, true)]
    [InlineData(ErrorCode.TopicAuthorizationFailed, false)]
    [InlineData(ErrorCode.UnknownTopicOrPart, false)]
    [InlineData(ErrorCode.Local_Transport, false)]
    [InlineData((ErrorCode)9999, false)]
    public void ClassifyDeadLetterProduce_AllowListOnly_Reduced(ErrorCode code, bool expectReduced)
    {
        var actual = KafkaErrorMapper.ClassifyDeadLetterProduce(new Error(code), createTopics: false, stopRequested: false);
        Assert.Equal(expectReduced, actual == DeadLetterProduceDisposition.ReducedCopy);
    }

    [Fact]
    public void ClassifyDeadLetterProduce_StopRequested_AlwaysAbandons()
    {
        Assert.Equal(
            DeadLetterProduceDisposition.Abandon,
            KafkaErrorMapper.ClassifyDeadLetterProduce(new Error(ErrorCode.MsgSizeTooLarge), createTopics: true, stopRequested: true));
    }

    [Theory]
    [InlineData("sasl.password=ASTER-SECRET-SENTINEL")]
    [InlineData("SASL.USERNAME=user password=secret")]
    [InlineData("ssl.key.password=my-pass")]
    [InlineData("ssl_key=-----BEGIN PRIVATE KEY-----")]
    [InlineData("token=abc123")]
    public void KafkaLogFilter_DropsSecretBearingLines(string rawMessage)
    {
        var logMsg = new LogMessage("rdkafka#producer-1", SyslogLevel.Warning, "CONF", rawMessage);
        Assert.Null(KafkaLogFilter.Format(logMsg));
    }

    [Fact]
    public void KafkaLogFilter_MapsLevelAndSanitizesFacilityAndName()
    {
        var logMsg = new LogMessage("rdkafka#consumer-1", SyslogLevel.Error, "BROKERFAIL", "1/1 brokers are down\r\n");
        var formatted = KafkaLogFilter.Format(logMsg);

        Assert.NotNull(formatted);
        Assert.Equal(LogLevel.Error, formatted.Value.Level);
        Assert.Contains("BROKERFAIL", formatted.Value.Message, StringComparison.Ordinal);
        Assert.Contains("rdkafka#consumer-1", formatted.Value.Message, StringComparison.Ordinal);
        Assert.DoesNotContain('\r', formatted.Value.Message);
        Assert.DoesNotContain('\n', formatted.Value.Message);
    }
}
