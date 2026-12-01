using System.Globalization;
using System.Text;
using Confluent.Kafka;

namespace Aster.Messaging.Transport.Kafka;

internal static class KafkaEnvelopeMapper
{
    public const string HeaderMessageId = "aster-message-id";
    public const string HeaderMessageType = "aster-message-type";
    public const string HeaderSchemaVersion = "aster-schema-version";
    public const string HeaderContentType = "aster-content-type";
    public const string HeaderCreatedAt = "aster-created-at";
    public const string HeaderCorrelationId = "aster-correlation-id";
    public const string HeaderCausationId = "aster-causation-id";
    public const string HeaderTraceParent = "traceparent";
    public const string HeaderTraceState = "tracestate";
    public const string HeaderTenantId = "aster-tenant-id";
    public const string HeaderPartitionKey = "aster-partition-key";
    public const string HeaderOriginalTopic = "aster-original-topic";
    public const string HeaderOriginalPartition = "aster-original-partition";
    public const string HeaderOriginalOffset = "aster-original-offset";

    private const int MaxReducedHeaderLength = 256;

    private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    private static readonly HashSet<string> ReducedCopyAllowedHeaders = new(StringComparer.OrdinalIgnoreCase)
    {
        HeaderMessageId,
        HeaderMessageType,
        HeaderSchemaVersion,
        HeaderContentType,
        HeaderCreatedAt,
        HeaderCorrelationId,
        HeaderCausationId,
        HeaderTenantId,
        HeaderPartitionKey,
        HeaderTraceParent,
    };

    public static Message<byte[]?, byte[]> ToKafkaMessage(MessageEnvelope envelope)
    {
        ArgumentNullException.ThrowIfNull(envelope);

        var headers = new Headers
        {
            { HeaderMessageId, StrictUtf8.GetBytes(envelope.MessageId) },
            { HeaderMessageType, StrictUtf8.GetBytes(envelope.MessageType) },
            { HeaderSchemaVersion, StrictUtf8.GetBytes(envelope.SchemaVersion.ToString(CultureInfo.InvariantCulture)) },
            { HeaderContentType, StrictUtf8.GetBytes(envelope.ContentType) },
            { HeaderCreatedAt, StrictUtf8.GetBytes(envelope.CreatedAtUtc.ToString("O", CultureInfo.InvariantCulture)) },
        };

        if (envelope.CorrelationId is not null)
        {
            headers.Add(HeaderCorrelationId, StrictUtf8.GetBytes(envelope.CorrelationId));
        }

        if (envelope.CausationId is not null)
        {
            headers.Add(HeaderCausationId, StrictUtf8.GetBytes(envelope.CausationId));
        }

        if (envelope.TraceParent is not null)
        {
            headers.Add(HeaderTraceParent, StrictUtf8.GetBytes(envelope.TraceParent));
        }

        if (envelope.TenantId is not null)
        {
            headers.Add(HeaderTenantId, StrictUtf8.GetBytes(envelope.TenantId));
        }

        if (envelope.PartitionKey is not null)
        {
            headers.Add(HeaderPartitionKey, StrictUtf8.GetBytes(envelope.PartitionKey));
        }

        foreach (var kvp in envelope.Headers)
        {
            headers.Add(kvp.Key, StrictUtf8.GetBytes(kvp.Value));
        }

        var key = envelope.PartitionKey is null ? null : StrictUtf8.GetBytes(envelope.PartitionKey);
        var bodyCopy = envelope.Body.Length == 0 ? [] : envelope.Body.ToArray();
        var wireTimestamp = envelope.CreatedAtUtc >= DateTimeOffset.UnixEpoch
            ? new Timestamp(envelope.CreatedAtUtc)
            : new Timestamp(DateTimeOffset.UnixEpoch);

        return new Message<byte[]?, byte[]>
        {
            Key = key,
            Value = bodyCopy,
            Timestamp = wireTimestamp,
            Headers = headers,
        };
    }

    public static TransportMessage FromConsumeResult(
        ConsumeResult<byte[]?, byte[]> result,
        string transportName,
        string endpointName,
        int deliveryCount)
    {
        ArgumentNullException.ThrowIfNull(result);

        try
        {
            return FromConsumeResultCore(result, transportName, endpointName, deliveryCount);
        }
        catch (MessageRejectedException)
        {
            throw;
        }
        catch (Exception)
        {
            throw new MessageRejectedException("Incoming Kafka message could not be mapped to a message envelope.");
        }
    }

    private static TransportMessage FromConsumeResultCore(
        ConsumeResult<byte[]?, byte[]> result,
        string transportName,
        string endpointName,
        int deliveryCount)
    {
        var kafkaMsg = result.Message ?? throw new MessageRejectedException("Incoming Kafka record has a null message.");
        var kafkaHeaders = kafkaMsg.Headers;
        if (kafkaHeaders is null || kafkaHeaders.Count == 0)
        {
            throw new MessageRejectedException("Incoming Kafka message is missing required ASTER headers.");
        }

        string? messageId = null;
        string? messageType = null;
        int? schemaVersion = null;
        string? contentType = null;
        DateTimeOffset? createdAtUtc = null;
        string? correlationId = null;
        string? causationId = null;
        string? traceParent = null;
        string? tenantId = null;
        string? partitionKey = null;
        string? replyTo = null;
        string? inReplyTo = null;
        var redeliveryCount = 0;
        var hasRedeliveryCount = false;

        var seenKeysOrdinal = new HashSet<string>(StringComparer.Ordinal);
        var userHeaders = new Dictionary<string, string>(StringComparer.Ordinal);

        foreach (var header in kafkaHeaders)
        {
            var key = header.Key;
            if (string.IsNullOrEmpty(key))
            {
                throw new MessageRejectedException("Incoming Kafka message contains an empty header key.");
            }

            if (!seenKeysOrdinal.Add(key))
            {
                throw new MessageRejectedException("Incoming Kafka message contains duplicate header keys.");
            }

            var value = DecodeStrictUtf8(header.GetValueBytes());

            if (string.Equals(key, HeaderMessageId, StringComparison.OrdinalIgnoreCase))
            {
                EnsureNotDuplicate(messageId is not null);
                messageId = value;
                continue;
            }

            if (string.Equals(key, HeaderMessageType, StringComparison.OrdinalIgnoreCase))
            {
                EnsureNotDuplicate(messageType is not null);
                messageType = value;
                continue;
            }

            if (string.Equals(key, HeaderSchemaVersion, StringComparison.OrdinalIgnoreCase))
            {
                EnsureNotDuplicate(schemaVersion.HasValue);
                if (!int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsedVersion) || parsedVersion < 1)
                {
                    throw new MessageRejectedException("Incoming aster-schema-version header is invalid.");
                }

                schemaVersion = parsedVersion;
                continue;
            }

            if (string.Equals(key, HeaderContentType, StringComparison.OrdinalIgnoreCase))
            {
                EnsureNotDuplicate(contentType is not null);
                contentType = value;
                continue;
            }

            if (string.Equals(key, HeaderCreatedAt, StringComparison.OrdinalIgnoreCase))
            {
                EnsureNotDuplicate(createdAtUtc.HasValue);
                if (!DateTimeOffset.TryParse(value, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var parsedCreatedAt))
                {
                    throw new MessageRejectedException("Incoming aster-created-at header is not a valid ISO-8601 timestamp.");
                }

                createdAtUtc = parsedCreatedAt;
                continue;
            }

            if (string.Equals(key, HeaderCorrelationId, StringComparison.OrdinalIgnoreCase))
            {
                EnsureNotDuplicate(correlationId is not null);
                correlationId = value;
                continue;
            }

            if (string.Equals(key, HeaderCausationId, StringComparison.OrdinalIgnoreCase))
            {
                EnsureNotDuplicate(causationId is not null);
                causationId = value;
                continue;
            }

            if (string.Equals(key, HeaderTraceParent, StringComparison.OrdinalIgnoreCase))
            {
                EnsureNotDuplicate(traceParent is not null);
                traceParent = value;
                continue;
            }

            if (string.Equals(key, HeaderTraceState, StringComparison.OrdinalIgnoreCase))
            {
                EnsureNotDuplicate(userHeaders.ContainsKey(HeaderTraceState));
                userHeaders[HeaderTraceState] = value;
                continue;
            }

            if (string.Equals(key, HeaderTenantId, StringComparison.OrdinalIgnoreCase))
            {
                EnsureNotDuplicate(tenantId is not null);
                tenantId = value;
                continue;
            }

            if (string.Equals(key, HeaderPartitionKey, StringComparison.OrdinalIgnoreCase))
            {
                EnsureNotDuplicate(partitionKey is not null);
                partitionKey = value;
                continue;
            }

            if (string.Equals(key, AsterHeaders.ReplyTo, StringComparison.OrdinalIgnoreCase))
            {
                EnsureNotDuplicate(replyTo is not null);
                replyTo = value;
                continue;
            }

            if (string.Equals(key, AsterHeaders.InReplyTo, StringComparison.OrdinalIgnoreCase))
            {
                EnsureNotDuplicate(inReplyTo is not null);
                inReplyTo = value;
                continue;
            }

            if (string.Equals(key, AsterHeaders.RedeliveryCount, StringComparison.OrdinalIgnoreCase))
            {
                EnsureNotDuplicate(hasRedeliveryCount);
                hasRedeliveryCount = true;
                if (!int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out redeliveryCount)
                    || redeliveryCount is < 0 or > 1_000)
                {
                    throw new MessageRejectedException("Incoming aster-redelivery-count header is invalid.");
                }

                continue;
            }

            // Ignore unknown aster-* headers on consume (§3.4).
            if (key.StartsWith(KafkaValidation.AsterReservedPrefix, StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            userHeaders[key] = value;
        }

        if (string.IsNullOrEmpty(messageId)
            || string.IsNullOrEmpty(messageType)
            || !schemaVersion.HasValue
            || string.IsNullOrEmpty(contentType))
        {
            throw new MessageRejectedException("Incoming Kafka message is missing required ASTER headers.");
        }

        var effectiveCreatedAt = createdAtUtc
            ?? (kafkaMsg.Timestamp.Type != TimestampType.NotAvailable
                ? new DateTimeOffset(kafkaMsg.Timestamp.UtcDateTime, TimeSpan.Zero)
                : throw new MessageRejectedException("Incoming Kafka message is missing aster-created-at header and timestamp."));

        var bodyCopy = kafkaMsg.Value is { Length: > 0 } bytes ? bytes.ToArray() : Array.Empty<byte>();
        var envelope = new MessageEnvelope(
            MessageId: messageId,
            MessageType: messageType,
            SchemaVersion: schemaVersion.Value,
            ContentType: contentType,
            CreatedAtUtc: effectiveCreatedAt,
            CorrelationId: correlationId,
            CausationId: causationId,
            TraceParent: traceParent,
            TenantId: tenantId,
            PartitionKey: partitionKey,
            Headers: userHeaders,
            Body: bodyCopy);

        return new TransportMessage(envelope, transportName, endpointName, deliveryCount, redeliveryCount)
        {
            ReplyTo = replyTo,
            InReplyTo = inReplyTo,
        };
    }

    public static Message<byte[]?, byte[]> CreateDeadLetterMessage(
        ConsumeResult<byte[]?, byte[]> source,
        string endpointName,
        string reason,
        string? exceptionType)
    {
        var headers = new Headers();
        var originalHeaders = source.Message?.Headers;
        if (originalHeaders is not null)
        {
            foreach (var h in originalHeaders)
            {
                if (IsDeadLetterMetadataHeader(h.Key))
                {
                    continue;
                }

                headers.Add(h.Key, h.GetValueBytes());
            }
        }

        AppendDeadLetterMetadataHeaders(headers, source, endpointName, reason, exceptionType);

        return new Message<byte[]?, byte[]>
        {
            Key = source.Message?.Key is { Length: > 0 } keyBytes ? keyBytes.ToArray() : source.Message?.Key,
            Value = source.Message?.Value is { Length: > 0 } bodyBytes ? bodyBytes.ToArray() : [],
            Timestamp = source.Message?.Timestamp ?? Timestamp.Default,
            Headers = headers,
        };
    }

    public static Message<byte[]?, byte[]> CreateReducedDeadLetterMessage(
        ConsumeResult<byte[]?, byte[]> source,
        string endpointName,
        string reason,
        string? exceptionType)
    {
        var headers = new Headers();
        var originalHeaders = source.Message?.Headers;
        if (originalHeaders is not null)
        {
            var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            foreach (var h in originalHeaders)
            {
                if (ReducedCopyAllowedHeaders.Contains(h.Key) && seen.Add(h.Key))
                {
                    headers.Add(h.Key, TruncateHeaderValueBytes(h.GetValueBytes(), MaxReducedHeaderLength));
                }
            }
        }

        AppendDeadLetterMetadataHeaders(headers, source, endpointName, reason, exceptionType, MaxReducedHeaderLength);
        headers.Add(AsterHeaders.DeadLetterBodyDropped, StrictUtf8.GetBytes("true"));

        return new Message<byte[]?, byte[]>
        {
            Key = null,
            Value = [],
            Timestamp = source.Message?.Timestamp ?? Timestamp.Default,
            Headers = headers,
        };
    }

    public static bool IsDeadLetterBodyDropped(ConsumeResult<byte[]?, byte[]> dlqRecord)
    {
        var value = TryReadUtf8Header(dlqRecord.Message?.Headers, AsterHeaders.DeadLetterBodyDropped);
        return value is not null && !string.Equals(value, "false", StringComparison.OrdinalIgnoreCase);
    }

    public static Message<byte[]?, byte[]> CreateRequeueMessage(ConsumeResult<byte[]?, byte[]> dlqRecord)
    {
        var headers = new Headers();
        var originalHeaders = dlqRecord.Message?.Headers;
        if (originalHeaders is not null)
        {
            foreach (var h in originalHeaders)
            {
                if (IsDeadLetterMetadataHeader(h.Key)
                    || string.Equals(h.Key, AsterHeaders.RedeliveryCount, StringComparison.OrdinalIgnoreCase)
                    || string.Equals(h.Key, AsterHeaders.DeadLetterBodyDropped, StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }

                headers.Add(h.Key, h.GetValueBytes());
            }
        }

        return new Message<byte[]?, byte[]>
        {
            Key = dlqRecord.Message?.Key is { Length: > 0 } k ? k.ToArray() : dlqRecord.Message?.Key,
            Value = dlqRecord.Message?.Value is { Length: > 0 } v ? v.ToArray() : [],
            Timestamp = dlqRecord.Message?.Timestamp ?? Timestamp.Default,
            Headers = headers,
        };
    }

    public static DeadLetterMessageInfo ToDeadLetterMessageInfo(ConsumeResult<byte[]?, byte[]> dlqRecord)
    {
        var headers = dlqRecord.Message?.Headers;
        var messageId = TryReadUtf8Header(headers, HeaderMessageId) ?? string.Empty;
        var messageType = TryReadUtf8Header(headers, HeaderMessageType) ?? string.Empty;
        var schemaVersion = int.TryParse(TryReadUtf8Header(headers, HeaderSchemaVersion), NumberStyles.Integer, CultureInfo.InvariantCulture, out var sv) && sv >= 1
            ? sv
            : 1;
        var reason = TryReadUtf8Header(headers, AsterHeaders.DeadLetterReason);
        var exceptionType = TryReadUtf8Header(headers, AsterHeaders.ExceptionType);
        if (string.IsNullOrEmpty(exceptionType))
        {
            exceptionType = null;
        }

        var createdAt = TryReadUtf8Header(headers, HeaderCreatedAt) is { } iso
            && DateTimeOffset.TryParse(iso, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var parsed)
                ? parsed
                : (dlqRecord.Message?.Timestamp.Type != TimestampType.NotAvailable
                    ? new DateTimeOffset(dlqRecord.Message!.Timestamp.UtcDateTime, TimeSpan.Zero)
                    : DateTimeOffset.UnixEpoch);

        var correlationId = TryReadUtf8Header(headers, HeaderCorrelationId);

        // DeadLetterMessageInfo never exposes payload bytes or user headers (§2.5, Q1.3).
        return new DeadLetterMessageInfo(
            MessageId: messageId,
            MessageType: messageType,
            SchemaVersion: schemaVersion,
            Reason: reason,
            ExceptionType: exceptionType,
            CreatedAtUtc: createdAt,
            CorrelationId: correlationId);
    }

    private static void AppendDeadLetterMetadataHeaders(
        Headers headers,
        ConsumeResult<byte[]?, byte[]> source,
        string endpointName,
        string reason,
        string? exceptionType,
        int maxValueLength = int.MaxValue)
    {
        headers.Add(AsterHeaders.DeadLetterReason, StrictUtf8.GetBytes(TruncateString(reason, maxValueLength)));
        headers.Add(AsterHeaders.ExceptionType, StrictUtf8.GetBytes(TruncateString(exceptionType ?? string.Empty, maxValueLength)));
        headers.Add(AsterHeaders.OriginalEndpoint, StrictUtf8.GetBytes(TruncateString(endpointName, maxValueLength)));
        headers.Add(HeaderOriginalTopic, StrictUtf8.GetBytes(TruncateString(source.Topic, maxValueLength)));
        headers.Add(HeaderOriginalPartition, StrictUtf8.GetBytes(source.Partition.Value.ToString(CultureInfo.InvariantCulture)));
        headers.Add(HeaderOriginalOffset, StrictUtf8.GetBytes(source.Offset.Value.ToString(CultureInfo.InvariantCulture)));
    }

    private static byte[] TruncateHeaderValueBytes(byte[]? raw, int maxChars)
    {
        if (raw is null || raw.Length == 0)
        {
            return [];
        }

        // Bound decoding to at most 4 * maxChars + 4 bytes so arbitrarily huge poison headers are handled in O(1).
        var sliceLength = Math.Min(raw.Length, (maxChars * 4) + 4);
        var decoded = Encoding.UTF8.GetString(raw, 0, sliceLength);
        return StrictUtf8.GetBytes(TruncateString(decoded, maxChars));
    }

    private static string TruncateString(string value, int maxChars)
    {
        if (value.Length <= maxChars)
        {
            return value;
        }

        var len = maxChars;
        if (char.IsHighSurrogate(value[len - 1]))
        {
            len--;
        }

        return value[..len];
    }

    private static bool IsDeadLetterMetadataHeader(string key) =>
        string.Equals(key, AsterHeaders.DeadLetterReason, StringComparison.OrdinalIgnoreCase)
        || string.Equals(key, AsterHeaders.ExceptionType, StringComparison.OrdinalIgnoreCase)
        || string.Equals(key, AsterHeaders.OriginalEndpoint, StringComparison.OrdinalIgnoreCase)
        || string.Equals(key, HeaderOriginalTopic, StringComparison.OrdinalIgnoreCase)
        || string.Equals(key, HeaderOriginalPartition, StringComparison.OrdinalIgnoreCase)
        || string.Equals(key, HeaderOriginalOffset, StringComparison.OrdinalIgnoreCase);

    private static string? TryReadUtf8Header(Headers? headers, string key)
    {
        if (headers is null)
        {
            return null;
        }

        foreach (var h in headers)
        {
            if (string.Equals(h.Key, key, StringComparison.OrdinalIgnoreCase))
            {
                var bytes = h.GetValueBytes();
                if (bytes is null)
                {
                    return null;
                }

                try
                {
                    return StrictUtf8.GetString(bytes);
                }
                catch (DecoderFallbackException)
                {
                    return null;
                }
            }
        }

        return null;
    }

    private static void EnsureNotDuplicate(bool alreadySeen)
    {
        if (alreadySeen)
        {
            throw new MessageRejectedException("Incoming Kafka message contains duplicate ASTER headers.");
        }
    }

    private static string DecodeStrictUtf8(byte[]? bytes)
    {
        if (bytes is null)
        {
            throw new MessageRejectedException("Incoming Kafka header has a null byte value.");
        }

        try
        {
            return StrictUtf8.GetString(bytes);
        }
        catch (DecoderFallbackException)
        {
            throw new MessageRejectedException("Incoming Kafka header contains invalid UTF-8 bytes.");
        }
    }
}
