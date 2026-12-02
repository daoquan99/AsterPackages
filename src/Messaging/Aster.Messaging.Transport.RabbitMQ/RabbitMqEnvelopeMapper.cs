using System.Buffers.Text;
using System.Collections.ObjectModel;
using System.Globalization;
using System.Text;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Aster.Messaging.Transport.RabbitMQ;

internal static class RabbitMqEnvelopeMapper
{
    public const string DeadLetterExchangeName = "aster.dead-letter";
    public const string HeaderSchemaVersion = "aster-schema-version";
    public const string HeaderCreatedAt = "aster-created-at";
    public const string HeaderCausationId = "aster-causation-id";
    public const string HeaderTraceParent = "traceparent";
    public const string HeaderTenantId = "aster-tenant-id";
    public const string HeaderPartitionKey = "aster-partition-key";
    public const string HeaderDeadLetterReason = "aster-dead-letter-reason";
    public const string HeaderExceptionType = "aster-exception-type";
    public const string HeaderOriginalEndpoint = "aster-original-endpoint";

    // Escapes user-supplied headers starting with "x-" so they round-trip intact without colliding with
    // RabbitMQ broker "x-*" headers (which are always ignored on consume per tech-design-p4-p5 §6.3).
    private const string EscapedUserXPrefix = "aster-u-";
    private const string BrokerDeliveryCountHeader = "x-delivery-count";

    private static readonly long MinUnixTimeSeconds = DateTimeOffset.MinValue.ToUnixTimeSeconds();
    private static readonly long MaxUnixTimeSeconds = DateTimeOffset.MaxValue.ToUnixTimeSeconds();

    private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);
    private static readonly IReadOnlyDictionary<string, string> EmptyUserHeaders =
        new ReadOnlyDictionary<string, string>(new Dictionary<string, string>(0, StringComparer.Ordinal));

    public static string FormatOutgoingHeaderKey(string key) =>
        key.StartsWith("x-", StringComparison.OrdinalIgnoreCase)
            ? string.Concat(EscapedUserXPrefix, key)
            : key;

    public static BasicProperties ToBasicProperties(MessageEnvelope envelope)
    {
        var headers = new Dictionary<string, object?>(envelope.Headers.Count + 6, StringComparer.Ordinal)
        {
            [HeaderSchemaVersion] = envelope.SchemaVersion.ToString(CultureInfo.InvariantCulture),
            [HeaderCreatedAt] = envelope.CreatedAtUtc.ToString("O", CultureInfo.InvariantCulture),
        };

        if (envelope.CausationId is not null)
        {
            headers[HeaderCausationId] = envelope.CausationId;
        }

        if (envelope.TraceParent is not null)
        {
            headers[HeaderTraceParent] = envelope.TraceParent;
        }

        if (envelope.TenantId is not null)
        {
            headers[HeaderTenantId] = envelope.TenantId;
        }

        if (envelope.PartitionKey is not null)
        {
            headers[HeaderPartitionKey] = envelope.PartitionKey;
        }

        foreach (var kvp in envelope.Headers)
        {
            headers[FormatOutgoingHeaderKey(kvp.Key)] = kvp.Value;
        }

        return new BasicProperties
        {
            MessageId = envelope.MessageId,
            CorrelationId = envelope.CorrelationId,
            ContentType = envelope.ContentType,
            Type = envelope.MessageType,
            Timestamp = new AmqpTimestamp(envelope.CreatedAtUtc.ToUnixTimeSeconds()),
            DeliveryMode = DeliveryModes.Persistent,
            Headers = headers,
        };
    }

    /// <summary>
    /// Maps an AMQP delivery to a <see cref="TransportMessage"/>. Any mapping failure (missing/invalid metadata, malformed
    /// headers, out-of-range timestamp or any unexpected exception) surfaces as <see cref="MessageRejectedException"/>
    /// with a fixed message, no inner exception and no payload, so the caller always dead-letters as <c>rejected</c>.
    /// </summary>
    public static TransportMessage FromDelivery(
        BasicDeliverEventArgs ea,
        byte[] bodyCopy,
        string transportName,
        string endpointName,
        TimeProvider timeProvider)
    {
        try
        {
            return FromDeliveryCore(ea, bodyCopy, transportName, endpointName, timeProvider);
        }
        catch (MessageRejectedException)
        {
            throw;
        }
        catch (Exception)
        {
            throw new MessageRejectedException("Incoming AMQP message could not be mapped to a message envelope.");
        }
    }

    private static TransportMessage FromDeliveryCore(
        BasicDeliverEventArgs ea,
        byte[] bodyCopy,
        string transportName,
        string endpointName,
        TimeProvider timeProvider)
    {
        var props = ea.BasicProperties;
        var messageId = props.MessageId;
        var messageType = props.Type;
        var contentType = props.ContentType;

        if (string.IsNullOrEmpty(messageId) || string.IsNullOrEmpty(messageType) || string.IsNullOrEmpty(contentType))
        {
            throw new MessageRejectedException("Incoming AMQP message is missing required MessageId, Type, or ContentType properties.");
        }

        var correlationId = string.IsNullOrEmpty(props.CorrelationId) ? null : props.CorrelationId;
        var deliveryCount = ReadDeliveryCount(props.Headers, ea.Redelivered);

        int? schemaVersion = null;
        DateTimeOffset? createdAtUtc = null;
        string? causationId = null;
        string? traceParent = null;
        string? tenantId = null;
        string? partitionKey = null;
        string? replyTo = null;
        string? inReplyTo = null;
        var redeliveryCount = 0;

        Dictionary<string, string>? userHeaders = null;

        if (props.Headers is not null)
        {
            foreach (var kvp in props.Headers)
            {
                var key = kvp.Key;
                if (string.IsNullOrEmpty(key))
                {
                    continue;
                }

                if (string.Equals(key, AsterHeaders.RedeliveryCount, StringComparison.OrdinalIgnoreCase))
                {
                    if (!int.TryParse(DecodeStrictString(kvp.Value), NumberStyles.None, CultureInfo.InvariantCulture, out redeliveryCount)
                        || redeliveryCount is < 0 or > 1000)
                    {
                        throw new MessageRejectedException("Incoming redelivery count is invalid.");
                    }
                    continue;
                }

                if (string.Equals(key, AsterHeaders.ReplyTo, StringComparison.OrdinalIgnoreCase))
                {
                    replyTo = DecodeStrictString(kvp.Value);
                    continue;
                }
                if (string.Equals(key, AsterHeaders.InReplyTo, StringComparison.OrdinalIgnoreCase))
                {
                    inReplyTo = DecodeStrictString(kvp.Value);
                    continue;
                }

                // Ignore all broker x-* headers (x-delivery-count already read above).
                if (key.StartsWith("x-", StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }

                if (string.Equals(key, HeaderSchemaVersion, StringComparison.OrdinalIgnoreCase))
                {
                    schemaVersion = DecodeSchemaVersion(kvp.Value);
                    continue;
                }

                if (string.Equals(key, HeaderCreatedAt, StringComparison.OrdinalIgnoreCase))
                {
                    createdAtUtc = DecodeTimestamp(kvp.Value);
                    continue;
                }

                if (string.Equals(key, HeaderCausationId, StringComparison.OrdinalIgnoreCase))
                {
                    causationId = DecodeStrictString(kvp.Value);
                    continue;
                }

                if (string.Equals(key, HeaderTraceParent, StringComparison.OrdinalIgnoreCase))
                {
                    traceParent = DecodeStrictString(kvp.Value);
                    continue;
                }

                if (string.Equals(key, HeaderTenantId, StringComparison.OrdinalIgnoreCase))
                {
                    tenantId = DecodeStrictString(kvp.Value);
                    continue;
                }

                if (string.Equals(key, HeaderPartitionKey, StringComparison.OrdinalIgnoreCase))
                {
                    partitionKey = DecodeStrictString(kvp.Value);
                    continue;
                }

                if (key.StartsWith(EscapedUserXPrefix, StringComparison.Ordinal)
                    && key.Length > EscapedUserXPrefix.Length
                    && key.AsSpan(EscapedUserXPrefix.Length).StartsWith("x-".AsSpan(), StringComparison.OrdinalIgnoreCase))
                {
                    var originalKey = key[EscapedUserXPrefix.Length..];
                    (userHeaders ??= new Dictionary<string, string>(StringComparer.Ordinal))[originalKey] = DecodeStrictString(kvp.Value);
                    continue;
                }

                // Ignore unknown aster-* headers on consume (tech-design-p4-p5 §6.3 S4-B10).
                if (key.StartsWith(RabbitMqValidation.AsterReservedPrefix, StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }

                // Regular user header: strictly accept only UTF-8 byte[] or string.
                (userHeaders ??= new Dictionary<string, string>(StringComparer.Ordinal))[key] = DecodeStrictString(kvp.Value);
            }
        }

        if (!schemaVersion.HasValue || schemaVersion.Value < 1)
        {
            throw new MessageRejectedException("Incoming AMQP message is missing a valid aster-schema-version header.");
        }

        var effectiveCreatedAt = createdAtUtc
            ?? (props.IsTimestampPresent()
                ? FromAmqpTimestamp(props.Timestamp.UnixTime)
                : timeProvider.GetUtcNow());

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
            Headers: (IReadOnlyDictionary<string, string>?)userHeaders ?? EmptyUserHeaders,
            Body: bodyCopy);

        return new TransportMessage(envelope, transportName, endpointName, deliveryCount, redeliveryCount)
        {
            ReplyTo = replyTo,
            InReplyTo = inReplyTo,
        };
    }

    public static BasicProperties CreateDeadLetterProperties(
        IReadOnlyBasicProperties original,
        string endpointName,
        string reason,
        string? exceptionType)
    {
        var headers = new Dictionary<string, object?>(StringComparer.Ordinal);
        if (original.Headers is not null)
        {
            foreach (var kvp in original.Headers)
            {
                if (string.IsNullOrEmpty(kvp.Key) || kvp.Key.StartsWith("x-", StringComparison.OrdinalIgnoreCase))
                {
                    continue;
                }

                headers[kvp.Key] = kvp.Value;
            }
        }

        headers[HeaderDeadLetterReason] = reason;
        headers[HeaderExceptionType] = exceptionType ?? string.Empty;
        headers[HeaderOriginalEndpoint] = endpointName;

        var props = new BasicProperties
        {
            MessageId = original.MessageId,
            CorrelationId = original.CorrelationId,
            ContentType = original.ContentType,
            Type = original.Type,
            DeliveryMode = DeliveryModes.Persistent,
            Headers = headers,
        };

        if (original.IsTimestampPresent())
        {
            props.Timestamp = original.Timestamp;
        }

        return props;
    }

    private static DateTimeOffset FromAmqpTimestamp(long unixSeconds)
    {
        if (unixSeconds < MinUnixTimeSeconds || unixSeconds > MaxUnixTimeSeconds)
        {
            throw new MessageRejectedException("Incoming AMQP timestamp property is out of the supported range.");
        }

        return DateTimeOffset.FromUnixTimeSeconds(unixSeconds);
    }

    private static int ReadDeliveryCount(IDictionary<string, object?>? headers, bool redelivered)
    {
        if (headers is not null && headers.TryGetValue(BrokerDeliveryCountHeader, out var raw) && raw is not null)
        {
            long? brokerCount = raw switch
            {
                long l => l,
                int i => i,
                short s => s,
                sbyte sb => sb,
                byte b => b,
                ushort us => us,
                uint ui => ui,
                ulong ul when ul <= long.MaxValue => (long)ul,
                _ => null,
            };

            if (brokerCount.HasValue && brokerCount.Value >= 0)
            {
                return (int)Math.Min(brokerCount.Value + 1, int.MaxValue);
            }
        }

        return redelivered ? 2 : 1;
    }

    private static int DecodeSchemaVersion(object? value)
    {
        var parsed = value switch
        {
            int i => i,
            long l when l is >= 1 and <= int.MaxValue => (int)l,
            short s => s,
            byte b => b,
            string str when int.TryParse(str, NumberStyles.Integer, CultureInfo.InvariantCulture, out var v) => v,
            byte[] bytes => DecodeSchemaVersionSpan(bytes),
            ReadOnlyMemory<byte> mem => DecodeSchemaVersionSpan(mem.Span),
            _ => -1,
        };

        if (parsed < 1)
        {
            throw new MessageRejectedException("Incoming aster-schema-version header is invalid.");
        }

        return parsed;
    }

    private static int DecodeSchemaVersionSpan(ReadOnlySpan<byte> bytes)
    {
        if (Utf8Parser.TryParse(bytes, out int fast, out int consumed) && consumed == bytes.Length)
        {
            return fast;
        }

        return TryDecodeUtf8(bytes, out var str) && int.TryParse(str, NumberStyles.Integer, CultureInfo.InvariantCulture, out var v)
            ? v
            : -1;
    }

    private static DateTimeOffset DecodeTimestamp(object? value)
    {
        if (value is byte[] bytes)
        {
            return DecodeTimestampSpan(bytes);
        }

        if (value is ReadOnlyMemory<byte> mem)
        {
            return DecodeTimestampSpan(mem.Span);
        }

        var iso = DecodeStrictString(value);
        if (!DateTimeOffset.TryParse(iso, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var parsed))
        {
            throw new MessageRejectedException("Incoming aster-created-at header is not a valid ISO-8601 timestamp.");
        }

        return parsed;
    }

    private static DateTimeOffset DecodeTimestampSpan(ReadOnlySpan<byte> bytes)
    {
        if (bytes.Length is > 0 and <= 64)
        {
            var isAscii = true;
            for (var i = 0; i < bytes.Length; i++)
            {
                if (bytes[i] >= 0x80)
                {
                    isAscii = false;
                    break;
                }
            }

            if (isAscii)
            {
                Span<char> chars = stackalloc char[bytes.Length];
                for (var i = 0; i < bytes.Length; i++)
                {
                    chars[i] = (char)bytes[i];
                }

                if (!DateTimeOffset.TryParse(chars, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var parsed))
                {
                    throw new MessageRejectedException("Incoming aster-created-at header is not a valid ISO-8601 timestamp.");
                }

                return parsed;
            }
        }

        var iso = TryDecodeUtf8(bytes, out var decoded)
            ? decoded
            : throw new MessageRejectedException("Incoming AMQP header has an unsupported value type; only UTF-8 strings and byte arrays are allowed.");

        if (!DateTimeOffset.TryParse(iso, CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind, out var fallbackParsed))
        {
            throw new MessageRejectedException("Incoming aster-created-at header is not a valid ISO-8601 timestamp.");
        }

        return fallbackParsed;
    }

    private static string DecodeStrictString(object? value)
    {
        return value switch
        {
            string s => s,
            byte[] b when TryDecodeUtf8(b, out var decoded) => decoded,
            ReadOnlyMemory<byte> m when TryDecodeUtf8(m.Span, out var decoded) => decoded,
            _ => throw new MessageRejectedException("Incoming AMQP header has an unsupported value type; only UTF-8 strings and byte arrays are allowed."),
        };
    }

    private static bool TryDecodeUtf8(ReadOnlySpan<byte> bytes, out string decoded)
    {
        try
        {
            decoded = StrictUtf8.GetString(bytes);
            return true;
        }
        catch (DecoderFallbackException)
        {
            decoded = string.Empty;
            return false;
        }
    }
}
