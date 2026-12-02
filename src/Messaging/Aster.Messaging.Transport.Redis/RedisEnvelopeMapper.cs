using System.Globalization;
using System.Text;
using StackExchange.Redis;

namespace Aster.Messaging.Transport.Redis;

internal readonly record struct MappedRedisEnvelope(
    MessageEnvelope Envelope,
    string? ReplyTo,
    string? InReplyTo);

internal static class RedisEnvelopeMapper
{
    internal const string HeaderPrefix = "h:";
    internal const string OriginalStreamField = "aster-original-stream";
    internal const string OriginalIdField = "aster-original-id";

    private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    private static readonly HashSet<string> DeadLetterFieldsToStrip = new(StringComparer.Ordinal)
    {
        AsterHeaders.DeadLetterReason,
        AsterHeaders.ExceptionType,
        OriginalStreamField,
        OriginalIdField,
        AsterHeaders.OriginalEndpoint,
        AsterHeaders.DeadLetterBodyDropped,
        AsterHeaders.RedeliveryCount,
    };

    public static NameValueEntry[] ToStreamEntries(MessageEnvelope envelope)
    {
        var list = new List<NameValueEntry>(12 + envelope.Headers.Count)
        {
            new("id", envelope.MessageId),
            new("type", envelope.MessageType),
            new("ver", envelope.SchemaVersion.ToString(CultureInfo.InvariantCulture)),
            new("ct", envelope.ContentType),
            new("created", envelope.CreatedAtUtc.ToString("O", CultureInfo.InvariantCulture)),
        };

        if (envelope.CorrelationId is not null)
        {
            list.Add(new NameValueEntry("corr", envelope.CorrelationId));
        }

        if (envelope.CausationId is not null)
        {
            list.Add(new NameValueEntry("cause", envelope.CausationId));
        }

        if (envelope.TraceParent is not null)
        {
            list.Add(new NameValueEntry("tp", envelope.TraceParent));
        }

        if (envelope.TenantId is not null)
        {
            list.Add(new NameValueEntry("tenant", envelope.TenantId));
        }

        if (envelope.PartitionKey is not null)
        {
            list.Add(new NameValueEntry("pk", envelope.PartitionKey));
        }

        foreach (var kvp in envelope.Headers)
        {
            if (string.Equals(kvp.Key, "tracestate", StringComparison.Ordinal))
            {
                list.Add(new NameValueEntry("ts", kvp.Value));
            }
            else if (string.Equals(kvp.Key, AsterHeaders.ReplyTo, StringComparison.Ordinal))
            {
                list.Add(new NameValueEntry("rt", kvp.Value));
            }
            else if (string.Equals(kvp.Key, AsterHeaders.InReplyTo, StringComparison.Ordinal))
            {
                list.Add(new NameValueEntry("irt", kvp.Value));
            }
            else
            {
                list.Add(new NameValueEntry(HeaderPrefix + kvp.Key, kvp.Value));
            }
        }

        list.Add(new NameValueEntry("body", envelope.Body.ToArray()));
        return list.ToArray();
    }

    public static MappedRedisEnvelope FromStreamEntry(StreamEntry entry, int? maxMessageBytes = null)
    {
        if (entry.Values is null || entry.Values.Length == 0)
        {
            throw new MessageRejectedException("Redis stream entry contains no fields.");
        }

        if (maxMessageBytes is { } limit)
        {
            long totalWireBytes = 0;
            for (var i = 0; i < entry.Values.Length; i++)
            {
                var nv = entry.Values[i];
                totalWireBytes += GetRedisValueByteLength(nv.Name) + GetRedisValueByteLength(nv.Value);
                if (totalWireBytes > limit)
                {
                    throw new MessageRejectedException(
                        $"Redis stream entry size exceeds configured MaxMessageBytes ({limit}).");
                }
            }
        }

        var seenFields = new HashSet<string>(StringComparer.Ordinal);
        string? messageId = null;
        string? messageType = null;
        int? schemaVersion = null;
        string? contentType = null;
        DateTimeOffset? createdAtUtc = null;
        string? correlationId = null;
        string? causationId = null;
        string? traceParent = null;
        string? traceState = null;
        string? tenantId = null;
        string? partitionKey = null;
        string? replyTo = null;
        string? inReplyTo = null;
        byte[]? body = null;
        Dictionary<string, string>? headers = null;

        for (var i = 0; i < entry.Values.Length; i++)
        {
            var nv = entry.Values[i];
            var fieldName = DecodeStrictUtf8(nv.Name, "field-name");
            if (!seenFields.Add(fieldName))
            {
                throw new MessageRejectedException($"Duplicate Redis stream field '{fieldName}'.");
            }

            switch (fieldName)
            {
                case "id":
                    messageId = DecodeStrictUtf8(nv.Value, "id");
                    break;
                case "type":
                    messageType = DecodeStrictUtf8(nv.Value, "type");
                    break;
                case "ver":
                    var verText = DecodeStrictUtf8(nv.Value, "ver");
                    if (!int.TryParse(verText, NumberStyles.Integer, CultureInfo.InvariantCulture, out var ver) || ver < 1)
                    {
                        throw new MessageRejectedException("Invalid Redis stream field 'ver'.");
                    }

                    schemaVersion = ver;
                    break;
                case "ct":
                    contentType = DecodeStrictUtf8(nv.Value, "ct");
                    break;
                case "created":
                    var createdText = DecodeStrictUtf8(nv.Value, "created");
                    if (!DateTimeOffset.TryParse(
                            createdText,
                            CultureInfo.InvariantCulture,
                            DateTimeStyles.RoundtripKind,
                            out var parsedDate))
                    {
                        throw new MessageRejectedException("Invalid Redis stream field 'created'.");
                    }

                    createdAtUtc = parsedDate;
                    break;
                case "corr":
                    correlationId = DecodeStrictUtf8(nv.Value, "corr");
                    break;
                case "cause":
                    causationId = DecodeStrictUtf8(nv.Value, "cause");
                    break;
                case "tp":
                    traceParent = DecodeStrictUtf8(nv.Value, "tp");
                    break;
                case "ts":
                    traceState = DecodeStrictUtf8(nv.Value, "ts");
                    break;
                case "tenant":
                    tenantId = DecodeStrictUtf8(nv.Value, "tenant");
                    break;
                case "pk":
                    partitionKey = DecodeStrictUtf8(nv.Value, "pk");
                    break;
                case "rt":
                    replyTo = DecodeStrictUtf8(nv.Value, "rt");
                    break;
                case "irt":
                    inReplyTo = DecodeStrictUtf8(nv.Value, "irt");
                    break;
                case "body":
                    if (nv.Value.IsNull)
                    {
                        throw new MessageRejectedException("Redis stream field 'body' cannot be null.");
                    }

                    body = (byte[]?)nv.Value ?? [];
                    break;
                default:
                    if (fieldName.StartsWith(HeaderPrefix, StringComparison.Ordinal))
                    {
                        var headerKey = fieldName[HeaderPrefix.Length..];
                        if (headerKey.Length == 0 || headerKey.Length > RedisValidation.MaxHeaderKeyLength)
                        {
                            throw new MessageRejectedException("Invalid Redis stream user header key.");
                        }

                        headers ??= new Dictionary<string, string>(StringComparer.Ordinal);
                        if (headers.Count >= RedisValidation.MaxHeaderCount)
                        {
                            throw new MessageRejectedException("Redis stream entry exceeds MaxHeaderCount.");
                        }

                        headers[headerKey] = DecodeStrictUtf8(nv.Value, "header-value");
                    }
                    else if (fieldName.StartsWith("aster-", StringComparison.Ordinal))
                    {
                        // Forward-compatible aster-* metadata fields are safely ignored on consume.
                    }
                    else
                    {
                        throw new MessageRejectedException($"Unknown Redis stream field '{fieldName}'.");
                    }

                    break;
            }
        }

        if (string.IsNullOrEmpty(messageId)
            || string.IsNullOrEmpty(messageType)
            || schemaVersion is null
            || string.IsNullOrEmpty(contentType)
            || createdAtUtc is null
            || body is null)
        {
            throw new MessageRejectedException("Redis stream entry is missing one or more required fields.");
        }

        if (traceState is not null)
        {
            headers ??= new Dictionary<string, string>(StringComparer.Ordinal);
            headers["tracestate"] = traceState;
        }

        var envelope = new MessageEnvelope(
            messageId,
            messageType,
            schemaVersion.Value,
            contentType,
            createdAtUtc.Value,
            correlationId,
            causationId,
            traceParent,
            tenantId,
            partitionKey,
            headers ?? (IReadOnlyDictionary<string, string>)new Dictionary<string, string>(),
            body);

        return new MappedRedisEnvelope(envelope, replyTo, inReplyTo);
    }

    public static NameValueEntry[] CreateDeadLetterEntries(
        StreamEntry originalEntry,
        string reason,
        string? exceptionType,
        string originalStream,
        string originalId)
    {
        var originalValues = originalEntry.Values ?? [];
        var list = new List<NameValueEntry>(originalValues.Length + 4);

        for (var i = 0; i < originalValues.Length; i++)
        {
            var nv = originalValues[i];
            var name = nv.Name.ToString();
            if (!DeadLetterFieldsToStrip.Contains(name))
            {
                list.Add(nv);
            }
        }

        list.Add(new NameValueEntry(AsterHeaders.DeadLetterReason, reason));
        if (!string.IsNullOrEmpty(exceptionType))
        {
            list.Add(new NameValueEntry(AsterHeaders.ExceptionType, exceptionType));
        }

        list.Add(new NameValueEntry(OriginalStreamField, originalStream));
        list.Add(new NameValueEntry(OriginalIdField, originalId));
        return list.ToArray();
    }

    public static NameValueEntry[] CreateRequeueEntries(StreamEntry dlqEntry)
    {
        var values = dlqEntry.Values ?? [];
        var list = new List<NameValueEntry>(values.Length);
        for (var i = 0; i < values.Length; i++)
        {
            var nv = values[i];
            var name = nv.Name.ToString();
            if (!DeadLetterFieldsToStrip.Contains(name))
            {
                list.Add(nv);
            }
        }

        return list.ToArray();
    }

    public static DeadLetterMessageInfo ToDeadLetterMessageInfo(StreamEntry dlqEntry)
    {
        var messageId = string.Empty;
        var messageType = string.Empty;
        var schemaVersion = 1;
        string? reason = null;
        string? exceptionType = null;
        var createdAt = DateTimeOffset.MinValue;
        string? correlationId = null;

        var values = dlqEntry.Values ?? [];
        for (var i = 0; i < values.Length; i++)
        {
            var nv = values[i];
            switch (nv.Name.ToString())
            {
                case "id":
                    messageId = TryDecodeUtf8(nv.Value) ?? string.Empty;
                    break;
                case "type":
                    messageType = TryDecodeUtf8(nv.Value) ?? string.Empty;
                    break;
                case "ver":
                    if (int.TryParse(TryDecodeUtf8(nv.Value), NumberStyles.Integer, CultureInfo.InvariantCulture, out var ver) && ver >= 1)
                    {
                        schemaVersion = ver;
                    }

                    break;
                case "created":
                    if (DateTimeOffset.TryParse(
                            TryDecodeUtf8(nv.Value),
                            CultureInfo.InvariantCulture,
                            DateTimeStyles.RoundtripKind,
                            out var parsed))
                    {
                        createdAt = parsed;
                    }

                    break;
                case "corr":
                    correlationId = TryDecodeUtf8(nv.Value);
                    break;
                case AsterHeaders.DeadLetterReason:
                    reason = TryDecodeUtf8(nv.Value);
                    break;
                case AsterHeaders.ExceptionType:
                    exceptionType = TryDecodeUtf8(nv.Value);
                    break;
            }
        }

        return new DeadLetterMessageInfo(
            messageId,
            messageType,
            schemaVersion,
            reason,
            exceptionType,
            createdAt,
            correlationId);
    }

    private static string DecodeStrictUtf8(RedisValue value, string fieldLabel)
    {
        if (value.IsNull)
        {
            throw new MessageRejectedException($"Redis stream field '{fieldLabel}' cannot be null.");
        }

        byte[]? bytes = value;
        if (bytes is null)
        {
            throw new MessageRejectedException($"Redis stream field '{fieldLabel}' cannot be null.");
        }

        try
        {
            return StrictUtf8.GetString(bytes);
        }
        catch (DecoderFallbackException)
        {
            throw new MessageRejectedException($"Redis stream field '{fieldLabel}' contains invalid UTF-8.");
        }
    }

    private static string? TryDecodeUtf8(RedisValue value)
    {
        if (value.IsNull)
        {
            return null;
        }

        byte[]? bytes = value;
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

    private static long GetRedisValueByteLength(RedisValue value)
    {
        if (value.IsNull)
        {
            return 0;
        }

        byte[]? bytes = value;
        return bytes?.Length ?? 0;
    }
}
