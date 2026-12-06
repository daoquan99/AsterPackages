using System.Collections.ObjectModel;
using MongoDB.Bson;

namespace Aster.Messaging.Persistence.MongoDb;

internal static class MongoDocumentMapper
{
    private static readonly IReadOnlyDictionary<string, string> EmptyHeaders =
        new ReadOnlyDictionary<string, string>(new Dictionary<string, string>(StringComparer.Ordinal));

    public static BsonBinaryData GuidToBson(Guid value)
        => new(value, GuidRepresentation.Standard);

    public static Guid BsonToGuid(BsonValue value)
    {
        if (value is BsonBinaryData bin)
        {
            if (bin.SubType == BsonBinarySubType.UuidStandard)
            {
                return bin.ToGuid(GuidRepresentation.Standard);
            }

            if (bin.SubType == BsonBinarySubType.UuidLegacy)
            {
                return bin.ToGuid(GuidRepresentation.CSharpLegacy);
            }
        }

        throw new FormatException("Expected a BSON binary UUID value.");
    }

    public static bool TryBsonToGuid(BsonValue? value, out Guid guid)
    {
        if (value is BsonBinaryData bin && bin.Bytes.Length == 16)
        {
            if (bin.SubType == BsonBinarySubType.UuidStandard)
            {
                guid = bin.ToGuid(GuidRepresentation.Standard);
                return true;
            }

            if (bin.SubType == BsonBinarySubType.UuidLegacy)
            {
                guid = bin.ToGuid(GuidRepresentation.CSharpLegacy);
                return true;
            }
        }

        guid = Guid.Empty;
        return false;
    }

    public static BsonDocument WrapLiteral(BsonValue value)
        => new("$literal", value);

    public static BsonDocument ToBsonEnvelope(MessageEnvelope envelope)
    {
        ArgumentNullException.ThrowIfNull(envelope);

        var headersDoc = new BsonDocument();
        if (envelope.Headers is { Count: > 0 })
        {
            foreach (var kv in envelope.Headers)
            {
                headersDoc[kv.Key] = kv.Value;
            }
        }

        return new BsonDocument
        {
            ["id"] = envelope.MessageId,
            ["type"] = envelope.MessageType,
            ["ver"] = envelope.SchemaVersion,
            ["ct"] = envelope.ContentType,
            ["created"] = new BsonDateTime(envelope.CreatedAtUtc.UtcDateTime),
            ["corr"] = envelope.CorrelationId is null ? BsonNull.Value : (BsonValue)envelope.CorrelationId,
            ["cause"] = envelope.CausationId is null ? BsonNull.Value : (BsonValue)envelope.CausationId,
            ["tp"] = envelope.TraceParent is null ? BsonNull.Value : (BsonValue)envelope.TraceParent,
            ["tenant"] = envelope.TenantId is null ? BsonNull.Value : (BsonValue)envelope.TenantId,
            ["pk"] = envelope.PartitionKey is null ? BsonNull.Value : (BsonValue)envelope.PartitionKey,
            ["h"] = headersDoc,
            ["body"] = new BsonBinaryData(envelope.Body.ToArray(), BsonBinarySubType.Binary)
        };
    }

    public static MessageEnvelope ReadEnvelope(BsonDocument envDoc)
    {
        if (!envDoc.TryGetValue("id", out var idVal) || !idVal.IsString ||
            !envDoc.TryGetValue("type", out var typeVal) || !typeVal.IsString ||
            !TryGetInt32(envDoc, "ver", out var schemaVersion) ||
            !envDoc.TryGetValue("ct", out var ctVal) || !ctVal.IsString ||
            !envDoc.TryGetValue("created", out var createdVal) || !createdVal.IsValidDateTime ||
            !envDoc.TryGetValue("body", out var bodyVal) || bodyVal is not BsonBinaryData bodyBin)
        {
            return CreateInvalidEnvelopeSentinel();
        }

        var headers = new Dictionary<string, string>(StringComparer.Ordinal);
        if (envDoc.TryGetValue("h", out var headersVal) && !headersVal.IsBsonNull)
        {
            if (headersVal is not BsonDocument hd)
            {
                return CreateInvalidEnvelopeSentinel();
            }

            foreach (var element in hd)
            {
                if (!element.Value.IsString)
                {
                    return CreateInvalidEnvelopeSentinel();
                }

                headers[element.Name] = element.Value.AsString;
            }
        }

        var createdAt = new DateTimeOffset(DateTime.SpecifyKind(createdVal.ToUniversalTime(), DateTimeKind.Utc));

        return new MessageEnvelope(
            MessageId: idVal.AsString,
            MessageType: typeVal.AsString,
            SchemaVersion: schemaVersion,
            ContentType: ctVal.AsString,
            CreatedAtUtc: createdAt,
            CorrelationId: GetNullableString(envDoc, "corr"),
            CausationId: GetNullableString(envDoc, "cause"),
            TraceParent: GetNullableString(envDoc, "tp"),
            TenantId: GetNullableString(envDoc, "tenant"),
            PartitionKey: GetNullableString(envDoc, "pk"),
            Headers: new ReadOnlyDictionary<string, string>(headers),
            Body: bodyBin.Bytes);
    }

    public static BsonDocument BuildOutboxUpsertSetDocument(
        Guid deliveryId,
        Guid outboxMessageId,
        string transportName,
        string destination,
        string? routingKey,
        MessageEnvelope envelope,
        DateTimeOffset? notBeforeUtc)
    {
        var nextAttempt = notBeforeUtc is null
            ? (BsonValue)"$$NOW"
            : new BsonDocument("$max", new BsonArray
            {
                "$$NOW",
                new BsonDateTime(notBeforeUtc.Value.UtcDateTime)
            });

        var envDoc = ToBsonEnvelope(envelope);

        return new BsonDocument
        {
            ["_id"] = GuidToBson(deliveryId),
            ["outboxMessageId"] = GuidToBson(outboxMessageId),
            ["status"] = (int)OutboxDeliveryStatus.Pending,
            ["transportName"] = WrapLiteral((BsonValue)transportName),
            ["destination"] = WrapLiteral((BsonValue)destination),
            ["routingKey"] = routingKey is null ? BsonNull.Value : WrapLiteral((BsonValue)routingKey),
            ["attemptCount"] = 0,
            ["nextAttemptAtUtc"] = nextAttempt,
            ["leaseToken"] = BsonNull.Value,
            ["leaseUntilUtc"] = BsonNull.Value,
            ["createdAtUtc"] = "$$NOW",
            ["publishedAtUtc"] = BsonNull.Value,
            ["deadLetteredAtUtc"] = BsonNull.Value,
            ["lastError"] = BsonNull.Value,
            ["env"] = WrapLiteral(envDoc)
        };
    }

    public static ClaimedOutboxDelivery ReadClaimedDelivery(BsonDocument doc)
    {
        var deliveryId = TryBsonToGuid(doc.GetValue("_id", BsonNull.Value), out var id) ? id : Guid.Empty;
        var leaseToken = TryBsonToGuid(doc.GetValue("leaseToken", BsonNull.Value), out var lt) ? lt : Guid.Empty;
        var hasValidAttempt = TryGetInt32(doc, "attemptCount", out var attemptCount);
        if (!hasValidAttempt)
        {
            attemptCount = 1;
        }

        var rawTransport = GetNullableString(doc, "transportName");
        var rawDestination = GetNullableString(doc, "destination");
        var routingKey = GetNullableString(doc, "routingKey");

        var hasValidOuter = rawTransport is not null && rawDestination is not null && hasValidAttempt;
        var transportName = rawTransport ?? string.Empty;
        var destination = hasValidOuter ? rawDestination! : string.Empty;
        var envelope = hasValidOuter && doc.TryGetValue("env", out var envVal) && envVal is BsonDocument envDoc
            ? ReadEnvelope(envDoc)
            : CreateInvalidEnvelopeSentinel();

        return new ClaimedOutboxDelivery(
            deliveryId,
            leaseToken,
            attemptCount,
            transportName,
            destination,
            routingKey,
            envelope);
    }

    public static OutboxDeadLetteredDelivery ReadDeadLetteredDelivery(BsonDocument doc)
    {
        var envDoc = doc.TryGetValue("env", out var ev) && ev is BsonDocument ed ? ed : new BsonDocument();
        var deliveryId = TryBsonToGuid(doc.GetValue("_id", BsonNull.Value), out var id) ? id : Guid.Empty;
        var messageId = GetNullableString(envDoc, "id") ?? string.Empty;
        var messageType = GetNullableString(envDoc, "type") ?? string.Empty;
        var schemaVersion = TryGetInt32(envDoc, "ver", out var sv) ? sv : 0;
        var transportName = GetNullableString(doc, "transportName") ?? string.Empty;
        var destination = GetNullableString(doc, "destination") ?? string.Empty;
        var attemptCount = TryGetInt32(doc, "attemptCount", out var ac) ? ac : 0;
        DateTime? deadLetteredAtUtc = doc.TryGetValue("deadLetteredAtUtc", out var dlqAt) && dlqAt.IsValidDateTime
            ? DateTime.SpecifyKind(dlqAt.ToUniversalTime(), DateTimeKind.Utc)
            : null;
        var lastError = GetNullableString(doc, "lastError");

        return new OutboxDeadLetteredDelivery(
            deliveryId,
            messageId,
            messageType,
            schemaVersion,
            transportName,
            destination,
            attemptCount,
            deadLetteredAtUtc,
            lastError);
    }

    public static BsonDocument BuildInboxId(string consumerName, string transportName, string messageId)
        => new()
        {
            ["c"] = consumerName,
            ["t"] = transportName,
            ["m"] = messageId
        };

    public static BsonDocument BuildSagaId(string sagaName, string correlationId)
        => new()
        {
            ["s"] = sagaName,
            ["c"] = correlationId
        };

    public static string? GetNullableString(BsonDocument doc, string fieldName)
        => doc.TryGetValue(fieldName, out var val) && val.IsString ? val.AsString : null;

    private static bool TryGetInt32(BsonDocument doc, string fieldName, out int value)
    {
        if (doc.TryGetValue(fieldName, out var val))
        {
            if (val.IsInt32)
            {
                value = val.AsInt32;
                return true;
            }

            if (val.IsInt64 && val.AsInt64 is >= int.MinValue and <= int.MaxValue)
            {
                value = (int)val.AsInt64;
                return true;
            }
        }

        value = 0;
        return false;
    }

    public static MessageEnvelope CreateInvalidEnvelopeSentinel() =>
        new(
            MessageId: string.Empty,
            MessageType: string.Empty,
            SchemaVersion: 0,
            ContentType: string.Empty,
            CreatedAtUtc: DateTimeOffset.UnixEpoch,
            CorrelationId: null,
            CausationId: null,
            TraceParent: null,
            TenantId: null,
            PartitionKey: null,
            Headers: EmptyHeaders,
            Body: ReadOnlyMemory<byte>.Empty);
}
