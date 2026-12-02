using System.Collections.ObjectModel;
using MongoDB.Bson;

namespace Aster.Messaging.Persistence.MongoDb;

internal static class MongoDocumentMapper
{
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

    public static BsonDocument WrapLiteral(BsonValue value)
        => new("$literal", value);

    public static BsonDocument ToBsonEnvelope(MessageEnvelope envelope)
    {
        ArgumentNullException.ThrowIfNull(envelope);

        var headersArray = new BsonArray();
        if (envelope.Headers is { Count: > 0 })
        {
            foreach (var kv in envelope.Headers)
            {
                headersArray.Add(new BsonDocument
                {
                    ["k"] = kv.Key,
                    ["v"] = kv.Value
                });
            }
        }

        return new BsonDocument
        {
            ["messageId"] = envelope.MessageId,
            ["messageType"] = envelope.MessageType,
            ["schemaVersion"] = envelope.SchemaVersion,
            ["contentType"] = envelope.ContentType,
            ["payload"] = new BsonBinaryData(envelope.Body.ToArray(), BsonBinarySubType.Binary),
            ["createdAtUtc"] = new BsonDateTime(envelope.CreatedAtUtc.UtcDateTime),
            ["correlationId"] = envelope.CorrelationId is null ? BsonNull.Value : (BsonValue)envelope.CorrelationId,
            ["causationId"] = envelope.CausationId is null ? BsonNull.Value : (BsonValue)envelope.CausationId,
            ["traceParent"] = envelope.TraceParent is null ? BsonNull.Value : (BsonValue)envelope.TraceParent,
            ["tenantId"] = envelope.TenantId is null ? BsonNull.Value : (BsonValue)envelope.TenantId,
            ["partitionKey"] = envelope.PartitionKey is null ? BsonNull.Value : (BsonValue)envelope.PartitionKey,
            ["headers"] = headersArray
        };
    }

    public static MessageEnvelope ReadEnvelope(BsonDocument envDoc)
    {
        var headers = new Dictionary<string, string>(StringComparer.Ordinal);
        if (envDoc.TryGetValue("headers", out var headersVal) && headersVal is BsonArray arr)
        {
            foreach (var item in arr)
            {
                if (item is BsonDocument hd &&
                    hd.TryGetValue("k", out var k) && k.IsString &&
                    hd.TryGetValue("v", out var v) && v.IsString)
                {
                    headers[k.AsString] = v.AsString;
                }
            }
        }

        var payloadBytes = envDoc["payload"].AsBsonBinaryData.Bytes;
        var createdAt = new DateTimeOffset(DateTime.SpecifyKind(envDoc["createdAtUtc"].ToUniversalTime(), DateTimeKind.Utc));

        return new MessageEnvelope(
            MessageId: envDoc["messageId"].AsString,
            MessageType: envDoc["messageType"].AsString,
            SchemaVersion: envDoc.TryGetValue("schemaVersion", out var sv) && sv.IsInt32 ? sv.AsInt32 : 1,
            ContentType: GetNullableString(envDoc, "contentType") ?? "application/json",
            CreatedAtUtc: createdAt,
            CorrelationId: GetNullableString(envDoc, "correlationId"),
            CausationId: GetNullableString(envDoc, "causationId"),
            TraceParent: GetNullableString(envDoc, "traceParent"),
            TenantId: GetNullableString(envDoc, "tenantId"),
            PartitionKey: GetNullableString(envDoc, "partitionKey"),
            Headers: new ReadOnlyDictionary<string, string>(headers),
            Body: payloadBytes);
    }

    public static BsonDocument BuildOutboxUpsertSetDocument(
        Guid deliveryId,
        string transportName,
        string destination,
        string? routingKey,
        MessageEnvelope envelope,
        DateTimeOffset? notBeforeUtc,
        bool isImmediate = false)
    {
        var nextAttempt = isImmediate || notBeforeUtc is null
            ? (BsonValue)"$$NOW"
            : new BsonDateTime(notBeforeUtc.Value.UtcDateTime);

        var envDoc = ToBsonEnvelope(envelope);

        return new BsonDocument
        {
            ["_id"] = GuidToBson(deliveryId),
            ["messageId"] = WrapLiteral((BsonValue)envelope.MessageId),
            ["transportName"] = WrapLiteral((BsonValue)transportName),
            ["destination"] = WrapLiteral((BsonValue)destination),
            ["routingKey"] = routingKey is null ? BsonNull.Value : WrapLiteral((BsonValue)routingKey),
            ["status"] = (int)OutboxDeliveryStatus.Pending,
            ["attemptCount"] = 0,
            ["createdAtUtc"] = "$$NOW",
            ["nextAttemptAtUtc"] = nextAttempt,
            ["leaseUntilUtc"] = BsonNull.Value,
            ["leaseToken"] = BsonNull.Value,
            ["publishedAtUtc"] = BsonNull.Value,
            ["deadLetteredAtUtc"] = BsonNull.Value,
            ["lastError"] = BsonNull.Value,
            ["env"] = WrapLiteral(envDoc)
        };
    }

    public static ClaimedOutboxDelivery ReadClaimedDelivery(BsonDocument doc)
    {
        var deliveryId = BsonToGuid(doc["_id"]);
        var leaseToken = BsonToGuid(doc["leaseToken"]);
        var attemptCount = doc["attemptCount"].AsInt32;
        var transportName = doc["transportName"].AsString;
        var destination = doc["destination"].AsString;
        var routingKey = GetNullableString(doc, "routingKey");
        var envelope = ReadEnvelope(doc["env"].AsBsonDocument);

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
        var envDoc = doc["env"].AsBsonDocument;
        var deliveryId = BsonToGuid(doc["_id"]);
        var messageId = doc["messageId"].AsString;
        var messageType = envDoc["messageType"].AsString;
        var schemaVersion = envDoc.TryGetValue("schemaVersion", out var sv) && sv.IsInt32 ? sv.AsInt32 : 1;
        var transportName = doc["transportName"].AsString;
        var destination = doc["destination"].AsString;
        var attemptCount = doc["attemptCount"].AsInt32;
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

    public static BsonDocument BuildInboxId(string messageId, string consumerName)
        => new()
        {
            ["m"] = messageId,
            ["c"] = consumerName
        };

    public static BsonDocument BuildSagaId(string sagaName, string correlationId)
        => new()
        {
            ["n"] = sagaName,
            ["k"] = correlationId
        };

    public static string? GetNullableString(BsonDocument doc, string fieldName)
        => doc.TryGetValue(fieldName, out var val) && val.IsString ? val.AsString : null;
}
