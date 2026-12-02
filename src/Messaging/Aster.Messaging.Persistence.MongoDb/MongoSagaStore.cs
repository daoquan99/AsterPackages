using System.Text.Json;
using Aster.Messaging.Sagas;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Driver;

namespace Aster.Messaging.Persistence.MongoDb;

internal sealed class MongoSagaStore : ISagaStore
{
    private static readonly JsonSerializerOptions JsonOptions = new(JsonSerializerDefaults.Web);

    private readonly IMongoClient _client;
    private readonly AsterMongoMessagingOptions _messagingOptions;
    private readonly AsterMongoSagaStoreOptions _sagaOptions;
    private readonly MongoConsumeSessionAccessor _sessionAccessor;
    private readonly TimeProvider _timeProvider;
    private readonly string _collectionName;

    public MongoSagaStore(
        IMongoClient client,
        IOptions<AsterMongoMessagingOptions> messagingOptions,
        IOptions<AsterMongoSagaStoreOptions> sagaOptions,
        MongoConsumeSessionAccessor sessionAccessor,
        TimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentNullException.ThrowIfNull(messagingOptions);
        ArgumentNullException.ThrowIfNull(sagaOptions);
        ArgumentNullException.ThrowIfNull(sessionAccessor);
        ArgumentNullException.ThrowIfNull(timeProvider);

        _client = client;
        _messagingOptions = messagingOptions.Value;
        _sagaOptions = sagaOptions.Value;
        _sessionAccessor = sessionAccessor;
        _timeProvider = timeProvider;
        _collectionName = MongoCollectionNames.Sagas(_messagingOptions.CollectionPrefix);
    }

    public bool CanStore(Type sagaDataType)
    {
        ArgumentNullException.ThrowIfNull(sagaDataType);
        return _sagaOptions.Sagas.Contains(sagaDataType);
    }

    public async Task<SagaInstance<TData>?> Load<TData>(
        string sagaName,
        string correlationId,
        CancellationToken cancellationToken = default)
        where TData : class
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sagaName);
        ArgumentException.ThrowIfNullOrWhiteSpace(correlationId);
        EnsureCanStore<TData>();

        var idDoc = MongoDocumentMapper.BuildSagaId(sagaName, correlationId);
        var filter = new BsonDocument("_id", idDoc);

        var session = GetActiveSession();
        var doc = session is not null
            ? await GetRawCollection().Find(session, filter).FirstOrDefaultAsync(cancellationToken).ConfigureAwait(false)
            : await GetStandaloneCollection().Find(filter).FirstOrDefaultAsync(cancellationToken).ConfigureAwait(false);

        if (doc is null)
        {
            return null;
        }

        var state = doc["state"].AsString;
        var tenantId = MongoDocumentMapper.GetNullableString(doc, "tenantId");
        var dataBytes = doc["data"].AsBsonBinaryData.Bytes;
        var data = JsonSerializer.Deserialize<TData>(dataBytes, JsonOptions)
            ?? throw new InvalidOperationException($"Failed to deserialize saga data for type '{typeof(TData).Name}'.");

        var version = doc["version"].ToInt64();
        DateTimeOffset? completedAtUtc = doc.TryGetValue("completedAtUtc", out var cat) && cat.IsValidDateTime
            ? new DateTimeOffset(DateTime.SpecifyKind(cat.ToUniversalTime(), DateTimeKind.Utc))
            : null;

        return new SagaInstance<TData>(
            sagaName,
            correlationId,
            state,
            data,
            completedAtUtc,
            concurrencyToken: version,
            tenantId: tenantId);
    }

    public async Task Insert<TData>(SagaInstance<TData> instance, CancellationToken cancellationToken = default)
        where TData : class
    {
        ArgumentNullException.ThrowIfNull(instance);
        ArgumentException.ThrowIfNullOrWhiteSpace(instance.SagaName);
        ArgumentException.ThrowIfNullOrWhiteSpace(instance.CorrelationId);
        EnsureCanStore<TData>();

        var dataBytes = SerializeAndValidateSize(instance.Data);
        var nowUtc = _timeProvider.GetUtcNow().UtcDateTime;
        var idDoc = MongoDocumentMapper.BuildSagaId(instance.SagaName, instance.CorrelationId);

        var doc = new BsonDocument
        {
            ["_id"] = idDoc,
            ["sagaName"] = instance.SagaName,
            ["correlationId"] = instance.CorrelationId,
            ["state"] = instance.State,
            ["tenantId"] = instance.TenantId is null ? BsonNull.Value : (BsonValue)instance.TenantId,
            ["version"] = 1L,
            ["createdAtUtc"] = new BsonDateTime(nowUtc),
            ["updatedAtUtc"] = new BsonDateTime(nowUtc),
            ["data"] = new BsonBinaryData(dataBytes, BsonBinarySubType.Binary)
        };

        if (instance.CompletedAtUtc is { } completedAt)
        {
            // Omit completedAtUtc on uncompleted sagas so MongoDB TTL index never deletes active sagas (ADR-028 §7).
            doc["completedAtUtc"] = new BsonDateTime(completedAt.UtcDateTime);
        }

        var session = GetActiveSession();
        try
        {
            if (session is not null)
            {
                await GetRawCollection().InsertOneAsync(session, doc, cancellationToken: cancellationToken).ConfigureAwait(false);
            }
            else
            {
                await GetStandaloneCollection().InsertOneAsync(doc, cancellationToken: cancellationToken).ConfigureAwait(false);
            }
        }
        catch (Exception ex) when (MongoValidation.IsDuplicateKeyException(ex))
        {
            throw new SagaConcurrencyException($"Saga '{instance.SagaName}' already exists for correlation '{instance.CorrelationId}'.");
        }
    }

    public async Task Update<TData>(SagaInstance<TData> instance, CancellationToken cancellationToken = default)
        where TData : class
    {
        ArgumentNullException.ThrowIfNull(instance);
        ArgumentException.ThrowIfNullOrWhiteSpace(instance.SagaName);
        ArgumentException.ThrowIfNullOrWhiteSpace(instance.CorrelationId);
        EnsureCanStore<TData>();

        var dataBytes = SerializeAndValidateSize(instance.Data);
        var nowUtc = _timeProvider.GetUtcNow().UtcDateTime;
        var idDoc = MongoDocumentMapper.BuildSagaId(instance.SagaName, instance.CorrelationId);
        var session = GetActiveSession();

        if (instance.ConcurrencyToken is not long expectedVersion)
        {
            if (instance.ConcurrencyToken is not null)
            {
                throw new ArgumentException("Invalid concurrency token type for MongoDB saga store.", nameof(instance));
            }

            await ThrowTenantMismatchOrConcurrencyAsync(idDoc, instance.TenantId, session, instance.SagaName, instance.CorrelationId, cancellationToken)
                .ConfigureAwait(false);
            return;
        }

        var nextVersion = expectedVersion + 1L;
        var filter = new BsonDocument
        {
            ["_id"] = idDoc,
            ["version"] = expectedVersion,
            ["tenantId"] = instance.TenantId is null ? BsonNull.Value : (BsonValue)instance.TenantId
        };

        var setDoc = new BsonDocument
        {
            ["state"] = instance.State,
            ["version"] = nextVersion,
            ["updatedAtUtc"] = new BsonDateTime(nowUtc),
            ["data"] = new BsonBinaryData(dataBytes, BsonBinarySubType.Binary)
        };

        BsonDocument updateDoc;
        if (instance.CompletedAtUtc is { } completedAt)
        {
            setDoc["completedAtUtc"] = new BsonDateTime(completedAt.UtcDateTime);
            updateDoc = new BsonDocument("$set", setDoc);
        }
        else
        {
            updateDoc = new BsonDocument
            {
                ["$set"] = setDoc,
                ["$unset"] = new BsonDocument("completedAtUtc", "")
            };
        }

        var res = session is not null
            ? await GetRawCollection().UpdateOneAsync(session, filter, updateDoc, cancellationToken: cancellationToken).ConfigureAwait(false)
            : await GetStandaloneCollection().UpdateOneAsync(filter, updateDoc, cancellationToken: cancellationToken).ConfigureAwait(false);

        if (res.MatchedCount == 1)
        {
            return;
        }

        await ThrowTenantMismatchOrConcurrencyAsync(idDoc, instance.TenantId, session, instance.SagaName, instance.CorrelationId, cancellationToken)
            .ConfigureAwait(false);
    }

    private async Task ThrowTenantMismatchOrConcurrencyAsync(
        BsonDocument idDoc,
        string? requestedTenantId,
        IClientSessionHandle? session,
        string sagaName,
        string correlationId,
        CancellationToken cancellationToken)
    {
        var idFilter = new BsonDocument("_id", idDoc);
        var projection = new BsonDocument { ["tenantId"] = 1 };

        var existing = session is not null
            ? await GetRawCollection().Find(session, idFilter).Project(projection).FirstOrDefaultAsync(cancellationToken).ConfigureAwait(false)
            : await GetStandaloneCollection().Find(idFilter).Project(projection).FirstOrDefaultAsync(cancellationToken).ConfigureAwait(false);

        if (existing is not null)
        {
            var storedTenant = MongoDocumentMapper.GetNullableString(existing, "tenantId");
            if (!string.Equals(storedTenant, requestedTenantId, StringComparison.Ordinal))
            {
                throw new MessageRejectedException("Saga update rejected due to tenant isolation mismatch.");
            }
        }

        throw new SagaConcurrencyException($"Optimistic concurrency conflict updating saga '{sagaName}' ({correlationId}).");
    }

    private static byte[] SerializeAndValidateSize<TData>(TData data)
    {
        var bytes = JsonSerializer.SerializeToUtf8Bytes(data, JsonOptions);
        if (bytes.Length > MongoValidation.MaxSagaDataBytes)
        {
            throw new SagaDataTooLargeException(
                $"Serialized saga state size ({bytes.Length} bytes) exceeds MongoDB limit ({MongoValidation.MaxSagaDataBytes} bytes).");
        }

        return bytes;
    }

    private void EnsureCanStore<TData>()
    {
        if (!CanStore(typeof(TData)))
        {
            throw new InvalidOperationException($"Saga type '{typeof(TData).Name}' is not registered with AddAsterMongoSagaStore.");
        }
    }

    private IClientSessionHandle? GetActiveSession()
        => _sessionAccessor.ActiveSession is { IsInTransaction: true } active ? active : null;

    private IMongoCollection<BsonDocument> GetRawCollection()
        => _client.GetDatabase(_messagingOptions.DatabaseName!).GetCollection<BsonDocument>(_collectionName);

    private IMongoCollection<BsonDocument> GetStandaloneCollection()
        => GetRawCollection()
            .WithReadConcern(ReadConcern.Majority)
            .WithWriteConcern(WriteConcern.WMajority)
            .WithReadPreference(ReadPreference.Primary);
}
