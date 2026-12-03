using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Driver;

namespace Aster.Messaging.Persistence.MongoDb;

internal sealed class MongoOutboxPublisher : IMongoOutboxPublisher, IMongoOutboxBatchPublisher
{
    private readonly IMongoClient _client;
    private readonly AsterMongoMessagingOptions _options;
    private readonly IMessageEnvelopeFactory _envelopeFactory;
    private readonly TimeProvider _timeProvider;
    private readonly Dictionary<string, string>? _canonicalTransports;
    private readonly string _collectionName;

    public MongoOutboxPublisher(
        IMongoClient client,
        IOptions<AsterMongoMessagingOptions> options,
        IMessageEnvelopeFactory envelopeFactory,
        TimeProvider? timeProvider = null,
        IMessagingTopology? topology = null)
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(envelopeFactory);

        _client = client;
        _options = options.Value;
        _envelopeFactory = envelopeFactory;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _collectionName = MongoCollectionNames.Outbox(_options.CollectionPrefix);

        if (topology is not null)
        {
            _canonicalTransports = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            foreach (var transport in topology.Transports)
            {
                _canonicalTransports[transport] = transport;
            }
        }
    }

    public async Task EnqueueAsync<TMessage>(
        IClientSessionHandle session,
        TMessage message,
        MongoOutboxPublishOptions? options = null,
        CancellationToken cancellationToken = default)
        where TMessage : notnull
    {
        ArgumentNullException.ThrowIfNull(session);
        ArgumentNullException.ThrowIfNull(message);
        cancellationToken.ThrowIfCancellationRequested();

        ValidateSession(session);

        var nowUtc = _timeProvider.GetUtcNow();
        var models = new List<WriteModel<BsonDocument>>(Math.Max(1, options?.Transports.Count ?? 1));
        var ordinal = 0;
        AppendDeliveryModels(message, options, nowUtc, batchTimestampMs: null, ref ordinal, models);

        // Inside a user transaction, do not override collection-level readConcern/writeConcern (server uses transaction's concerns).
        var collection = _client.GetDatabase(_options.DatabaseName!).GetCollection<BsonDocument>(_collectionName);
        await collection.BulkWriteAsync(session, models, cancellationToken: cancellationToken).ConfigureAwait(false);
    }

    public async Task EnqueueBatchAsync<TMessage>(
        IClientSessionHandle session,
        IReadOnlyList<TMessage> messages,
        Func<TMessage, MongoOutboxPublishOptions?>? options = null,
        CancellationToken cancellationToken = default)
        where TMessage : notnull
    {
        ArgumentNullException.ThrowIfNull(session);
        ArgumentNullException.ThrowIfNull(messages);
        if (messages.Count is 0 or > MongoValidation.MaxBatchPublishMessages)
        {
            throw new ArgumentOutOfRangeException(
                nameof(messages),
                messages.Count,
                $"EnqueueBatchAsync accepts between 1 and {MongoValidation.MaxBatchPublishMessages} messages.");
        }

        cancellationToken.ThrowIfCancellationRequested();
        ValidateSession(session);

        var count = messages.Count;
        var nowUtc = _timeProvider.GetUtcNow();
        var batchTimestampMs = nowUtc.ToUnixTimeMilliseconds();
        var deliveryOrdinal = 0;
        var models = new List<WriteModel<BsonDocument>>(count);
        List<string>? messageIds = null;
        HashSet<string>? seenMessageIds = null;

        for (var i = 0; i < count; i++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var message = messages[i];
            if (message is null)
            {
                throw new ArgumentNullException(nameof(messages), $"Message at index {i} is null.");
            }

            var itemOptions = options?.Invoke(message);
            var envelopeMessageId = AppendDeliveryModels(message, itemOptions, nowUtc, batchTimestampMs, ref deliveryOrdinal, models);
            if (models.Count > MongoValidation.MaxBatchDeliveries)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(messages),
                    models.Count,
                    $"EnqueueBatchAsync produces at most {MongoValidation.MaxBatchDeliveries} delivery records per call.");
            }

            if (seenMessageIds is null)
            {
                if (itemOptions?.MessageId is not null)
                {
                    seenMessageIds = new HashSet<string>(count, StringComparer.Ordinal);
                    if (messageIds is not null)
                    {
                        foreach (var priorId in messageIds)
                        {
                            seenMessageIds.Add(priorId);
                        }
                    }

                    seenMessageIds.Add(envelopeMessageId);
                }
                else if (options is not null)
                {
                    messageIds ??= new List<string>(count);
                    messageIds.Add(envelopeMessageId);
                }
            }
            else if (!seenMessageIds.Add(envelopeMessageId))
            {
                throw new ArgumentException($"Duplicate MessageId '{envelopeMessageId}' in batch.", nameof(messages));
            }
        }

        // Inside a user transaction, do not override collection-level readConcern/writeConcern (server uses transaction's concerns).
        var collection = _client.GetDatabase(_options.DatabaseName!).GetCollection<BsonDocument>(_collectionName);
        await collection.BulkWriteAsync(session, models, cancellationToken: cancellationToken).ConfigureAwait(false);
    }

    private void ValidateSession(IClientSessionHandle session)
    {
        if (!session.IsInTransaction)
        {
            throw new InvalidOperationException("IMongoOutboxPublisher requires an active MongoDB transaction on the supplied IClientSessionHandle.");
        }

        if (!ReferenceEquals(session.Client, _client))
        {
            throw new ArgumentException("The supplied IClientSessionHandle does not belong to the registered IMongoClient instance.", nameof(session));
        }
    }

    private string AppendDeliveryModels<TMessage>(
        TMessage message,
        MongoOutboxPublishOptions? options,
        DateTimeOffset nowUtc,
        long? batchTimestampMs,
        ref int deliveryOrdinal,
        List<WriteModel<BsonDocument>> models)
        where TMessage : notnull
    {
        var notBeforeUtc = MongoValidation.ValidateNotBefore(options?.NotBefore, nowUtc);
        var sendTo = MongoValidation.ValidateOptionalDestination(options?.SendTo, nameof(options));
        var targets = MongoValidation.ResolveTargetTransports(options?.Transports, _options.DefaultTransport, _canonicalTransports);

        var envelope = _envelopeFactory.Create(message, options);
        var destination = sendTo is not null
            ? OutboxDestinations.SendPrefix + sendTo
            : $"{OutboxDestinations.PublishPrefix}{envelope.MessageType}/v{envelope.SchemaVersion}";

        var outboxMessageId = MongoValidation.NewSequentialGuid();
        foreach (var target in targets)
        {
            var deliveryId = batchTimestampMs.HasValue
                ? MongoValidation.NewBatchSequentialGuid(batchTimestampMs.Value, deliveryOrdinal++)
                : MongoValidation.NewSequentialGuid();
            var idBson = MongoDocumentMapper.GuidToBson(deliveryId);
            var setDoc = MongoDocumentMapper.BuildOutboxUpsertSetDocument(
                deliveryId,
                outboxMessageId,
                target,
                destination,
                routingKey: null,
                envelope,
                notBeforeUtc);

            var pipeline = new EmptyPipelineDefinition<BsonDocument>()
                .AppendStage<BsonDocument, BsonDocument, BsonDocument>(new BsonDocument("$set", setDoc));

            models.Add(new UpdateOneModel<BsonDocument>(
                Builders<BsonDocument>.Filter.Eq("_id", idBson),
                pipeline)
            {
                IsUpsert = true
            });
        }

        return envelope.MessageId;
    }
}
