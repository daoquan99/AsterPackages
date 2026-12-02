using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Driver;

namespace Aster.Messaging.Persistence.MongoDb;

internal sealed class MongoOutboxPublisher : IMongoOutboxPublisher
{
    private readonly IMongoClient _client;
    private readonly AsterMongoMessagingOptions _options;
    private readonly IMessageEnvelopeFactory _envelopeFactory;
    private readonly TimeProvider _timeProvider;
    private readonly string _collectionName;

    public MongoOutboxPublisher(
        IMongoClient client,
        IOptions<AsterMongoMessagingOptions> options,
        IMessageEnvelopeFactory envelopeFactory,
        TimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(envelopeFactory);
        ArgumentNullException.ThrowIfNull(timeProvider);

        _client = client;
        _options = options.Value;
        _envelopeFactory = envelopeFactory;
        _timeProvider = timeProvider;
        _collectionName = MongoCollectionNames.OutboxDeliveries(_options.CollectionPrefix);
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

        if (!session.IsInTransaction)
        {
            throw new InvalidOperationException("IMongoOutboxPublisher.EnqueueAsync requires an active MongoDB transaction on the supplied IClientSessionHandle.");
        }

        if (!ReferenceEquals(session.Client, _client))
        {
            throw new InvalidOperationException("The supplied IClientSessionHandle does not belong to the registered IMongoClient instance.");
        }

        var nowUtc = _timeProvider.GetUtcNow();
        var notBeforeUtc = MongoValidation.ValidateNotBefore(options?.NotBefore, nowUtc);
        var sendTo = MongoValidation.ValidateOptionalDestination(options?.SendTo, nameof(options));
        var targets = MongoValidation.ResolveTargetTransports(options?.Transports, _options.DefaultTransport);

        var envelope = _envelopeFactory.Create(message, options);
        var destination = sendTo is not null
            ? OutboxDestinations.SendPrefix + sendTo
            : OutboxDestinations.PublishPrefix + envelope.MessageType;
        var isImmediate = notBeforeUtc is null || notBeforeUtc.Value <= nowUtc;

        var models = new List<WriteModel<BsonDocument>>(targets.Count);
        foreach (var target in targets)
        {
            var deliveryId = Guid.NewGuid();
            var idBson = MongoDocumentMapper.GuidToBson(deliveryId);
            var setDoc = MongoDocumentMapper.BuildOutboxUpsertSetDocument(
                deliveryId,
                target,
                destination,
                routingKey: null,
                envelope,
                notBeforeUtc,
                isImmediate);

            var pipeline = new EmptyPipelineDefinition<BsonDocument>()
                .AppendStage<BsonDocument, BsonDocument, BsonDocument>(new BsonDocument("$set", setDoc));

            models.Add(new UpdateOneModel<BsonDocument>(
                Builders<BsonDocument>.Filter.Eq("_id", idBson),
                pipeline)
            {
                IsUpsert = true
            });
        }

        // Inside a user transaction, do not override collection-level readConcern/writeConcern (server uses transaction's concerns).
        var collection = _client.GetDatabase(_options.DatabaseName!).GetCollection<BsonDocument>(_collectionName);
        await collection.BulkWriteAsync(session, models, cancellationToken: cancellationToken).ConfigureAwait(false);
    }
}
