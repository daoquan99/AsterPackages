using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using MongoDB.Bson;
using MongoDB.Driver;

namespace Aster.Messaging.Persistence.MongoDb;

internal sealed class MongoConsumeSessionAccessor : IMongoConsumeSession
{
    public IClientSessionHandle? ActiveSession { get; set; }

    public IClientSessionHandle Session =>
        ActiveSession ?? throw new InvalidOperationException(
            "IMongoConsumeSession.Session is only available inside an active MongoDB inbox transaction.");
}

internal sealed class MongoInboxConsumeMiddleware : IConsumeMiddleware
{
    private static readonly BsonDocument IdOnlyProjection = new("_id", 1);
    private static readonly TransactionOptions DefaultTransactionOptions = new(
        readConcern: ReadConcern.Snapshot,
        writeConcern: WriteConcern.WMajority,
        readPreference: ReadPreference.Primary);

    private readonly IMongoClient _client;
    private readonly AsterMongoMessagingOptions _messagingOptions;
    private readonly AsterMongoInboxOptions _inboxOptions;
    private readonly MongoConsumeSessionAccessor _sessionAccessor;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<MongoInboxConsumeMiddleware> _logger;
    private readonly MongoTestHooks? _hooks;
    private readonly IMongoCollection<BsonDocument>? _txCollection;
    private readonly IMongoCollection<BsonDocument>? _checkCollection;

    public MongoInboxConsumeMiddleware(
        IMongoClient client,
        IOptions<AsterMongoMessagingOptions> messagingOptions,
        IOptions<AsterMongoInboxOptions> inboxOptions,
        MongoConsumeSessionAccessor sessionAccessor,
        TimeProvider? timeProvider = null,
        ILogger<MongoInboxConsumeMiddleware>? logger = null,
        MongoTestHooks? hooks = null)
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentNullException.ThrowIfNull(messagingOptions);
        ArgumentNullException.ThrowIfNull(inboxOptions);
        ArgumentNullException.ThrowIfNull(sessionAccessor);

        _client = client;
        _messagingOptions = messagingOptions.Value;
        _inboxOptions = inboxOptions.Value;
        _sessionAccessor = sessionAccessor;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _logger = logger ?? NullLogger<MongoInboxConsumeMiddleware>.Instance;
        _hooks = hooks;

        if (!string.IsNullOrWhiteSpace(_messagingOptions.DatabaseName))
        {
            var inboxCollectionName = MongoCollectionNames.Inbox(_messagingOptions.CollectionPrefix);
            _txCollection = _client.GetDatabase(_messagingOptions.DatabaseName).GetCollection<BsonDocument>(inboxCollectionName);
            _checkCollection = _txCollection
                .WithReadConcern(ReadConcern.Majority)
                .WithReadPreference(ReadPreference.Primary);
        }
    }

    public async Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(next);

        if (!_inboxOptions.Consumers.Contains(context.ConsumerType))
        {
            await next().ConfigureAwait(false);
            return;
        }

        if (_sessionAccessor.ActiveSession is not null)
        {
            throw new InvalidOperationException("Nested MongoDB inbox transactions within the same scope are not supported.");
        }

        var ct = context.ConsumeContext.CancellationToken;
        var envelope = context.ConsumeContext.Envelope;
        var consumerName = context.EndpointName;
        var transportName = context.TransportName;
        var messageId = envelope.MessageId;
        var inboxId = MongoDocumentMapper.BuildInboxId(consumerName, transportName, messageId);
        var txCollection = _txCollection
            ?? _client.GetDatabase(_messagingOptions.DatabaseName!).GetCollection<BsonDocument>(MongoCollectionNames.Inbox(_messagingOptions.CollectionPrefix));

        if (_inboxOptions.DuplicateCheck == InboxDuplicateCheck.CheckFirst)
        {
            var checkCollection = _checkCollection ?? txCollection
                .WithReadConcern(ReadConcern.Majority)
                .WithReadPreference(ReadPreference.Primary);

            var exists = await checkCollection
                .Find(new BsonDocument("_id", inboxId))
                .Project(IdOnlyProjection)
                .Limit(1)
                .AnyAsync(ct)
                .ConfigureAwait(false);

            if (exists)
            {
                MongoLog.InboxDuplicateSuppressed(_logger, consumerName);
                return;
            }
        }

        using var session = await _client.StartSessionAsync(cancellationToken: ct).ConfigureAwait(false);
        session.StartTransaction(DefaultTransactionOptions);

        _sessionAccessor.ActiveSession = session;
        try
        {
            var inboxDoc = new BsonDocument
            {
                ["_id"] = inboxId,
                ["type"] = envelope.MessageType,
                ["processedAtUtc"] = new BsonDateTime(_timeProvider.GetUtcNow().UtcDateTime)
            };

            try
            {
                await txCollection.InsertOneAsync(
                    session,
                    inboxDoc,
                    cancellationToken: ct).ConfigureAwait(false);
            }
            catch (Exception ex) when (MongoValidation.IsDuplicateKeyException(ex))
            {
                await MongoTransactionHelper.TryAbortTransactionAsync(session).ConfigureAwait(false);
                MongoLog.InboxDuplicateSuppressed(_logger, consumerName);
                return;
            }

            await next().ConfigureAwait(false);

            if (_hooks?.BeforeCommit is { } beforeCommit)
            {
                await beforeCommit().ConfigureAwait(false);
            }

            await MongoTransactionHelper.CommitWithUnknownResultRetryAsync(
                session,
                _logger,
                static (l, attempt, max) => MongoLog.InboxCommitRetry(l, attempt, max)).ConfigureAwait(false);
        }
        catch
        {
            await MongoTransactionHelper.TryAbortTransactionAsync(session).ConfigureAwait(false);
            throw;
        }
        finally
        {
            _sessionAccessor.ActiveSession = null;
        }
    }
}
