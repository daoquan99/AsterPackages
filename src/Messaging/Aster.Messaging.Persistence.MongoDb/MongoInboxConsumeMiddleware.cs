using Microsoft.Extensions.Logging;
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
    private const int MaxCommitRetryAttempts = 3;

    private readonly IMongoClient _client;
    private readonly AsterMongoMessagingOptions _messagingOptions;
    private readonly AsterMongoInboxOptions _inboxOptions;
    private readonly MongoConsumeSessionAccessor _sessionAccessor;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<MongoInboxConsumeMiddleware> _logger;
    private readonly MongoTestHooks? _hooks;
    private readonly string _inboxCollectionName;

    public MongoInboxConsumeMiddleware(
        IMongoClient client,
        IOptions<AsterMongoMessagingOptions> messagingOptions,
        IOptions<AsterMongoInboxOptions> inboxOptions,
        MongoConsumeSessionAccessor sessionAccessor,
        TimeProvider timeProvider,
        ILogger<MongoInboxConsumeMiddleware> logger,
        MongoTestHooks? hooks = null)
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentNullException.ThrowIfNull(messagingOptions);
        ArgumentNullException.ThrowIfNull(inboxOptions);
        ArgumentNullException.ThrowIfNull(sessionAccessor);
        ArgumentNullException.ThrowIfNull(timeProvider);
        ArgumentNullException.ThrowIfNull(logger);

        _client = client;
        _messagingOptions = messagingOptions.Value;
        _inboxOptions = inboxOptions.Value;
        _sessionAccessor = sessionAccessor;
        _timeProvider = timeProvider;
        _logger = logger;
        _hooks = hooks;
        _inboxCollectionName = MongoCollectionNames.Inbox(_messagingOptions.CollectionPrefix);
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
        var messageId = context.ConsumeContext.Envelope.MessageId;
        var consumerName = context.ConsumerType.FullName ?? context.ConsumerType.Name;
        var inboxId = MongoDocumentMapper.BuildInboxId(messageId, consumerName);
        var db = _client.GetDatabase(_messagingOptions.DatabaseName!);
        var txCollection = db.GetCollection<BsonDocument>(_inboxCollectionName);

        if (_inboxOptions.DuplicateCheck == InboxDuplicateCheck.CheckFirst)
        {
            var checkCollection = txCollection
                .WithReadConcern(ReadConcern.Majority)
                .WithReadPreference(ReadPreference.Primary);

            var exists = await checkCollection
                .Find(new BsonDocument("_id", inboxId))
                .Project(new BsonDocument("_id", 1))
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
        session.StartTransaction(new TransactionOptions(
            readConcern: ReadConcern.Snapshot,
            writeConcern: WriteConcern.WMajority,
            readPreference: ReadPreference.Primary));

        _sessionAccessor.ActiveSession = session;
        try
        {
            var inboxDoc = new BsonDocument
            {
                ["_id"] = inboxId,
                ["messageId"] = messageId,
                ["consumer"] = consumerName,
                ["consumerShortName"] = context.ConsumerType.Name,
                ["transportName"] = context.TransportName,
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
                await TryAbortTransactionAsync(session).ConfigureAwait(false);
                MongoLog.InboxDuplicateSuppressed(_logger, consumerName);
                return;
            }

            await next().ConfigureAwait(false);

            if (_hooks?.BeforeCommit is { } beforeCommit)
            {
                await beforeCommit().ConfigureAwait(false);
            }

            await CommitWithUnknownResultRetryAsync(session).ConfigureAwait(false);
        }
        catch
        {
            await TryAbortTransactionAsync(session).ConfigureAwait(false);
            throw;
        }
        finally
        {
            _sessionAccessor.ActiveSession = null;
        }
    }

    private async Task CommitWithUnknownResultRetryAsync(IClientSessionHandle session)
    {
        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await session.CommitTransactionAsync(CancellationToken.None).ConfigureAwait(false);
                return;
            }
            catch (MongoException ex) when (ex.HasErrorLabel("UnknownTransactionCommitResult") && attempt < MaxCommitRetryAttempts)
            {
                MongoLog.InboxCommitRetry(_logger, attempt, MaxCommitRetryAttempts);
            }
        }
    }

    private static async Task TryAbortTransactionAsync(IClientSessionHandle session)
    {
        if (!session.IsInTransaction)
        {
            return;
        }

        try
        {
            await session.AbortTransactionAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (MongoException)
        {
            // Best-effort abort.
        }
    }
}
