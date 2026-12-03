using MongoDB.Driver;

namespace Aster.Messaging.Persistence.MongoDb;

/// <summary>
/// Configuration options for MongoDB ASTER Messaging persistence (outbox, inbox, and saga collections).
/// </summary>
public sealed class AsterMongoMessagingOptions
{
    private string? _databaseName;
    private string _collectionPrefix = "aster_";
    private string? _defaultTransport;
    private TimeSpan? _publishedOutboxRetention;
    private TimeSpan? _processedInboxRetention;
    private TimeSpan? _completedSagaRetention;
    private TimeSpan _replayHorizon = TimeSpan.FromDays(3);

    /// <summary>
    /// Gets or sets the required MongoDB database name matching <c>^[A-Za-z0-9_-]{1,63}$</c>.
    /// </summary>
    /// <exception cref="ArgumentException">Thrown when the assigned value is <see langword="null"/>, whitespace, or does not match <c>^[A-Za-z0-9_-]{1,63}$</c>.</exception>
    public string? DatabaseName
    {
        get => _databaseName;
        set => _databaseName = MongoValidation.ValidateDatabaseName(value, nameof(value));
    }

    /// <summary>
    /// Gets or sets the prefix prepended to ASTER collection names matching <c>^[a-z0-9_]{1,32}$</c>. Defaults to <c>"aster_"</c>.
    /// </summary>
    public string CollectionPrefix
    {
        get => _collectionPrefix;
        set => _collectionPrefix = MongoValidation.ValidateCollectionPrefix(value, nameof(value));
    }

    /// <summary>
    /// Gets or sets the default target transport name used when <see cref="MongoOutboxPublishOptions.Transports"/> is empty.
    /// </summary>
    public string? DefaultTransport
    {
        get => _defaultTransport;
        set => _defaultTransport = MongoValidation.ValidateOptionalTransportName(value, nameof(value));
    }

    /// <summary>
    /// Gets or sets the optional TTL retention window for published outbox deliveries (at least 1 hour, or <see langword="null"/> to disable TTL deletion).
    /// </summary>
    public TimeSpan? PublishedOutboxRetention
    {
        get => _publishedOutboxRetention;
        set => _publishedOutboxRetention = MongoValidation.ValidateOptionalHourlyRetention(value, nameof(value));
    }

    /// <summary>
    /// Gets or sets the optional TTL retention window for processed inbox entries (at least 1 hour, or <see langword="null"/> to disable TTL deletion).
    /// </summary>
    public TimeSpan? ProcessedInboxRetention
    {
        get => _processedInboxRetention;
        set => _processedInboxRetention = MongoValidation.ValidateOptionalHourlyRetention(value, nameof(value));
    }

    /// <summary>
    /// Gets or sets the optional TTL retention window for completed sagas (or <see langword="null"/> to retain indefinitely).
    /// </summary>
    public TimeSpan? CompletedSagaRetention
    {
        get => _completedSagaRetention;
        set => _completedSagaRetention = MongoValidation.ValidateOptionalPositiveRetention(value, nameof(value));
    }

    /// <summary>
    /// Gets or sets the expected operational replay/requeue horizon used for retention diagnostics. Defaults to 3 days.
    /// </summary>
    public TimeSpan ReplayHorizon
    {
        get => _replayHorizon;
        set => _replayHorizon = MongoValidation.ValidateReplayHorizon(value, nameof(value));
    }

    /// <summary>
    /// Gets or sets a value indicating whether missing MongoDB indexes are created at startup.
    /// When <see langword="false"/>, missing indexes fail startup validation. Defaults to <see langword="true"/>.
    /// </summary>
    public bool CreateIndexes { get; set; } = true;
}

/// <summary>
/// Options controlling how a message is enqueued into the MongoDB transactional outbox.
/// </summary>
public sealed class MongoOutboxPublishOptions : MessageOptions
{
    private string? _sendTo;

    /// <summary>
    /// Gets the list of target transport names. When empty, <see cref="AsterMongoMessagingOptions.DefaultTransport"/> is used.
    /// </summary>
    public IList<string> Transports { get; } = new List<string>();

    /// <summary>
    /// Gets or sets an optional point-to-point destination endpoint name.
    /// </summary>
    public string? SendTo
    {
        get => _sendTo;
        set => _sendTo = MongoValidation.ValidateOptionalDestination(value, nameof(value));
    }

    /// <summary>
    /// Gets or sets an optional UTC eligibility timestamp before which the outbox dispatcher must not claim this message (at most 365 days in the future).
    /// </summary>
    public DateTimeOffset? NotBefore { get; set; }
}

/// <summary>
/// Enqueues outbox messages atomically inside an active MongoDB multi-document transaction session.
/// </summary>
public interface IMongoOutboxPublisher
{
    /// <summary>
    /// Inserts outbox delivery documents within the active transaction bound to <paramref name="session"/>.
    /// </summary>
    /// <typeparam name="TMessage">The message contract type decorated with <see cref="AsterMessageAttribute"/>.</typeparam>
    /// <param name="session">An active MongoDB client session currently inside a transaction on the registered <c>IMongoClient</c>.</param>
    /// <param name="message">The message instance to enqueue.</param>
    /// <param name="options">Optional delivery routing, scheduling, and metadata options.</param>
    /// <param name="cancellationToken">A token to observe while inserting outbox documents.</param>
    /// <returns>A task representing the asynchronous enqueue operation.</returns>
    Task EnqueueAsync<TMessage>(
        IClientSessionHandle session,
        TMessage message,
        MongoOutboxPublishOptions? options = null,
        CancellationToken cancellationToken = default)
        where TMessage : notnull;
}

/// <summary>
/// Capability interface for batch-enqueuing outbox messages atomically inside an active MongoDB multi-document
/// transaction session. Intra-batch delivery ordering is preserved only within a single outbox claim.
/// </summary>
public interface IMongoOutboxBatchPublisher
{
    /// <summary>
    /// Validates all <paramref name="messages"/> and inserts outbox delivery documents in a single
    /// ordered bulk write within the active transaction bound to <paramref name="session"/>.
    /// </summary>
    /// <typeparam name="TMessage">The message contract type decorated with <see cref="AsterMessageAttribute"/>.</typeparam>
    /// <param name="session">An active MongoDB client session currently inside a transaction on the registered <c>IMongoClient</c>.</param>
    /// <param name="messages">The messages to enqueue (1 to 1000, and total deliveries across target transports at most 5000).</param>
    /// <param name="options">Optional callback evaluated once per message in order to supply delivery routing, scheduling, and metadata options.</param>
    /// <param name="cancellationToken">A token to observe before and during batch validation and while inserting outbox documents.</param>
    /// <returns>A task representing the asynchronous batch enqueue operation.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="session"/>, <paramref name="messages"/>, or any element in <paramref name="messages"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="messages"/> count is 0 or greater than 1000, total target-transport deliveries exceed 5000, or <see cref="MongoOutboxPublishOptions.NotBefore"/> exceeds 365 days in the future.</exception>
    /// <exception cref="ArgumentException"><paramref name="session"/> belongs to a different <c>IMongoClient</c>, a target transport is unknown, <see cref="MongoOutboxPublishOptions.SendTo"/> is invalid, a duplicate <see cref="MessageOptions.MessageId"/> appears in the batch, or envelope validation fails.</exception>
    /// <exception cref="InvalidOperationException"><paramref name="session"/> is not currently inside a transaction, or no target transport is configured.</exception>
    Task EnqueueBatchAsync<TMessage>(
        IClientSessionHandle session,
        IReadOnlyList<TMessage> messages,
        Func<TMessage, MongoOutboxPublishOptions?>? options = null,
        CancellationToken cancellationToken = default)
        where TMessage : notnull;
}

/// <summary>
/// Exposes the active MongoDB transaction session opened by the transactional inbox middleware to scoped consumers and saga stores.
/// Accessing <see cref="Session"/> outside an active inbox-wrapped consumer scope throws <see cref="InvalidOperationException"/>.
/// </summary>
public interface IMongoConsumeSession
{
    /// <summary>
    /// Gets the active <see cref="IClientSessionHandle"/> for the current inbox transaction.
    /// </summary>
    IClientSessionHandle Session { get; }
}

/// <summary>
/// Configuration options for MongoDB transactional inbox consume middleware.
/// </summary>
public sealed class AsterMongoInboxOptions
{
    private InboxDuplicateCheck _duplicateCheck = InboxDuplicateCheck.InsertFirst;

    /// <summary>
    /// Gets the set of concrete consumer CLR types whose consumption executes inside the MongoDB inbox transaction.
    /// </summary>
    public ISet<Type> Consumers { get; } = new HashSet<Type>();

    /// <summary>
    /// Gets or sets the duplicate-detection mode for incoming messages. Defaults to <see cref="InboxDuplicateCheck.InsertFirst"/>.
    /// </summary>
    public InboxDuplicateCheck DuplicateCheck
    {
        get => _duplicateCheck;
        set => _duplicateCheck = Enum.IsDefined(value)
            ? value
            : throw new ArgumentOutOfRangeException(nameof(value), value, "Unsupported inbox duplicate check mode.");
    }
}

/// <summary>
/// Configuration options for the MongoDB saga store.
/// </summary>
public sealed class AsterMongoSagaStoreOptions
{
    /// <summary>
    /// Gets the set of saga CLR types managed by the MongoDB saga store.
    /// </summary>
    public ISet<Type> Sagas { get; } = new HashSet<Type>();
}
