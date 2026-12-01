using MongoDB.Driver;

namespace Aster.Messaging.Persistence.MongoDb;

/// <summary>
/// Configuration options for MongoDB ASTER Messaging persistence (outbox, inbox, and saga collections).
/// </summary>
public sealed class AsterMongoMessagingOptions
{
    /// <summary>
    /// Gets or sets the required MongoDB database name matching <c>^[A-Za-z0-9_-]{1,63}$</c>.
    /// </summary>
    public string? DatabaseName { get; set; }

    /// <summary>
    /// Gets or sets the prefix prepended to ASTER collection names matching <c>^[a-z0-9_]{1,32}$</c>. Defaults to <c>"aster_"</c>.
    /// </summary>
    public string CollectionPrefix { get; set; } = "aster_";

    /// <summary>
    /// Gets or sets the default target transport name used when <see cref="MongoOutboxPublishOptions.Transports"/> is empty.
    /// </summary>
    public string? DefaultTransport { get; set; }

    /// <summary>
    /// Gets or sets the optional TTL retention window for published outbox deliveries (at least 1 hour, or <see langword="null"/> to disable TTL deletion).
    /// </summary>
    public TimeSpan? PublishedOutboxRetention { get; set; }

    /// <summary>
    /// Gets or sets the optional TTL retention window for processed inbox entries (at least 1 hour, or <see langword="null"/> to disable TTL deletion).
    /// </summary>
    public TimeSpan? ProcessedInboxRetention { get; set; }

    /// <summary>
    /// Gets or sets the optional TTL retention window for completed sagas (or <see langword="null"/> to retain indefinitely).
    /// </summary>
    public TimeSpan? CompletedSagaRetention { get; set; }

    /// <summary>
    /// Gets or sets the expected operational replay/requeue horizon used for retention diagnostics. Defaults to 3 days.
    /// </summary>
    public TimeSpan ReplayHorizon { get; set; } = TimeSpan.FromDays(3);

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
    /// <summary>
    /// Gets the list of target transport names. When empty, <see cref="AsterMongoMessagingOptions.DefaultTransport"/> is used.
    /// </summary>
    public IList<string> Transports { get; } = new List<string>();

    /// <summary>
    /// Gets or sets an optional point-to-point destination endpoint name.
    /// </summary>
    public string? SendTo { get; set; }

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
    /// <summary>
    /// Gets the set of concrete consumer CLR types whose consumption executes inside the MongoDB inbox transaction.
    /// </summary>
    public ISet<Type> Consumers { get; } = new HashSet<Type>();

    /// <summary>
    /// Gets or sets the duplicate-detection mode for incoming messages. Defaults to <see cref="InboxDuplicateCheck.InsertFirst"/>.
    /// </summary>
    public InboxDuplicateCheck DuplicateCheck { get; set; } = InboxDuplicateCheck.InsertFirst;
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
