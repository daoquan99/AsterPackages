using System.Data.Common;

namespace Aster.Messaging.Persistence.Dapper;

/// <summary>
/// Enqueues individual messages into the transactional outbox using an active ADO.NET transaction or ambient consume session.
/// Delivery guarantees remain at-least-once across broker publishes.
/// </summary>
/// <remarks>
/// Outbox writes participate atomically within the enclosing transaction via provider savepoints so a partial enqueue
/// failure does not leave orphaned <c>OutboxMessages</c> rows even if an exception is caught; callers should still roll back
/// their outer transaction on failure so application state stays aligned with messaging intent. Wrapped <see cref="DbConnection"/>
/// and <see cref="DbTransaction"/> instances (such as instrumentation or telemetry decorators) are supported.
/// </remarks>
public interface IDapperOutboxPublisher
{
    /// <summary>
    /// Enqueues <paramref name="message"/> into the outbox within the active <see cref="IDapperConsumeSession"/>.
    /// </summary>
    /// <typeparam name="TMessage">The message contract CLR type decorated with <see cref="AsterMessageAttribute"/>.</typeparam>
    /// <param name="message">The message payload to enqueue.</param>
    /// <returns>A task representing the asynchronous enqueue operation.</returns>
    Task EnqueueAsync<TMessage>(TMessage message)
        where TMessage : notnull;

    /// <summary>
    /// Enqueues <paramref name="message"/> into the outbox within the active <see cref="IDapperConsumeSession"/>.
    /// </summary>
    /// <typeparam name="TMessage">The message contract CLR type decorated with <see cref="AsterMessageAttribute"/>.</typeparam>
    /// <param name="message">The message payload to enqueue.</param>
    /// <param name="cancellationToken">A token to observe while enqueuing the message.</param>
    /// <returns>A task representing the asynchronous enqueue operation.</returns>
    Task EnqueueAsync<TMessage>(TMessage message, CancellationToken cancellationToken)
        where TMessage : notnull;

    /// <summary>
    /// Enqueues <paramref name="message"/> into the outbox within the active <see cref="IDapperConsumeSession"/>.
    /// </summary>
    /// <typeparam name="TMessage">The message contract CLR type decorated with <see cref="AsterMessageAttribute"/>.</typeparam>
    /// <param name="message">The message payload to enqueue.</param>
    /// <param name="options">Optional outbox routing, scheduling, and envelope metadata.</param>
    /// <param name="cancellationToken">A token to observe while enqueuing the message.</param>
    /// <returns>A task representing the asynchronous enqueue operation.</returns>
    Task EnqueueAsync<TMessage>(
        TMessage message,
        DapperOutboxPublishOptions? options,
        CancellationToken cancellationToken)
        where TMessage : notnull;

    /// <summary>
    /// Enqueues <paramref name="message"/> into the outbox within <paramref name="transaction"/>.
    /// </summary>
    /// <typeparam name="TMessage">The message contract CLR type decorated with <see cref="AsterMessageAttribute"/>.</typeparam>
    /// <param name="transaction">The active database transaction associated with an open <see cref="DbConnection"/>.</param>
    /// <param name="message">The message payload to enqueue.</param>
    /// <returns>A task representing the asynchronous enqueue operation.</returns>
    Task EnqueueAsync<TMessage>(DbTransaction transaction, TMessage message)
        where TMessage : notnull;

    /// <summary>
    /// Enqueues <paramref name="message"/> into the outbox within <paramref name="transaction"/>.
    /// </summary>
    /// <typeparam name="TMessage">The message contract CLR type decorated with <see cref="AsterMessageAttribute"/>.</typeparam>
    /// <param name="transaction">The active database transaction associated with an open <see cref="DbConnection"/>.</param>
    /// <param name="message">The message payload to enqueue.</param>
    /// <param name="cancellationToken">A token to observe while enqueuing the message.</param>
    /// <returns>A task representing the asynchronous enqueue operation.</returns>
    Task EnqueueAsync<TMessage>(DbTransaction transaction, TMessage message, CancellationToken cancellationToken)
        where TMessage : notnull;

    /// <summary>
    /// Enqueues <paramref name="message"/> into the outbox within <paramref name="transaction"/>.
    /// </summary>
    /// <typeparam name="TMessage">The message contract CLR type decorated with <see cref="AsterMessageAttribute"/>.</typeparam>
    /// <param name="transaction">The active database transaction associated with an open <see cref="DbConnection"/>.</param>
    /// <param name="message">The message payload to enqueue.</param>
    /// <param name="options">Optional outbox routing, scheduling, and envelope metadata.</param>
    /// <returns>A task representing the asynchronous enqueue operation.</returns>
    Task EnqueueAsync<TMessage>(
        DbTransaction transaction,
        TMessage message,
        DapperOutboxPublishOptions? options)
        where TMessage : notnull;

    /// <summary>
    /// Enqueues <paramref name="message"/> into the outbox within <paramref name="transaction"/>.
    /// </summary>
    /// <typeparam name="TMessage">The message contract CLR type decorated with <see cref="AsterMessageAttribute"/>.</typeparam>
    /// <param name="transaction">The active database transaction associated with an open <see cref="DbConnection"/>.</param>
    /// <param name="message">The message payload to enqueue.</param>
    /// <param name="options">Optional outbox routing, scheduling, and envelope metadata.</param>
    /// <param name="cancellationToken">A token to observe while enqueuing the message.</param>
    /// <returns>A task representing the asynchronous enqueue operation.</returns>
    Task EnqueueAsync<TMessage>(
        DbTransaction transaction,
        TMessage message,
        DapperOutboxPublishOptions? options,
        CancellationToken cancellationToken)
        where TMessage : notnull;

    /// <summary>
    /// Enqueues <paramref name="message"/> into the outbox using the caller-supplied open <paramref name="connection"/>
    /// and matching active <paramref name="transaction"/>.
    /// </summary>
    /// <typeparam name="TMessage">The message contract CLR type decorated with <see cref="AsterMessageAttribute"/>.</typeparam>
    /// <param name="connection">The open database connection owning <paramref name="transaction"/>.</param>
    /// <param name="transaction">The active database transaction associated with <paramref name="connection"/>.</param>
    /// <param name="message">The message payload to enqueue.</param>
    /// <param name="options">Optional outbox routing, scheduling, and envelope metadata.</param>
    /// <param name="cancellationToken">A token to observe while enqueuing the message.</param>
    /// <returns>A task representing the asynchronous enqueue operation.</returns>
    Task EnqueueAsync<TMessage>(
        DbConnection connection,
        DbTransaction transaction,
        TMessage message,
        DapperOutboxPublishOptions? options = null,
        CancellationToken cancellationToken = default)
        where TMessage : notnull;
}

/// <summary>
/// Enqueues batches of up to 1,000 messages atomically into the transactional outbox using multi-row parameterized
/// <c>INSERT</c> or provider bulk insert (<c>SqlBulkCopy</c> / binary <c>COPY</c>).
/// </summary>
/// <remarks>
/// Wrapped <see cref="DbConnection"/> and <see cref="DbTransaction"/> decorators are supported automatically: when a batch
/// reaches <see cref="AsterDapperMessagingOptions.BulkInsertThreshold"/> on a wrapped connection or transaction that cannot
/// supply provider-native bulk insert, the publisher logs a fallback warning and uses parameterized multi-row <c>INSERT</c>.
/// Writes are guarded with a transaction savepoint so partial failures do not leave orphaned <c>OutboxMessages</c>; callers
/// should still roll back the outer transaction on exception so business writes and outbox state remain consistent.
/// </remarks>
public interface IDapperOutboxBatchPublisher
{
    /// <summary>
    /// Validates all items and atomically enqueues <paramref name="messages"/> within the active
    /// <see cref="IDapperConsumeSession"/> started by the Dapper inbox consume middleware.
    /// </summary>
    /// <typeparam name="TMessage">The message contract CLR type decorated with <see cref="AsterMessageAttribute"/>.</typeparam>
    /// <param name="messages">The messages to enqueue (1 to 1,000).</param>
    /// <returns>A task representing the asynchronous batch enqueue operation.</returns>
    Task EnqueueBatchAsync<TMessage>(IReadOnlyList<TMessage> messages)
        where TMessage : notnull;

    /// <summary>
    /// Validates all items and atomically enqueues <paramref name="messages"/> within the active
    /// <see cref="IDapperConsumeSession"/>.
    /// </summary>
    /// <typeparam name="TMessage">The message contract CLR type decorated with <see cref="AsterMessageAttribute"/>.</typeparam>
    /// <param name="messages">The messages to enqueue (1 to 1,000).</param>
    /// <param name="cancellationToken">A token to observe while enqueuing the batch.</param>
    /// <returns>A task representing the asynchronous batch enqueue operation.</returns>
    Task EnqueueBatchAsync<TMessage>(IReadOnlyList<TMessage> messages, CancellationToken cancellationToken)
        where TMessage : notnull;

    /// <summary>
    /// Validates all items and atomically enqueues <paramref name="messages"/> within the active
    /// <see cref="IDapperConsumeSession"/>.
    /// </summary>
    /// <typeparam name="TMessage">The message contract CLR type decorated with <see cref="AsterMessageAttribute"/>.</typeparam>
    /// <param name="messages">The messages to enqueue (1 to 1,000).</param>
    /// <param name="options">Optional callback evaluated per message in order to supply routing, scheduling, and metadata.</param>
    /// <param name="cancellationToken">A token to observe while enqueuing the batch.</param>
    /// <returns>A task representing the asynchronous batch enqueue operation.</returns>
    Task EnqueueBatchAsync<TMessage>(
        IReadOnlyList<TMessage> messages,
        Func<TMessage, DapperOutboxPublishOptions?>? options,
        CancellationToken cancellationToken)
        where TMessage : notnull;

    /// <summary>
    /// Validates all items and atomically enqueues <paramref name="messages"/> into the outbox within <paramref name="transaction"/>.
    /// </summary>
    /// <typeparam name="TMessage">The message contract CLR type decorated with <see cref="AsterMessageAttribute"/>.</typeparam>
    /// <param name="transaction">The active database transaction associated with an open <see cref="DbConnection"/>.</param>
    /// <param name="messages">The messages to enqueue (1 to 1,000).</param>
    /// <returns>A task representing the asynchronous batch enqueue operation.</returns>
    Task EnqueueBatchAsync<TMessage>(DbTransaction transaction, IReadOnlyList<TMessage> messages)
        where TMessage : notnull;

    /// <summary>
    /// Validates all items and atomically enqueues <paramref name="messages"/> into the outbox within <paramref name="transaction"/>.
    /// </summary>
    /// <typeparam name="TMessage">The message contract CLR type decorated with <see cref="AsterMessageAttribute"/>.</typeparam>
    /// <param name="transaction">The active database transaction associated with an open <see cref="DbConnection"/>.</param>
    /// <param name="messages">The messages to enqueue (1 to 1,000).</param>
    /// <param name="cancellationToken">A token to observe while enqueuing the batch.</param>
    /// <returns>A task representing the asynchronous batch enqueue operation.</returns>
    Task EnqueueBatchAsync<TMessage>(
        DbTransaction transaction,
        IReadOnlyList<TMessage> messages,
        CancellationToken cancellationToken)
        where TMessage : notnull;

    /// <summary>
    /// Validates all items and atomically enqueues <paramref name="messages"/> into the outbox within <paramref name="transaction"/>.
    /// </summary>
    /// <typeparam name="TMessage">The message contract CLR type decorated with <see cref="AsterMessageAttribute"/>.</typeparam>
    /// <param name="transaction">The active database transaction associated with an open <see cref="DbConnection"/>.</param>
    /// <param name="messages">The messages to enqueue (1 to 1,000).</param>
    /// <param name="options">Optional callback evaluated per message in order to supply routing, scheduling, and metadata.</param>
    /// <returns>A task representing the asynchronous batch enqueue operation.</returns>
    Task EnqueueBatchAsync<TMessage>(
        DbTransaction transaction,
        IReadOnlyList<TMessage> messages,
        Func<TMessage, DapperOutboxPublishOptions?>? options)
        where TMessage : notnull;

    /// <summary>
    /// Validates all items and atomically enqueues <paramref name="messages"/> into the outbox within <paramref name="transaction"/>.
    /// </summary>
    /// <typeparam name="TMessage">The message contract CLR type decorated with <see cref="AsterMessageAttribute"/>.</typeparam>
    /// <param name="transaction">The active database transaction associated with an open <see cref="DbConnection"/>.</param>
    /// <param name="messages">The messages to enqueue (1 to 1,000).</param>
    /// <param name="options">Optional callback evaluated per message in order to supply routing, scheduling, and metadata.</param>
    /// <param name="cancellationToken">A token to observe while enqueuing the batch.</param>
    /// <returns>A task representing the asynchronous batch enqueue operation.</returns>
    Task EnqueueBatchAsync<TMessage>(
        DbTransaction transaction,
        IReadOnlyList<TMessage> messages,
        Func<TMessage, DapperOutboxPublishOptions?>? options,
        CancellationToken cancellationToken)
        where TMessage : notnull;

    /// <summary>
    /// Validates all items and atomically enqueues <paramref name="messages"/> into the outbox using the caller-supplied
    /// open <paramref name="connection"/> and matching <paramref name="transaction"/>.
    /// </summary>
    /// <typeparam name="TMessage">The message contract CLR type decorated with <see cref="AsterMessageAttribute"/>.</typeparam>
    /// <param name="connection">The open database connection owning <paramref name="transaction"/>.</param>
    /// <param name="transaction">The active database transaction associated with <paramref name="connection"/>.</param>
    /// <param name="messages">The messages to enqueue (1 to 1,000).</param>
    /// <param name="options">Optional callback evaluated per message in order to supply routing, scheduling, and metadata.</param>
    /// <param name="cancellationToken">A token to observe while enqueuing the batch.</param>
    /// <returns>A task representing the asynchronous batch enqueue operation.</returns>
    Task EnqueueBatchAsync<TMessage>(
        DbConnection connection,
        DbTransaction transaction,
        IReadOnlyList<TMessage> messages,
        Func<TMessage, DapperOutboxPublishOptions?>? options = null,
        CancellationToken cancellationToken = default)
        where TMessage : notnull;
}

/// <summary>
/// Exposes the scoped database connection and transaction opened by the Dapper inbox consume middleware
/// so application consumers, outbox writes, and saga updates commit atomically in the same unit of work.
/// </summary>
public interface IDapperConsumeSession
{
    /// <summary>
    /// Gets whether a transactional consume session is currently active in the current scope.
    /// </summary>
    bool IsActive { get; }

    /// <summary>
    /// Gets the active database connection for the current consume scope, or <see langword="null"/> when inactive.
    /// </summary>
    DbConnection? Connection { get; }

    /// <summary>
    /// Gets the active database transaction for the current consume scope, or <see langword="null"/> when inactive.
    /// </summary>
    DbTransaction? Transaction { get; }
}

/// <summary>
/// Opt-in initializer that idempotently creates the ASTER messaging tables and indexes using embedded provider SQL.
/// Not executed automatically at application startup.
/// </summary>
public interface IDapperMessagingSchemaInitializer
{
    /// <summary>
    /// Creates the configured schema, <c>OutboxMessages</c>, <c>OutboxDeliveries</c>, <c>InboxMessages</c>,
    /// and <c>SagaStates</c> tables and indexes if they do not already exist.
    /// </summary>
    /// <param name="cancellationToken">A token to observe while initializing the database schema.</param>
    /// <returns>A task representing the asynchronous schema initialization operation.</returns>
    Task EnsureSchemaAsync(CancellationToken cancellationToken = default);
}
