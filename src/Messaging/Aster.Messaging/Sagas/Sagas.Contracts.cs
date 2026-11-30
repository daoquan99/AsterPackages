namespace Aster.Messaging.Sagas;

/// <summary>
/// Built-in saga lifecycle state names.
/// </summary>
public static class SagaStates
{
    /// <summary>
    /// Initial state assigned to a newly started saga instance before any transition.
    /// </summary>
    public const string Initial = "initial";

    /// <summary>
    /// Terminal state assigned when <see cref="SagaContext{TData, TMessage}.Complete"/> is called.
    /// </summary>
    public const string Completed = "completed";
}

/// <summary>
/// Specifies how a saga handles a message arriving in a state where the event is not allowed.
/// </summary>
public enum SagaUnexpectedEventBehavior
{
    /// <summary>
    /// Fault the message with <see cref="SagaEventNotAllowedException"/> so it is dead-lettered as a permanent failure.
    /// </summary>
    Fault = 0,

    /// <summary>
    /// Ignore the unexpected event and acknowledge the message without modifying saga state.
    /// </summary>
    Ignore = 1,
}

/// <summary>
/// Handles a specific message type within a stateful saga.
/// </summary>
/// <typeparam name="TData">The saga state payload type.</typeparam>
/// <typeparam name="TMessage">The handled message contract type.</typeparam>
public interface ISagaHandler<TData, TMessage>
    where TData : class
    where TMessage : notnull
{
    /// <summary>
    /// Processes the incoming message against the loaded or newly created saga instance.
    /// </summary>
    /// <param name="context">The saga execution context providing state, data, and transition operations.</param>
    /// <returns>A task representing the asynchronous handling operation.</returns>
    Task Handle(SagaContext<TData, TMessage> context);
}

/// <summary>
/// Execution context passed to <see cref="ISagaHandler{TData, TMessage}"/> during saga message processing.
/// </summary>
/// <typeparam name="TData">The saga state payload type.</typeparam>
/// <typeparam name="TMessage">The handled message contract type.</typeparam>
public abstract class SagaContext<TData, TMessage>
    where TData : class
    where TMessage : notnull
{
    /// <summary>
    /// Initializes a new instance of the <see cref="SagaContext{TData, TMessage}"/> class.
    /// </summary>
    protected SagaContext()
    {
    }

    /// <summary>
    /// Gets the underlying typed <see cref="Aster.Messaging.ConsumeContext{TMessage}"/>.
    /// </summary>
    public abstract ConsumeContext<TMessage> ConsumeContext { get; }

    /// <summary>
    /// Gets the logical name of the saga.
    /// </summary>
    public abstract string SagaName { get; }

    /// <summary>
    /// Gets the correlation identifier of the saga instance.
    /// </summary>
    public abstract string CorrelationId { get; }

    /// <summary>
    /// Gets the informational tenant metadata associated with the saga instance, or <see langword="null"/>.
    /// This value is checked for metadata consistency and is NOT an authorization boundary.
    /// </summary>
    public abstract string? TenantId { get; }

    /// <summary>
    /// Gets the current state name of the saga instance.
    /// </summary>
    public abstract string CurrentState { get; }

    /// <summary>
    /// Gets a value indicating whether this saga instance was newly created for the current message.
    /// </summary>
    public abstract bool IsNew { get; }

    /// <summary>
    /// Gets the mutable saga state payload.
    /// </summary>
    public abstract TData Data { get; }

    /// <summary>
    /// Transitions the saga instance to the specified non-reserved state name.
    /// </summary>
    /// <param name="state">The target state name matching <c>^[a-z0-9]+([.-][a-z0-9]+)*$</c> (up to 128 characters).</param>
    /// <exception cref="InvalidOperationException"><paramref name="state"/> is invalid or equals <see cref="SagaStates.Initial"/> or <see cref="SagaStates.Completed"/>.</exception>
    public abstract void TransitionTo(string state);

    /// <summary>
    /// Marks the saga instance as completed (<see cref="SagaStates.Completed"/>).
    /// </summary>
    public abstract void Complete();
}

/// <summary>
/// Persistence representation of a single saga instance.
/// </summary>
/// <typeparam name="TData">The saga state payload type.</typeparam>
public sealed class SagaInstance<TData>
    where TData : class
{
    /// <summary>
    /// Initializes a new instance of the <see cref="SagaInstance{TData}"/> class.
    /// </summary>
    /// <param name="sagaName">The logical saga name.</param>
    /// <param name="correlationId">The unique correlation identifier within the saga.</param>
    /// <param name="state">The current saga state name.</param>
    /// <param name="data">The saga state payload.</param>
    /// <param name="completedAtUtc">The UTC completion timestamp, or <see langword="null"/> if not completed.</param>
    /// <param name="concurrencyToken">Optional store-specific optimistic concurrency token.</param>
    /// <param name="tenantId">Optional informational tenant metadata associated with the saga instance (not an authorization boundary).</param>
    public SagaInstance(
        string sagaName,
        string correlationId,
        string state,
        TData data,
        DateTimeOffset? completedAtUtc,
        object? concurrencyToken,
        string? tenantId = null)
    {
        ArgumentException.ThrowIfNullOrEmpty(sagaName);
        ArgumentException.ThrowIfNullOrEmpty(correlationId);
        ArgumentException.ThrowIfNullOrEmpty(state);
        ArgumentNullException.ThrowIfNull(data);

        SagaName = sagaName;
        CorrelationId = correlationId;
        State = state;
        Data = data;
        CompletedAtUtc = completedAtUtc;
        ConcurrencyToken = concurrencyToken;
        TenantId = tenantId;
    }

    /// <summary>
    /// Gets the logical saga name.
    /// </summary>
    public string SagaName { get; }

    /// <summary>
    /// Gets the correlation identifier of this saga instance.
    /// </summary>
    public string CorrelationId { get; }

    /// <summary>
    /// Gets or sets the current state name of this saga instance.
    /// </summary>
    public string State { get; set; }

    /// <summary>
    /// Gets the saga state payload.
    /// </summary>
    public TData Data { get; }

    /// <summary>
    /// Gets or sets the UTC timestamp when this saga instance completed, or <see langword="null"/> if active.
    /// </summary>
    public DateTimeOffset? CompletedAtUtc { get; set; }

    /// <summary>
    /// Gets the store-specific optimistic concurrency token loaded with this instance.
    /// </summary>
    public object? ConcurrencyToken { get; }

    /// <summary>
    /// Gets the informational tenant metadata captured when the saga instance was started, or <see langword="null"/>.
    /// </summary>
    public string? TenantId { get; }
}

/// <summary>
/// Persists and loads saga instances with optimistic concurrency protection.
/// </summary>
public interface ISagaStore
{
    /// <summary>
    /// Returns a value indicating whether this store manages persistence for the specified saga CLR type.
    /// </summary>
    /// <param name="sagaType">The concrete saga handler CLR type.</param>
    /// <returns><see langword="true"/> if this store handles <paramref name="sagaType"/>; otherwise <see langword="false"/>.</returns>
    bool CanStore(Type sagaType);

    /// <summary>
    /// Loads an existing saga instance by name and correlation identifier, or returns <see langword="null"/> if none exists.
    /// </summary>
    /// <typeparam name="TData">The saga state payload type.</typeparam>
    /// <param name="sagaName">The logical saga name.</param>
    /// <param name="correlationId">The correlation identifier.</param>
    /// <param name="cancellationToken">A token to observe while loading.</param>
    /// <returns>The loaded saga instance, or <see langword="null"/> if not found.</returns>
    Task<SagaInstance<TData>?> Load<TData>(string sagaName, string correlationId, CancellationToken cancellationToken)
        where TData : class;

    /// <summary>
    /// Persists a newly created saga instance. Throws <see cref="SagaConcurrencyException"/> on duplicate primary key.
    /// </summary>
    /// <typeparam name="TData">The saga state payload type.</typeparam>
    /// <param name="instance">The new saga instance to insert.</param>
    /// <param name="cancellationToken">A token to observe while inserting.</param>
    /// <returns>A task representing the asynchronous insert operation.</returns>
    Task Insert<TData>(SagaInstance<TData> instance, CancellationToken cancellationToken)
        where TData : class;

    /// <summary>
    /// Updates an existing saga instance. Throws <see cref="SagaConcurrencyException"/> when the concurrency token no longer matches.
    /// </summary>
    /// <typeparam name="TData">The saga state payload type.</typeparam>
    /// <param name="instance">The modified saga instance to persist.</param>
    /// <param name="cancellationToken">A token to observe while updating.</param>
    /// <returns>A task representing the asynchronous update operation.</returns>
    Task Update<TData>(SagaInstance<TData> instance, CancellationToken cancellationToken)
        where TData : class;
}

/// <summary>
/// Transient exception thrown when concurrent saga operations conflict on optimistic concurrency or initial insert.
/// </summary>
public sealed class SagaConcurrencyException : MessagingException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="SagaConcurrencyException"/> class.
    /// </summary>
    public SagaConcurrencyException()
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="SagaConcurrencyException"/> class with a specified error message.
    /// </summary>
    /// <param name="message">The non-sensitive message that describes the conflict.</param>
    public SagaConcurrencyException(string? message)
        : base(message)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="SagaConcurrencyException"/> class with a specified error message and inner exception.
    /// </summary>
    /// <param name="message">The non-sensitive message that describes the conflict.</param>
    /// <param name="innerException">The exception that caused this conflict.</param>
    public SagaConcurrencyException(string? message, Exception? innerException)
        : base(message, innerException)
    {
    }
}

/// <summary>
/// Permanent exception thrown when a saga receives an event that is not allowed in the current state and unexpected behavior is <see cref="SagaUnexpectedEventBehavior.Fault"/>.
/// </summary>
public sealed class SagaEventNotAllowedException : MessagingException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="SagaEventNotAllowedException"/> class.
    /// </summary>
    public SagaEventNotAllowedException()
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="SagaEventNotAllowedException"/> class with a specified error message.
    /// </summary>
    /// <param name="message">The non-sensitive message describing the disallowed transition.</param>
    public SagaEventNotAllowedException(string? message)
        : base(message)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="SagaEventNotAllowedException"/> class with a specified error message and inner exception.
    /// </summary>
    /// <param name="message">The non-sensitive message describing the disallowed transition.</param>
    /// <param name="innerException">The inner exception, if any.</param>
    public SagaEventNotAllowedException(string? message, Exception? innerException)
        : base(message, innerException)
    {
    }
}

/// <summary>
/// Permanent exception thrown when serialized saga state exceeds the maximum permitted UTF-8 size (1 MiB).
/// </summary>
public sealed class SagaDataTooLargeException : MessagingException
{
    /// <summary>
    /// Initializes a new instance of the <see cref="SagaDataTooLargeException"/> class.
    /// </summary>
    public SagaDataTooLargeException()
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="SagaDataTooLargeException"/> class with a specified error message.
    /// </summary>
    /// <param name="message">The non-sensitive message describing the size limit violation.</param>
    public SagaDataTooLargeException(string? message)
        : base(message)
    {
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="SagaDataTooLargeException"/> class with a specified error message and inner exception.
    /// </summary>
    /// <param name="message">The non-sensitive message describing the size limit violation.</param>
    /// <param name="innerException">The inner exception, if any.</param>
    public SagaDataTooLargeException(string? message, Exception? innerException)
        : base(message, innerException)
    {
    }
}

/// <summary>
/// Configuration options for the process-local in-memory <see cref="ISagaStore"/>.
/// </summary>
public sealed class InMemorySagaStoreOptions
{
    /// <summary>
    /// Gets the set of saga CLR types managed by the in-memory store. An empty set matches all registered sagas.
    /// </summary>
    public ISet<Type> Sagas { get; } = new HashSet<Type>();
}
