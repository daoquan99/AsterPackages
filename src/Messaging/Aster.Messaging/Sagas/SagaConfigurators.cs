namespace Aster.Messaging.Sagas;

internal interface ISagaEventConfiguratorInternal
{
    Type MessageType { get; }

    bool CanStart { get; }

    IReadOnlyList<string?> RawAllowedStates { get; }

    SagaUnexpectedEventBehavior UnexpectedBehavior { get; }

    SagaEventDefinition BuildDefinition(Type sagaType, Type dataType, string sagaName);
}

/// <summary>
/// Configures the name and message event rules of a stateful saga.
/// </summary>
/// <typeparam name="TData">The saga state payload type.</typeparam>
public sealed class SagaConfigurator<TData>
    where TData : class, new()
{
    internal SagaConfigurator()
    {
    }

    internal List<ISagaEventConfiguratorInternal> Events { get; } = [];

    /// <summary>
    /// Gets or sets the optional explicit saga name. When <see langword="null"/>, a kebab-case name derived from the saga type is used.
    /// </summary>
    public string? Name { get; set; }

    /// <summary>
    /// Declares a message contract handled by the saga and the function that extracts its correlation identifier.
    /// </summary>
    /// <typeparam name="TMessage">The handled message contract type.</typeparam>
    /// <param name="correlationId">Extracts the non-empty correlation identifier from an incoming message.</param>
    /// <returns>An event configurator for specifying start and state transition eligibility.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="correlationId"/> is <see langword="null"/>.</exception>
    public SagaEventConfigurator<TData, TMessage> Event<TMessage>(Func<TMessage, string> correlationId)
        where TMessage : notnull
    {
        ArgumentNullException.ThrowIfNull(correlationId);
        var configurator = new SagaEventConfigurator<TData, TMessage>(correlationId);
        Events.Add(configurator);
        return configurator;
    }
}

/// <summary>
/// Configures whether a saga event can start a new instance, which states allow it, and how unexpected deliveries are handled.
/// </summary>
/// <typeparam name="TData">The saga state payload type.</typeparam>
/// <typeparam name="TMessage">The handled message contract type.</typeparam>
public sealed class SagaEventConfigurator<TData, TMessage> : ISagaEventConfiguratorInternal
    where TData : class, new()
    where TMessage : notnull
{
    private readonly Func<TMessage, string> _correlationId;
    private readonly List<string?> _allowedStates = [];
    private bool _canStart;
    private SagaUnexpectedEventBehavior _unexpectedBehavior = SagaUnexpectedEventBehavior.Fault;

    internal SagaEventConfigurator(Func<TMessage, string> correlationId)
    {
        _correlationId = correlationId;
    }

    Type ISagaEventConfiguratorInternal.MessageType => typeof(TMessage);

    bool ISagaEventConfiguratorInternal.CanStart => _canStart;

    IReadOnlyList<string?> ISagaEventConfiguratorInternal.RawAllowedStates => _allowedStates;

    SagaUnexpectedEventBehavior ISagaEventConfiguratorInternal.UnexpectedBehavior => _unexpectedBehavior;

    /// <summary>
    /// Allows this event to start a new saga instance when no instance exists for the correlation identifier.
    /// </summary>
    /// <returns>This event configurator for chaining.</returns>
    public SagaEventConfigurator<TData, TMessage> StartsSaga()
    {
        _canStart = true;
        return this;
    }

    /// <summary>
    /// Specifies the existing saga states in which this event is allowed.
    /// </summary>
    /// <param name="states">One or more allowed state names.</param>
    /// <returns>This event configurator for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="states"/> is <see langword="null"/>.</exception>
    public SagaEventConfigurator<TData, TMessage> InStates(params string[] states)
    {
        ArgumentNullException.ThrowIfNull(states);
        _allowedStates.AddRange(states);
        return this;
    }

    /// <summary>
    /// Configures how the runtime handles this event when it arrives in a disallowed state.
    /// </summary>
    /// <param name="behavior">The unexpected event behavior.</param>
    /// <returns>This event configurator for chaining.</returns>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="behavior"/> is not a defined <see cref="SagaUnexpectedEventBehavior"/> value.</exception>
    public SagaEventConfigurator<TData, TMessage> OnUnexpected(SagaUnexpectedEventBehavior behavior)
    {
        if (!Enum.IsDefined(behavior))
        {
            throw new ArgumentOutOfRangeException(nameof(behavior), behavior, "Invalid SagaUnexpectedEventBehavior value.");
        }

        _unexpectedBehavior = behavior;
        return this;
    }

    SagaEventDefinition ISagaEventConfiguratorInternal.BuildDefinition(Type sagaType, Type dataType, string sagaName)
    {
        var self = (ISagaEventConfiguratorInternal)this;
        var invokerType = typeof(SagaConsumerInvoker<,,>).MakeGenericType(sagaType, typeof(TData), typeof(TMessage));
        var allowedSet = _allowedStates
            .Where(static s => !string.IsNullOrEmpty(s))
            .Select(static s => s!)
            .ToHashSet(StringComparer.Ordinal);

        var eventDef = new SagaEventDefinition(
            typeof(TMessage),
            self.CanStart,
            allowedSet,
            self.UnexpectedBehavior);

        var invoker = (IConsumerInvoker)Activator.CreateInstance(invokerType, sagaName, eventDef, _correlationId)!;
        return eventDef with { Invoker = invoker };
    }
}
