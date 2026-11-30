namespace Aster.Messaging.Sagas;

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
    public SagaEventConfigurator<TData, TMessage> Event<TMessage>(Func<TMessage, string> correlationId)
        where TMessage : notnull =>
        throw new NotImplementedException("Planned: w3-runtime-adv");
}

/// <summary>
/// Configures whether a saga event can start a new instance, which states allow it, and how unexpected deliveries are handled.
/// </summary>
/// <typeparam name="TData">The saga state payload type.</typeparam>
/// <typeparam name="TMessage">The handled message contract type.</typeparam>
public sealed class SagaEventConfigurator<TData, TMessage>
    where TData : class, new()
    where TMessage : notnull
{
    internal SagaEventConfigurator()
    {
    }

    /// <summary>
    /// Allows this event to start a new saga instance when no instance exists for the correlation identifier.
    /// </summary>
    /// <returns>This event configurator for chaining.</returns>
    public SagaEventConfigurator<TData, TMessage> StartsSaga() =>
        throw new NotImplementedException("Planned: w3-runtime-adv");

    /// <summary>
    /// Specifies the existing saga states in which this event is allowed.
    /// </summary>
    /// <param name="states">One or more allowed state names.</param>
    /// <returns>This event configurator for chaining.</returns>
    public SagaEventConfigurator<TData, TMessage> InStates(params string[] states) =>
        throw new NotImplementedException("Planned: w3-runtime-adv");

    /// <summary>
    /// Configures how the runtime handles this event when it arrives in a disallowed state.
    /// </summary>
    /// <param name="behavior">The unexpected event behavior.</param>
    /// <returns>This event configurator for chaining.</returns>
    public SagaEventConfigurator<TData, TMessage> OnUnexpected(SagaUnexpectedEventBehavior behavior) =>
        throw new NotImplementedException("Planned: w3-runtime-adv");
}
