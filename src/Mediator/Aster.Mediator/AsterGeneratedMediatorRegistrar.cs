using System.ComponentModel;

namespace Aster.Mediator;

/// <summary>
/// Receives compile-time handler registrations emitted by <c>Aster.Mediator.SourceGenerator</c>.
/// Intended for generated code only.
/// </summary>
[EditorBrowsable(EditorBrowsableState.Never)]
public sealed class AsterGeneratedMediatorRegistrar
{
    internal AsterGeneratedMediatorRegistrar()
    {
    }

    /// <summary>
    /// Registers a concrete request handler discovered at compile time.
    /// </summary>
    /// <typeparam name="TRequest">The request type.</typeparam>
    /// <typeparam name="TResponse">The response type.</typeparam>
    /// <typeparam name="THandler">The concrete request handler type.</typeparam>
    public void AddRequestHandler<TRequest, TResponse, THandler>()
        where TRequest : IRequest<TResponse>
        where THandler : class, IRequestHandler<TRequest, TResponse> =>
        throw new NotImplementedException("Planned: w1-mediator");

    /// <summary>
    /// Registers a concrete notification handler discovered at compile time.
    /// </summary>
    /// <typeparam name="TNotification">The notification type.</typeparam>
    /// <typeparam name="THandler">The concrete notification handler type.</typeparam>
    public void AddNotificationHandler<TNotification, THandler>()
        where TNotification : INotification
        where THandler : class, INotificationHandler<TNotification> =>
        throw new NotImplementedException("Planned: w1-mediator");
}
