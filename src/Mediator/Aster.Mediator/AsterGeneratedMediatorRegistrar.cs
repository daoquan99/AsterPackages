using System.ComponentModel;
using Aster.Mediator.Internal;

namespace Aster.Mediator;

/// <summary>
/// Receives compile-time handler registrations emitted by <c>Aster.Mediator.SourceGenerator</c>.
/// Intended for generated code only.
/// </summary>
/// <remarks>
/// Registrations are buffered and applied after the module's <c>Register</c> call returns. The runtime orders the
/// handlers of one assembly by their real <see cref="Type.FullName"/> (ordinal), exactly like reflection scanning, so the
/// order in which generated code calls these methods does not affect dispatch order.
/// </remarks>
[EditorBrowsable(EditorBrowsableState.Never)]
public sealed class AsterGeneratedMediatorRegistrar
{
    private readonly List<RequestEntry> _requests = [];
    private readonly List<NotificationEntry> _notifications = [];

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
        _requests.Add(new RequestEntry(
            typeof(TRequest),
            typeof(TResponse),
            typeof(THandler),
            static behaviorTypes => new RequestDispatcher<TRequest, TResponse>(typeof(THandler), behaviorTypes)));

    /// <summary>
    /// Registers a concrete notification handler discovered at compile time.
    /// </summary>
    /// <typeparam name="TNotification">The notification type.</typeparam>
    /// <typeparam name="THandler">The concrete notification handler type.</typeparam>
    public void AddNotificationHandler<TNotification, THandler>()
        where TNotification : INotification
        where THandler : class, INotificationHandler<TNotification> =>
        _notifications.Add(new NotificationEntry(
            typeof(TNotification),
            typeof(THandler),
            static () => new NotificationInvoker<TNotification>(typeof(THandler))));

    /// <summary>
    /// Writes the buffered registrations into the same structures the reflection scan fills, in the same order.
    /// </summary>
    internal void Apply(
        Dictionary<(Type RequestType, Type ResponseType), Type> requestHandlers,
        Dictionary<(Type RequestType, Type ResponseType), Func<Type[], RequestDispatcherBase>> requestDispatcherFactories,
        List<NotificationHandlerRegistration> notificationHandlers,
        HashSet<Type> handlerConcreteTypes)
    {
        if (_requests.Count == 0 && _notifications.Count == 0)
        {
            return;
        }

        if (_requests.Count == 1 && _notifications.Count == 0)
        {
            RegisterRequestEntry(_requests[0], requestHandlers, requestDispatcherFactories, handlerConcreteTypes);
            return;
        }

        if (_requests.Count == 0 && _notifications.Count == 1)
        {
            var entry = _notifications[0];
            handlerConcreteTypes.Add(entry.HandlerType);
            notificationHandlers.Add(new NotificationHandlerRegistration(
                entry.HandlerType,
                [entry.NotificationType],
                [entry.InvokerFactory]));
            return;
        }

        var handlerTypes = new List<Type>();
        var seenHandlers = new HashSet<Type>();
        foreach (var entry in _requests)
        {
            if (seenHandlers.Add(entry.HandlerType))
            {
                handlerTypes.Add(entry.HandlerType);
            }
        }

        foreach (var entry in _notifications)
        {
            if (seenHandlers.Add(entry.HandlerType))
            {
                handlerTypes.Add(entry.HandlerType);
            }
        }

        handlerTypes.Sort(static (left, right) => StringComparer.Ordinal.Compare(left.FullName, right.FullName));

        foreach (var handlerType in handlerTypes)
        {
            foreach (var entry in _requests)
            {
                if (entry.HandlerType != handlerType)
                {
                    continue;
                }

                RegisterRequestEntry(entry, requestHandlers, requestDispatcherFactories, handlerConcreteTypes);
            }

            List<NotificationEntry>? declared = null;
            foreach (var entry in _notifications)
            {
                if (entry.HandlerType != handlerType)
                {
                    continue;
                }

                declared ??= [];
                if (!declared.Exists(e => e.NotificationType == entry.NotificationType))
                {
                    declared.Add(entry);
                }
            }

            if (declared is null)
            {
                continue;
            }

            handlerConcreteTypes.Add(handlerType);
            if (declared.Count > 1)
            {
                declared.Sort(static (left, right) =>
                    StringComparer.Ordinal.Compare(left.NotificationType.FullName, right.NotificationType.FullName));
            }

            var declaredTypes = new Type[declared.Count];
            var factories = new Func<NotificationInvokerBase>[declared.Count];
            for (var i = 0; i < declared.Count; i++)
            {
                declaredTypes[i] = declared[i].NotificationType;
                factories[i] = declared[i].InvokerFactory;
            }

            notificationHandlers.Add(new NotificationHandlerRegistration(handlerType, declaredTypes, factories));
        }
    }

    private static void RegisterRequestEntry(
        in RequestEntry entry,
        Dictionary<(Type RequestType, Type ResponseType), Type> requestHandlers,
        Dictionary<(Type RequestType, Type ResponseType), Func<Type[], RequestDispatcherBase>> requestDispatcherFactories,
        HashSet<Type> handlerConcreteTypes)
    {
        var key = (entry.RequestType, entry.ResponseType);
        if (requestHandlers.TryGetValue(key, out var existingHandler))
        {
            throw new InvalidOperationException(
                $"Multiple request handlers registered for request '{key.RequestType.FullName ?? key.RequestType.Name}' (response '{key.ResponseType.FullName ?? key.ResponseType.Name}'): '{existingHandler.FullName ?? existingHandler.Name}' and '{entry.HandlerType.FullName ?? entry.HandlerType.Name}'.");
        }

        requestHandlers.Add(key, entry.HandlerType);
        requestDispatcherFactories[key] = entry.DispatcherFactory;
        handlerConcreteTypes.Add(entry.HandlerType);
    }

    private readonly record struct RequestEntry(
        Type RequestType,
        Type ResponseType,
        Type HandlerType,
        Func<Type[], RequestDispatcherBase> DispatcherFactory);

    private readonly record struct NotificationEntry(
        Type NotificationType,
        Type HandlerType,
        Func<NotificationInvokerBase> InvokerFactory);
}
