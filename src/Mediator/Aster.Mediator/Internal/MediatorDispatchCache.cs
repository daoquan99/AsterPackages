using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Mediator.Internal;

internal abstract class RequestDispatcherBase
{
}

internal abstract class RequestDispatcherBase<TResponse> : RequestDispatcherBase
{
    public abstract Task<TResponse> Handle(
        IRequest<TResponse> request,
        IServiceProvider serviceProvider,
        CancellationToken ct);
}

internal sealed class RequestDispatcher<TRequest, TResponse> : RequestDispatcherBase<TResponse>
    where TRequest : IRequest<TResponse>
{
    internal readonly Type HandlerType;
    internal readonly Type[] BehaviorTypes;

    public RequestDispatcher(Type handlerType, Type[] behaviorTypes)
    {
        HandlerType = handlerType;
        BehaviorTypes = behaviorTypes;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public override Task<TResponse> Handle(
        IRequest<TResponse> request,
        IServiceProvider serviceProvider,
        CancellationToken ct)
    {
        var typedRequest = (TRequest)request;

        if (BehaviorTypes.Length == 0)
        {
            var handler = (IRequestHandler<TRequest, TResponse>)serviceProvider.GetRequiredService(HandlerType);
            return handler.Handle(typedRequest, ct);
        }

        return new PipelineInvocation<TRequest, TResponse>(typedRequest, serviceProvider, this, ct)
            .Invoke(0);
    }
}

internal abstract class NotificationInvokerBase
{
    public abstract Task Invoke(
        IServiceProvider serviceProvider,
        INotification notification,
        CancellationToken ct);
}

internal sealed class NotificationInvoker<TNotification>(Type handlerType) : NotificationInvokerBase
    where TNotification : INotification
{
    public override Task Invoke(
        IServiceProvider serviceProvider,
        INotification notification,
        CancellationToken ct)
    {
        var handler = (INotificationHandler<TNotification>)serviceProvider.GetRequiredService(handlerType);
        return handler.Handle((TNotification)notification, ct);
    }
}

internal sealed class NotificationDispatcher(NotificationInvokerBase[] invokers)
{
    public static readonly NotificationDispatcher Empty = new([]);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Task Publish(
        INotification notification,
        IServiceProvider serviceProvider,
        NotificationPublishStrategy strategy,
        CancellationToken ct)
    {
        if (invokers.Length == 0)
        {
            return Task.CompletedTask;
        }

        return strategy == NotificationPublishStrategy.Parallel
            ? PublishParallelAsync(notification, serviceProvider, ct)
            : PublishSequentialAsync(notification, serviceProvider, ct);
    }

    private Task PublishSequentialAsync(
        INotification notification,
        IServiceProvider serviceProvider,
        CancellationToken ct)
    {
        // Fast path: no state machine until the first handler that does not complete synchronously and successfully.
        for (var i = 0; i < invokers.Length; i++)
        {
            var task = invokers[i].Invoke(serviceProvider, notification, ct);
            if (!task.IsCompletedSuccessfully)
            {
                return AwaitRemainingAsync(task, i + 1, notification, serviceProvider, ct);
            }
        }

        return Task.CompletedTask;
    }

    private async Task AwaitRemainingAsync(
        Task pending,
        int nextIndex,
        INotification notification,
        IServiceProvider serviceProvider,
        CancellationToken ct)
    {
        await pending.ConfigureAwait(false);
        for (var i = nextIndex; i < invokers.Length; i++)
        {
            await invokers[i].Invoke(serviceProvider, notification, ct).ConfigureAwait(false);
        }
    }

    private async Task PublishParallelAsync(
        INotification notification,
        IServiceProvider serviceProvider,
        CancellationToken ct)
    {
        var tasks = new Task[invokers.Length];
        for (var i = 0; i < invokers.Length; i++)
        {
            tasks[i] = InvokeSafely(invokers[i], serviceProvider, notification, ct);
        }

        await Task.WhenAll(tasks).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);

        List<Exception>? exceptions = null;
        for (var i = 0; i < tasks.Length; i++)
        {
            var task = tasks[i];
            if (task.IsFaulted && task.Exception is not null)
            {
                exceptions ??= [];
                exceptions.AddRange(task.Exception.InnerExceptions);
            }
            else if (task.IsCanceled)
            {
                exceptions ??= [];
                try
                {
                    task.GetAwaiter().GetResult();
                }
                catch (OperationCanceledException oce)
                {
                    exceptions.Add(oce);
                }
            }
        }

        if (exceptions is not null)
        {
            throw new AggregateException(exceptions);
        }
    }

    [SuppressMessage(
        "Design",
        "CA1031:Do not catch general exception types",
        Justification = "Parallel notification dispatch must invoke every handler even if one throws synchronously, aggregating all failures into AggregateException.")]
    private static Task InvokeSafely(
        NotificationInvokerBase invoker,
        IServiceProvider serviceProvider,
        INotification notification,
        CancellationToken ct)
    {
        try
        {
            return invoker.Invoke(serviceProvider, notification, ct);
        }
        catch (Exception ex)
        {
            return Task.FromException(ex);
        }
    }
}

internal readonly record struct DispatchKey(Type Request, Type Response);

internal sealed class MediatorDispatchCache(MediatorRegistry registry)
{
    private sealed class DispatchKeyComparer : IEqualityComparer<DispatchKey>
    {
        public static readonly DispatchKeyComparer Instance = new();

        public bool Equals(DispatchKey x, DispatchKey y) =>
            ReferenceEquals(x.Request, y.Request) && ReferenceEquals(x.Response, y.Response);

        public int GetHashCode(DispatchKey obj) =>
            HashCode.Combine(RuntimeHelpers.GetHashCode(obj.Request), RuntimeHelpers.GetHashCode(obj.Response));
    }

    private sealed class LastRequestEntry(Type requestType, Type responseType, RequestDispatcherBase dispatcher)
    {
        public Type RequestType { get; } = requestType;
        public Type ResponseType { get; } = responseType;
        public RequestDispatcherBase Dispatcher { get; } = dispatcher;
    }

    private sealed class LastNotificationEntry(Type notificationType, NotificationDispatcher dispatcher)
    {
        public Type NotificationType { get; } = notificationType;
        public NotificationDispatcher Dispatcher { get; } = dispatcher;
    }

    // Built dispatchers are stored directly; the Lazy<> maps exist only while a key is being built for the first time,
    // so every key is built exactly once even under concurrent first calls (WrapperBuildCount semantics preserved).
    private readonly ConcurrentDictionary<DispatchKey, RequestDispatcherBase> _requestDispatchers = new(DispatchKeyComparer.Instance);
    private readonly ConcurrentDictionary<DispatchKey, Lazy<RequestDispatcherBase>> _pendingRequestDispatchers = new(DispatchKeyComparer.Instance);
    private readonly ConcurrentDictionary<Type, NotificationDispatcher> _notificationDispatchers = new();
    private readonly ConcurrentDictionary<Type, Lazy<NotificationDispatcher>> _pendingNotificationDispatchers = new();
    private LastRequestEntry? _lastRequest;
    private LastNotificationEntry? _lastNotification;
    private int _wrapperBuildCount;
    private int _makeGenericTypeCount;

    internal int WrapperBuildCount => Volatile.Read(ref _wrapperBuildCount);

    internal int MakeGenericTypeCount => Volatile.Read(ref _makeGenericTypeCount);

    internal void IncrementMakeGenericTypeCount() => Interlocked.Increment(ref _makeGenericTypeCount);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public RequestDispatcherBase<TResponse> GetRequestDispatcher<TResponse>(Type requestType)
    {
        var last = Volatile.Read(ref _lastRequest);
        if (last is not null
            && ReferenceEquals(last.RequestType, requestType)
            && ReferenceEquals(last.ResponseType, typeof(TResponse)))
        {
            return (RequestDispatcherBase<TResponse>)last.Dispatcher;
        }

        return GetRequestDispatcherSlow<TResponse>(requestType);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private RequestDispatcherBase<TResponse> GetRequestDispatcherSlow<TResponse>(Type requestType)
    {
        var key = new DispatchKey(requestType, typeof(TResponse));
        if (!_requestDispatchers.TryGetValue(key, out var dispatcher))
        {
            dispatcher = GetOrBuildRequestDispatcher(key);
        }

        Volatile.Write(ref _lastRequest, new LastRequestEntry(requestType, typeof(TResponse), dispatcher));
        return (RequestDispatcherBase<TResponse>)dispatcher;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public NotificationDispatcher GetNotificationDispatcher(Type notificationType)
    {
        var last = Volatile.Read(ref _lastNotification);
        if (last is not null && ReferenceEquals(last.NotificationType, notificationType))
        {
            return last.Dispatcher;
        }

        return GetNotificationDispatcherSlow(notificationType);
    }

    [MethodImpl(MethodImplOptions.NoInlining)]
    private NotificationDispatcher GetNotificationDispatcherSlow(Type notificationType)
    {
        if (!_notificationDispatchers.TryGetValue(notificationType, out var dispatcher))
        {
            var lazy = _pendingNotificationDispatchers.GetOrAdd(
                notificationType,
                t => new Lazy<NotificationDispatcher>(
                    () => _notificationDispatchers.TryGetValue(t, out var built) ? built : BuildNotificationDispatcher(t),
                    LazyThreadSafetyMode.ExecutionAndPublication));

            dispatcher = lazy.Value;
            _notificationDispatchers.TryAdd(notificationType, dispatcher);
            _pendingNotificationDispatchers.TryRemove(new KeyValuePair<Type, Lazy<NotificationDispatcher>>(notificationType, lazy));
        }

        Volatile.Write(ref _lastNotification, new LastNotificationEntry(notificationType, dispatcher));
        return dispatcher;
    }

    private RequestDispatcherBase GetOrBuildRequestDispatcher(DispatchKey key)
    {
        if (!registry.TryGetRequestHandler((key.Request, key.Response), out var handlerType))
        {
            ThrowMissingOrMismatchedHandler(key.Request, key.Response);
        }

        var lazy = _pendingRequestDispatchers.GetOrAdd(
            key,
            k => new Lazy<RequestDispatcherBase>(
                () => _requestDispatchers.TryGetValue(k, out var built) ? built : BuildRequestDispatcher(k, handlerType),
                LazyThreadSafetyMode.ExecutionAndPublication));

        var dispatcher = lazy.Value;

        // Publish before removing the pending entry: a racing caller that creates a new Lazy after the removal finds the
        // published dispatcher inside its factory instead of building a second one.
        _requestDispatchers.TryAdd(key, dispatcher);
        _pendingRequestDispatchers.TryRemove(new KeyValuePair<DispatchKey, Lazy<RequestDispatcherBase>>(key, lazy));
        return dispatcher;
    }

    private RequestDispatcherBase BuildRequestDispatcher(DispatchKey key, Type handlerType)
    {
        Interlocked.Increment(ref _wrapperBuildCount);
        var behaviorTypes = registry.ResolveBehaviorTypes(key.Request, key.Response);

        if (registry.TryGetRequestDispatcherFactory((key.Request, key.Response), out var factory))
        {
            return factory(behaviorTypes);
        }

        IncrementMakeGenericTypeCount();
        var dispatcherType = typeof(RequestDispatcher<,>).MakeGenericType(key.Request, key.Response);
        return (RequestDispatcherBase)Activator.CreateInstance(dispatcherType, handlerType, behaviorTypes)!;
    }

    private NotificationDispatcher BuildNotificationDispatcher(Type notificationType)
    {
        var registrations = registry.NotificationHandlers;
        List<NotificationInvokerBase>? invokers = null;
        List<Type>? matches = null;

        for (var i = 0; i < registrations.Length; i++)
        {
            var registration = registrations[i];
            matches?.Clear();

            var declaredTypes = registration.DeclaredNotificationTypes;
            for (var j = 0; j < declaredTypes.Length; j++)
            {
                var declaredType = declaredTypes[j];
                if (declaredType.IsAssignableFrom(notificationType))
                {
                    matches ??= [];
                    matches.Add(declaredType);
                }
            }

            if (matches is null || matches.Count == 0)
            {
                continue;
            }

            var selectedNotificationType = matches.Count == 1
                ? matches[0]
                : SelectMostSpecificNotificationType(notificationType, registration.HandlerType, matches);

            invokers ??= [];
            invokers.Add(CreateNotificationInvoker(registration, selectedNotificationType));
        }

        return invokers is null ? NotificationDispatcher.Empty : new NotificationDispatcher([.. invokers]);
    }

    private NotificationInvokerBase CreateNotificationInvoker(
        NotificationHandlerRegistration registration,
        Type selectedNotificationType)
    {
        var factories = registration.InvokerFactories;
        if (factories is not null)
        {
            var declaredTypes = registration.DeclaredNotificationTypes;
            for (var i = 0; i < declaredTypes.Length; i++)
            {
                if (declaredTypes[i] == selectedNotificationType)
                {
                    return factories[i]();
                }
            }
        }

        IncrementMakeGenericTypeCount();
        var invokerType = typeof(NotificationInvoker<>).MakeGenericType(selectedNotificationType);
        return (NotificationInvokerBase)Activator.CreateInstance(invokerType, registration.HandlerType)!;
    }

    private static Type SelectMostSpecificNotificationType(
        Type notificationType,
        Type handlerType,
        List<Type> matches)
    {
        for (var i = 0; i < matches.Count; i++)
        {
            var candidate = matches[i];
            var dominatesAll = true;
            for (var j = 0; j < matches.Count; j++)
            {
                if (i != j && !matches[j].IsAssignableFrom(candidate))
                {
                    dominatesAll = false;
                    break;
                }
            }

            if (dominatesAll)
            {
                return candidate;
            }
        }

        var ambiguousCandidates = new List<Type>();
        for (var i = 0; i < matches.Count; i++)
        {
            var candidate = matches[i];
            var hasMoreSpecific = false;
            for (var j = 0; j < matches.Count; j++)
            {
                if (i != j && candidate.IsAssignableFrom(matches[j]) && !matches[j].IsAssignableFrom(candidate))
                {
                    hasMoreSpecific = true;
                    break;
                }
            }

            if (!hasMoreSpecific)
            {
                ambiguousCandidates.Add(candidate);
            }
        }

        ambiguousCandidates.Sort(static (left, right) =>
            StringComparer.Ordinal.Compare(left.FullName, right.FullName));

        var candidateNames = string.Join(
            ", ",
            ambiguousCandidates.Select(static t => $"INotificationHandler<{t.FullName ?? t.Name}>"));

        throw new InvalidOperationException(
            $"Ambiguous notification handler dispatch for notification '{notificationType.FullName ?? notificationType.Name}': " +
            $"handler '{handlerType.FullName ?? handlerType.Name}' implements multiple equally specific interfaces ({candidateNames}).");
    }

    [DoesNotReturn]
    private void ThrowMissingOrMismatchedHandler(Type requestType, Type responseType)
    {
        var reqName = requestType.FullName ?? requestType.Name;
        var respName = responseType.FullName ?? responseType.Name;

        if (registry.TryGetRegisteredResponseTypes(requestType, out var registeredResponses))
        {
            var expected = string.Join(", ", registeredResponses.Select(static t => $"'{t.FullName ?? t.Name}'"));
            throw new InvalidOperationException(
                $"Response type mismatch for request type '{reqName}'. Registered response type(s): {expected}; requested: '{respName}'.");
        }

        throw new InvalidOperationException(
            $"No handler registered for request type '{reqName}' (response type '{respName}').");
    }
}
