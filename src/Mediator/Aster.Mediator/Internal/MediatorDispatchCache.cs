using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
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

internal sealed class RequestDispatcher<TRequest, TResponse>(
    Type handlerType,
    Type[] behaviorTypes) : RequestDispatcherBase<TResponse>
    where TRequest : IRequest<TResponse>
{
    public override Task<TResponse> Handle(
        IRequest<TResponse> request,
        IServiceProvider serviceProvider,
        CancellationToken ct)
    {
        var typedRequest = (TRequest)request;

        if (behaviorTypes.Length == 0)
        {
            var handler = (IRequestHandler<TRequest, TResponse>)serviceProvider.GetRequiredService(handlerType);
            return handler.Handle(typedRequest, ct);
        }

        RequestHandlerDelegate<TResponse> next = () =>
        {
            var handler = (IRequestHandler<TRequest, TResponse>)serviceProvider.GetRequiredService(handlerType);
            return handler.Handle(typedRequest, ct);
        };

        for (var i = behaviorTypes.Length - 1; i >= 0; i--)
        {
            var behaviorType = behaviorTypes[i];
            var currentNext = next;
            next = () =>
            {
                var behavior = (IPipelineBehavior<TRequest, TResponse>)serviceProvider.GetRequiredService(behaviorType);
                return behavior.Handle(typedRequest, currentNext, ct);
            };
        }

        return next();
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

    private async Task PublishSequentialAsync(
        INotification notification,
        IServiceProvider serviceProvider,
        CancellationToken ct)
    {
        for (var i = 0; i < invokers.Length; i++)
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

internal sealed class MediatorDispatchCache(MediatorRegistry registry)
{
    private readonly ConcurrentDictionary<(Type RequestType, Type ResponseType), Lazy<RequestDispatcherBase>> _requestDispatchers = new();
    private readonly ConcurrentDictionary<Type, Lazy<NotificationDispatcher>> _notificationDispatchers = new();
    private int _wrapperBuildCount;
    private int _makeGenericTypeCount;

    internal int WrapperBuildCount => Volatile.Read(ref _wrapperBuildCount);

    internal int MakeGenericTypeCount => Volatile.Read(ref _makeGenericTypeCount);

    internal void IncrementMakeGenericTypeCount() => Interlocked.Increment(ref _makeGenericTypeCount);

    public RequestDispatcherBase<TResponse> GetRequestDispatcher<TResponse>(Type requestType)
    {
        var key = (requestType, typeof(TResponse));
        if (_requestDispatchers.TryGetValue(key, out var existing))
        {
            return (RequestDispatcherBase<TResponse>)existing.Value;
        }

        if (!registry.TryGetRequestHandler(key, out var handlerType))
        {
            ThrowMissingOrMismatchedHandler(requestType, typeof(TResponse));
        }

        var lazy = _requestDispatchers.GetOrAdd(
            key,
            k => new Lazy<RequestDispatcherBase>(
                () => BuildRequestDispatcher(k.RequestType, k.ResponseType, handlerType!),
                LazyThreadSafetyMode.ExecutionAndPublication));

        return (RequestDispatcherBase<TResponse>)lazy.Value;
    }

    public NotificationDispatcher GetNotificationDispatcher(Type notificationType)
    {
        if (_notificationDispatchers.TryGetValue(notificationType, out var existing))
        {
            return existing.Value;
        }

        var lazy = _notificationDispatchers.GetOrAdd(
            notificationType,
            t => new Lazy<NotificationDispatcher>(
                () => BuildNotificationDispatcher(t),
                LazyThreadSafetyMode.ExecutionAndPublication));

        return lazy.Value;
    }

    private RequestDispatcherBase BuildRequestDispatcher(Type requestType, Type responseType, Type handlerType)
    {
        Interlocked.Increment(ref _wrapperBuildCount);
        var behaviorTypes = registry.ResolveBehaviorTypes(requestType, responseType);
        var dispatcherType = typeof(RequestDispatcher<,>).MakeGenericType(requestType, responseType);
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
            var invokerType = typeof(NotificationInvoker<>).MakeGenericType(selectedNotificationType);
            invokers.Add((NotificationInvokerBase)Activator.CreateInstance(invokerType, registration.HandlerType)!);
        }

        return invokers is null ? NotificationDispatcher.Empty : new NotificationDispatcher([.. invokers]);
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
