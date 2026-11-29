using System.Collections.Concurrent;
using System.Diagnostics.CodeAnalysis;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Mediator.Internal;

internal abstract class RequestHandlerWrapperBase
{
}

internal abstract class RequestHandlerWrapperBase<TResponse> : RequestHandlerWrapperBase
{
    public abstract Task<TResponse> Handle(
        IRequest<TResponse> request,
        IServiceProvider serviceProvider,
        CancellationToken ct);
}

internal sealed class RequestHandlerWrapper<TRequest, TResponse>(
    Type handlerType,
    Type[] behaviorTypes) : RequestHandlerWrapperBase<TResponse>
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

internal sealed class NotificationHandlerWrapper(NotificationInvokerBase[] invokers)
{
    public static readonly NotificationHandlerWrapper Empty = new([]);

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
    private readonly ConcurrentDictionary<(Type RequestType, Type ResponseType), Lazy<RequestHandlerWrapperBase>> _requestWrappers = new();
    private readonly ConcurrentDictionary<Type, Lazy<NotificationHandlerWrapper>> _notificationWrappers = new();
    private int _wrapperBuildCount;

    internal int WrapperBuildCount => Volatile.Read(ref _wrapperBuildCount);

    public RequestHandlerWrapperBase<TResponse> GetRequestWrapper<TResponse>(Type requestType)
    {
        var key = (requestType, typeof(TResponse));
        if (_requestWrappers.TryGetValue(key, out var existing))
        {
            return (RequestHandlerWrapperBase<TResponse>)existing.Value;
        }

        if (!registry.TryGetRequestHandler(key, out var handlerType))
        {
            ThrowMissingOrMismatchedHandler(requestType, typeof(TResponse));
        }

        var lazy = _requestWrappers.GetOrAdd(
            key,
            k => new Lazy<RequestHandlerWrapperBase>(
                () => BuildRequestWrapper(k.RequestType, k.ResponseType, handlerType!),
                LazyThreadSafetyMode.ExecutionAndPublication));

        return (RequestHandlerWrapperBase<TResponse>)lazy.Value;
    }

    public NotificationHandlerWrapper GetNotificationWrapper(Type notificationType)
    {
        if (_notificationWrappers.TryGetValue(notificationType, out var existing))
        {
            return existing.Value;
        }

        var lazy = _notificationWrappers.GetOrAdd(
            notificationType,
            t => new Lazy<NotificationHandlerWrapper>(
                () => BuildNotificationWrapper(t),
                LazyThreadSafetyMode.ExecutionAndPublication));

        return lazy.Value;
    }

    private RequestHandlerWrapperBase BuildRequestWrapper(Type requestType, Type responseType, Type handlerType)
    {
        Interlocked.Increment(ref _wrapperBuildCount);
        var behaviorTypes = registry.ResolveBehaviorTypes(requestType, responseType);
        var wrapperType = typeof(RequestHandlerWrapper<,>).MakeGenericType(requestType, responseType);
        return (RequestHandlerWrapperBase)Activator.CreateInstance(wrapperType, handlerType, behaviorTypes)!;
    }

    private NotificationHandlerWrapper BuildNotificationWrapper(Type notificationType)
    {
        var entries = registry.NotificationHandlers;
        List<NotificationInvokerBase>? invokers = null;

        for (var i = 0; i < entries.Length; i++)
        {
            var entry = entries[i];
            if (entry.DeclaredNotificationType.IsAssignableFrom(notificationType))
            {
                invokers ??= [];
                var invokerType = typeof(NotificationInvoker<>).MakeGenericType(entry.DeclaredNotificationType);
                invokers.Add((NotificationInvokerBase)Activator.CreateInstance(invokerType, entry.HandlerType)!);
            }
        }

        return invokers is null ? NotificationHandlerWrapper.Empty : new NotificationHandlerWrapper([.. invokers]);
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
