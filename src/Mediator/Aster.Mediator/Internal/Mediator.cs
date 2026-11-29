namespace Aster.Mediator.Internal;

internal sealed class Mediator(
    IServiceProvider serviceProvider,
    MediatorDispatchCache cache,
    MediatorRegistry registry) : IMediator
{
    public Task<TResponse> Send<TResponse>(IRequest<TResponse> request, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);

        if (ct.IsCancellationRequested)
        {
            return ThrowCanceledAsync<TResponse>(ct);
        }

        var wrapper = cache.GetRequestWrapper<TResponse>(request.GetType());
        return wrapper.Handle(request, serviceProvider, ct);
    }

    public Task Publish(INotification notification, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(notification);

        if (ct.IsCancellationRequested)
        {
            return ThrowCanceledAsync(ct);
        }

        var wrapper = cache.GetNotificationWrapper(notification.GetType());
        return wrapper.Publish(notification, serviceProvider, registry.NotificationPublishStrategy, ct);
    }

    private static async Task<TResponse> ThrowCanceledAsync<TResponse>(CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        return await Task.FromCanceled<TResponse>(ct).ConfigureAwait(false);
    }

    private static async Task ThrowCanceledAsync(CancellationToken ct)
    {
        ct.ThrowIfCancellationRequested();
        await Task.FromCanceled(ct).ConfigureAwait(false);
    }
}
