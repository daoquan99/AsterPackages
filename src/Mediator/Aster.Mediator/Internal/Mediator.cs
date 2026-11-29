namespace Aster.Mediator.Internal;

internal sealed class Mediator(
    IServiceProvider serviceProvider,
    MediatorDispatchCache cache,
    MediatorRegistry registry) : IMediator
{
    public async Task<TResponse> Send<TResponse>(IRequest<TResponse> request, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ct.ThrowIfCancellationRequested();

        var dispatcher = cache.GetRequestDispatcher<TResponse>(request.GetType());
        return await dispatcher.Handle(request, serviceProvider, ct).ConfigureAwait(false);
    }

    public async Task Publish(INotification notification, CancellationToken ct = default)
    {
        ArgumentNullException.ThrowIfNull(notification);
        ct.ThrowIfCancellationRequested();

        var dispatcher = cache.GetNotificationDispatcher(notification.GetType());
        await dispatcher.Publish(notification, serviceProvider, registry.NotificationPublishStrategy, ct).ConfigureAwait(false);
    }
}
