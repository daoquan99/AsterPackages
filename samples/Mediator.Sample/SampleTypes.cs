using System.Diagnostics;
using Aster.Mediator;

namespace Mediator.Sample;

public sealed record CreateOrder(Guid CustomerId, decimal Total) : IRequest<Guid>;

public sealed class CreateOrderHandler : IRequestHandler<CreateOrder, Guid>
{
    public Task<Guid> Handle(CreateOrder request, CancellationToken ct) =>
        Task.FromResult(Guid.NewGuid());
}

public sealed record ConfirmOrder(Guid OrderId) : IRequest;

public sealed class ConfirmOrderHandler : IRequestHandler<ConfirmOrder>
{
    public Task<Unit> Handle(ConfirmOrder request, CancellationToken ct)
    {
        Console.WriteLine($"[ConfirmOrderHandler] Order {request.OrderId} marked as confirmed.");
        return Unit.Task;
    }
}

public sealed record OrderConfirmedNotification(Guid OrderId) : INotification;

public sealed class AuditOrderConfirmedHandler : INotificationHandler<OrderConfirmedNotification>
{
    public Task Handle(OrderConfirmedNotification notification, CancellationToken ct)
    {
        Console.WriteLine($"[AuditOrderConfirmedHandler] Recorded confirmation for order {notification.OrderId}.");
        return Task.CompletedTask;
    }
}

public sealed class MetricsOrderConfirmedHandler : INotificationHandler<OrderConfirmedNotification>
{
    public Task Handle(OrderConfirmedNotification notification, CancellationToken ct)
    {
        Console.WriteLine($"[MetricsOrderConfirmedHandler] Incremented confirmed order counter for {notification.OrderId}.");
        return Task.CompletedTask;
    }
}

public sealed class LoggingBehavior<TRequest, TResponse> : IPipelineBehavior<TRequest, TResponse>
    where TRequest : IRequest<TResponse>
{
    public async Task<TResponse> Handle(
        TRequest request,
        RequestHandlerDelegate<TResponse> next,
        CancellationToken ct)
    {
        var requestName = typeof(TRequest).Name;
        var started = Stopwatch.GetTimestamp();
        Console.WriteLine($"[LoggingBehavior] Handling {requestName}");

        var response = await next();

        var elapsed = Stopwatch.GetElapsedTime(started);
        Console.WriteLine($"[LoggingBehavior] Handled {requestName} in {elapsed.TotalMilliseconds:F3} ms");
        return response;
    }
}
