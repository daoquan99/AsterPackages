using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Mediator.Tests.HotPath;

/// <summary>
/// B4 (tech-design-p6-p9 §R1.3): <c>Send</c>/<c>Publish</c> stay <c>async</c>, so ExecutionContext changes made
/// synchronously by behaviors or handlers (AsyncLocal, Activity.Current) never flow back to the caller.
/// </summary>
public sealed class ExecutionContextIsolationTests
{
    private static readonly AsyncLocal<string?> Ambient = new();

    public sealed record AmbientReq(int Value) : IRequest<int>;

    public sealed class AmbientReqHandler : IRequestHandler<AmbientReq, int>
    {
        public Task<int> Handle(AmbientReq request, CancellationToken ct) =>
            Task.FromResult(Ambient.Value == "set-by-behavior" ? request.Value : -1);
    }

    public sealed class SetsAmbientSyncBehavior : IPipelineBehavior<AmbientReq, int>
    {
        public Task<int> Handle(AmbientReq request, RequestHandlerDelegate<int> next, CancellationToken ct)
        {
            Ambient.Value = "set-by-behavior";
            return next();
        }
    }

    public sealed record ActivityReq(int Value) : IRequest<int>;

    public sealed class ActivityReqHandler : IRequestHandler<ActivityReq, int>
    {
        public Task<int> Handle(ActivityReq request, CancellationToken ct) =>
            Task.FromResult(Activity.Current?.OperationName == "behavior-activity" ? request.Value : -1);
    }

    public sealed class StartsActivitySyncBehavior : IPipelineBehavior<ActivityReq, int>
    {
        public Task<int> Handle(ActivityReq request, RequestHandlerDelegate<int> next, CancellationToken ct)
        {
            // Deliberately not stopped: the activity must not leak to the caller through ExecutionContext.
            new Activity("behavior-activity").Start();
            return next();
        }
    }

    public sealed record AmbientNotification(int Value) : INotification;

    public sealed class SetsAmbientNotificationHandler : INotificationHandler<AmbientNotification>
    {
        public Task Handle(AmbientNotification notification, CancellationToken ct)
        {
            Ambient.Value = "set-by-handler";
            return Task.CompletedTask;
        }
    }

    private static ServiceProvider Build(Action<AsterMediatorOptions>? configure = null, NotificationPublishStrategy strategy = NotificationPublishStrategy.Sequential)
    {
        var services = new ServiceCollection();
        services.AddAsterMediator(o =>
        {
            o.NotificationPublishStrategy = strategy;
            o.RegisterServicesFromAssemblyContaining<ExecutionContextIsolationTests>();
            configure?.Invoke(o);
        });
        return services.BuildServiceProvider();
    }

    [Fact]
    public async Task SyncBehavior_SetsAsyncLocal_NotVisibleToCaller()
    {
        await using var provider = Build(o => o.AddBehavior<SetsAmbientSyncBehavior>());
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();
        Ambient.Value = null;

        var task = sender.Send(new AmbientReq(3));
        Assert.Null(Ambient.Value);
        var result = await task;

        Assert.Equal(3, result);
        Assert.Null(Ambient.Value);
    }

    [Fact]
    public async Task Activity_Current_RestoredAfterSend()
    {
        await using var provider = Build(o => o.AddBehavior<StartsActivitySyncBehavior>());
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();

        using var outer = new Activity("caller-activity").Start();
        var result = await sender.Send(new ActivityReq(9));

        Assert.Equal(9, result);
        Assert.Same(outer, Activity.Current);
    }

    [Theory]
    [InlineData(NotificationPublishStrategy.Sequential)]
    [InlineData(NotificationPublishStrategy.Parallel)]
    public async Task Publish_HandlerSetsAsyncLocal_NotVisibleToCaller(NotificationPublishStrategy strategy)
    {
        await using var provider = Build(strategy: strategy);
        using var scope = provider.CreateScope();
        var publisher = scope.ServiceProvider.GetRequiredService<IPublisher>();
        Ambient.Value = null;

        var task = publisher.Publish(new AmbientNotification(1));
        Assert.Null(Ambient.Value);
        await task;

        Assert.Null(Ambient.Value);
    }
}
