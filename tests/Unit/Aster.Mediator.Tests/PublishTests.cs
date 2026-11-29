using Microsoft.Extensions.DependencyInjection;

namespace Aster.Mediator.Tests;

public sealed class PublishTests
{
    public sealed record OrderedNotification : INotification;

    public sealed record FailingNotification(
        ExecutionLog Log,
        Exception FirstError,
        Exception SecondError,
        bool FirstThrowsSynchronously) : INotification;

    public sealed class HandlerA_Failing : INotificationHandler<FailingNotification>
    {
        public Task Handle(FailingNotification notification, CancellationToken ct)
        {
            notification.Log.Record("A");
            if (notification.FirstThrowsSynchronously)
            {
                throw notification.FirstError;
            }

            return ThrowAsync(notification.FirstError);
        }

        private static async Task ThrowAsync(Exception ex)
        {
            await Task.Yield();
            throw ex;
        }
    }

    public sealed class HandlerB_Succeeds : INotificationHandler<FailingNotification>
    {
        public Task Handle(FailingNotification notification, CancellationToken ct)
        {
            notification.Log.Record("B");
            return Task.CompletedTask;
        }
    }

    public sealed class HandlerC_Failing : INotificationHandler<FailingNotification>
    {
        public async Task Handle(FailingNotification notification, CancellationToken ct)
        {
            notification.Log.Record("C");
            await Task.Yield();
            throw notification.SecondError;
        }
    }

    public sealed record NoHandlerNotification : INotification;

    public sealed record TokenNotification(List<CancellationToken> Captured) : INotification;

    public sealed class TokenNotificationHandler1 : INotificationHandler<TokenNotification>
    {
        public Task Handle(TokenNotification notification, CancellationToken ct)
        {
            notification.Captured.Add(ct);
            return Task.CompletedTask;
        }
    }

    public sealed class TokenNotificationHandler2 : INotificationHandler<TokenNotification>
    {
        public Task Handle(TokenNotification notification, CancellationToken ct)
        {
            notification.Captured.Add(ct);
            return Task.CompletedTask;
        }
    }

    public sealed record ConcurrentNotification(
        TaskCompletionSource FirstEntered,
        TaskCompletionSource SecondEntered,
        TaskCompletionSource ReleaseGate) : INotification;

    public sealed class ConcurrentHandler1 : INotificationHandler<ConcurrentNotification>
    {
        public Task Handle(ConcurrentNotification notification, CancellationToken ct)
        {
            notification.FirstEntered.TrySetResult();
            return notification.ReleaseGate.Task.WaitAsync(TimeSpan.FromSeconds(10), ct);
        }
    }

    public sealed class ConcurrentHandler2 : INotificationHandler<ConcurrentNotification>
    {
        public Task Handle(ConcurrentNotification notification, CancellationToken ct)
        {
            notification.SecondEntered.TrySetResult();
            return notification.ReleaseGate.Task.WaitAsync(TimeSpan.FromSeconds(10), ct);
        }
    }

    public class BasePolymorphicNotification(ExecutionLog log) : INotification
    {
        public ExecutionLog Log { get; } = log;
    }

    public sealed class DerivedPolymorphicNotification(ExecutionLog log) : BasePolymorphicNotification(log);

    public sealed class DualPolymorphicHandler
        : INotificationHandler<BasePolymorphicNotification>,
          INotificationHandler<DerivedPolymorphicNotification>
    {
        public Task Handle(BasePolymorphicNotification notification, CancellationToken ct)
        {
            notification.Log.Record("dual:base");
            return Task.CompletedTask;
        }

        public Task Handle(DerivedPolymorphicNotification notification, CancellationToken ct)
        {
            notification.Log.Record("dual:derived");
            return Task.CompletedTask;
        }
    }

    public sealed class BaseOnlyPolymorphicHandler : INotificationHandler<BasePolymorphicNotification>
    {
        public Task Handle(BasePolymorphicNotification notification, CancellationToken ct)
        {
            notification.Log.Record("base-only");
            return Task.CompletedTask;
        }
    }

    public interface ISiblingNotificationA : INotification;

    public interface ISiblingNotificationB : INotification;

    public sealed record AmbiguousSiblingNotification : ISiblingNotificationA, ISiblingNotificationB;

    public sealed class AmbiguousSiblingHandler
        : INotificationHandler<ISiblingNotificationA>,
          INotificationHandler<ISiblingNotificationB>
    {
        public Task Handle(ISiblingNotificationA notification, CancellationToken ct) =>
            Task.CompletedTask;

        public Task Handle(ISiblingNotificationB notification, CancellationToken ct) =>
            Task.CompletedTask;
    }

    public interface ISubSiblingNotificationA : ISiblingNotificationA;

    public sealed record HierarchicalInterfaceNotification(ExecutionLog Log) : ISubSiblingNotificationA;

    public sealed class HierarchicalInterfaceHandler
        : INotificationHandler<ISiblingNotificationA>,
          INotificationHandler<ISubSiblingNotificationA>
    {
        public Task Handle(ISiblingNotificationA notification, CancellationToken ct)
        {
            if (notification is HierarchicalInterfaceNotification h)
            {
                h.Log.Record("iface:base");
            }

            return Task.CompletedTask;
        }

        public Task Handle(ISubSiblingNotificationA notification, CancellationToken ct)
        {
            if (notification is HierarchicalInterfaceNotification h)
            {
                h.Log.Record("iface:sub");
            }

            return Task.CompletedTask;
        }
    }

    [Fact]
    public async Task Publish_NullNotification_ThrowsArgumentNull()
    {
        var services = new ServiceCollection();
        services.AddAsterMediator(_ => { });

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var publisher = scope.ServiceProvider.GetRequiredService<IPublisher>();

        await Assert.ThrowsAsync<ArgumentNullException>(() => publisher.Publish(null!));
    }

    [Fact]
    public async Task Publish_Sequential_InvokesInDeterministicOrder()
    {
        var asmFirst = DynamicTestAssemblyFactory.CreateAssemblyWithTrackingNotificationHandlers(
            "Aster.Mediator.Dynamic.OrderFirst",
            typeof(OrderedNotification),
            "Z.LastInFirstAsm",
            "A.FirstInFirstAsm");

        var asmSecond = DynamicTestAssemblyFactory.CreateAssemblyWithTrackingNotificationHandlers(
            "Aster.Mediator.Dynamic.OrderSecond",
            typeof(OrderedNotification),
            "B.SecondInSecondAsm",
            "A.FirstInSecondAsm");

        var log = new ExecutionLog();
        var services = new ServiceCollection();
        services.AddSingleton(log);
        services.AddAsterMediator(o =>
        {
            o.NotificationPublishStrategy = NotificationPublishStrategy.Sequential;
            o.RegisterServicesFromAssembly(asmFirst);
            o.RegisterServicesFromAssembly(asmSecond);
            // Duplicate registration must keep original assembly order.
            o.RegisterServicesFromAssembly(asmFirst);
        });

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var publisher = scope.ServiceProvider.GetRequiredService<IPublisher>();

        await publisher.Publish(new OrderedNotification());

        Assert.Equal(
            [
                "A.FirstInFirstAsm",
                "Z.LastInFirstAsm",
                "A.FirstInSecondAsm",
                "B.SecondInSecondAsm",
            ],
            log.Snapshot());
    }

    [Fact]
    public async Task Publish_Sequential_FirstFailureStopsRemainingHandlers()
    {
        var log = new ExecutionLog();
        var services = new ServiceCollection();
        services.AddAsterMediator(o =>
        {
            o.NotificationPublishStrategy = NotificationPublishStrategy.Sequential;
            o.RegisterServicesFromAssemblyContaining<HandlerA_Failing>();
        });

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var publisher = scope.ServiceProvider.GetRequiredService<IPublisher>();

        var firstError = new InvalidOperationException("first-fail");
        var secondError = new ApplicationException("second-fail");

        var thrown = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            publisher.Publish(new FailingNotification(log, firstError, secondError, FirstThrowsSynchronously: false)));

        Assert.Same(firstError, thrown);
        Assert.Equal(["A"], log.Snapshot());
    }

    [Fact]
    public async Task Publish_Parallel_AggregatesAllFailures()
    {
        var log = new ExecutionLog();
        var services = new ServiceCollection();
        services.AddAsterMediator(o =>
        {
            o.NotificationPublishStrategy = NotificationPublishStrategy.Parallel;
            o.RegisterServicesFromAssemblyContaining<HandlerA_Failing>();
        });

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var publisher = scope.ServiceProvider.GetRequiredService<IPublisher>();

        var firstError = new InvalidOperationException("async-first");
        var secondError = new InvalidDataException("async-second");

        var agg = await Assert.ThrowsAsync<AggregateException>(() =>
            publisher.Publish(new FailingNotification(log, firstError, secondError, FirstThrowsSynchronously: false)));

        Assert.Equal(2, agg.InnerExceptions.Count);
        Assert.Contains(firstError, agg.InnerExceptions);
        Assert.Contains(secondError, agg.InnerExceptions);

        var executed = log.Snapshot();
        Assert.Equal(3, executed.Count);
        Assert.Contains("A", executed);
        Assert.Contains("B", executed);
        Assert.Contains("C", executed);
    }

    [Fact]
    public async Task Publish_Parallel_AllHandlersInvokedEvenWhenOneThrowsSynchronously()
    {
        var log = new ExecutionLog();
        var services = new ServiceCollection();
        services.AddAsterMediator(o =>
        {
            o.NotificationPublishStrategy = NotificationPublishStrategy.Parallel;
            o.RegisterServicesFromAssemblyContaining<HandlerA_Failing>();
        });

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var publisher = scope.ServiceProvider.GetRequiredService<IPublisher>();

        var firstError = new InvalidOperationException("sync-first");
        var secondError = new InvalidDataException("async-second");

        var agg = await Assert.ThrowsAsync<AggregateException>(() =>
            publisher.Publish(new FailingNotification(log, firstError, secondError, FirstThrowsSynchronously: true)));

        Assert.Equal(2, agg.InnerExceptions.Count);
        Assert.Contains(firstError, agg.InnerExceptions);
        Assert.Contains(secondError, agg.InnerExceptions);

        var executed = log.Snapshot();
        Assert.Equal(3, executed.Count);
        Assert.Contains("A", executed);
        Assert.Contains("B", executed);
        Assert.Contains("C", executed);
    }

    [Fact]
    public async Task Publish_NoHandlers_Completes()
    {
        var services = new ServiceCollection();
        services.AddAsterMediator(_ => { });

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var publisher = scope.ServiceProvider.GetRequiredService<IPublisher>();

        await publisher.Publish(new NoHandlerNotification());
    }

    [Fact]
    public async Task Publish_CancellationToken_FlowsToHandlers()
    {
        var services = new ServiceCollection();
        services.AddAsterMediator(o => o.RegisterServicesFromAssemblyContaining<TokenNotificationHandler1>());

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var publisher = scope.ServiceProvider.GetRequiredService<IPublisher>();

        using var cts = new CancellationTokenSource();
        var captured = new List<CancellationToken>();
        await publisher.Publish(new TokenNotification(captured), cts.Token);

        Assert.Equal(2, captured.Count);
        Assert.All(captured, t => Assert.Equal(cts.Token, t));
    }

    [Fact]
    public async Task Publish_PreCancelledToken_ThrowsBeforeAnyHandler()
    {
        var services = new ServiceCollection();
        services.AddAsterMediator(o => o.RegisterServicesFromAssemblyContaining<TokenNotificationHandler1>());

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var publisher = scope.ServiceProvider.GetRequiredService<IPublisher>();

        using var cts = new CancellationTokenSource();
        cts.Cancel();

        var captured = new List<CancellationToken>();
        await Assert.ThrowsAsync<OperationCanceledException>(() =>
            publisher.Publish(new TokenNotification(captured), cts.Token));

        Assert.Empty(captured);
    }

    [Fact]
    public async Task Publish_Sequential_FirstFailureSyncThrow_StopsRemainingHandlers()
    {
        var log = new ExecutionLog();
        var services = new ServiceCollection();
        services.AddAsterMediator(o =>
        {
            o.NotificationPublishStrategy = NotificationPublishStrategy.Sequential;
            o.RegisterServicesFromAssemblyContaining<HandlerA_Failing>();
        });

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var publisher = scope.ServiceProvider.GetRequiredService<IPublisher>();

        var firstError = new InvalidOperationException("sync-first-fail");
        var secondError = new InvalidDataException("second-fail");

        var task = publisher.Publish(
            new FailingNotification(log, firstError, secondError, FirstThrowsSynchronously: true));
        var thrown = await Assert.ThrowsAsync<InvalidOperationException>(() => task);

        Assert.Same(firstError, thrown);
        Assert.Equal(["A"], log.Snapshot());
    }

    [Fact]
    public async Task Publish_Parallel_RunsHandlersConcurrently()
    {
        var services = new ServiceCollection();
        services.AddAsterMediator(o =>
        {
            o.NotificationPublishStrategy = NotificationPublishStrategy.Parallel;
            o.RegisterServicesFromAssemblyContaining<ConcurrentHandler1>();
        });

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var publisher = scope.ServiceProvider.GetRequiredService<IPublisher>();

        var firstEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var publishTask = publisher.Publish(new ConcurrentNotification(firstEntered, secondEntered, releaseGate));

        // Both handlers must enter concurrently before either can complete.
        await Task.WhenAll(firstEntered.Task, secondEntered.Task).WaitAsync(TimeSpan.FromSeconds(10));

        releaseGate.TrySetResult();
        await publishTask.WaitAsync(TimeSpan.FromSeconds(10));
    }

    [Fact]
    public async Task Publish_Polymorphic_HandlerImplementingBaseAndDerived_InvokedOnceViaMostSpecificInterface()
    {
        var services = new ServiceCollection();
        services.AddAsterMediator(o =>
            o.RegisterServicesFromAssemblyContaining<DualPolymorphicHandler>());

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var publisher = scope.ServiceProvider.GetRequiredService<IPublisher>();

        var derivedLog = new ExecutionLog();
        await publisher.Publish(new DerivedPolymorphicNotification(derivedLog));

        // BaseOnlyPolymorphicHandler runs (alphabetically before DualPolymorphicHandler),
        // and DualPolymorphicHandler runs ONCE via INotificationHandler<DerivedPolymorphicNotification>.
        Assert.Equal(["base-only", "dual:derived"], derivedLog.Snapshot());

        var baseLog = new ExecutionLog();
        await publisher.Publish(new BasePolymorphicNotification(baseLog));
        Assert.Equal(["base-only", "dual:base"], baseLog.Snapshot());
    }

    [Fact]
    public async Task Publish_Polymorphic_HandlerImplementingSiblingInterfaces_ThrowsInvalidOperation()
    {
        var services = new ServiceCollection();
        services.AddAsterMediator(o =>
            o.RegisterServicesFromAssemblyContaining<AmbiguousSiblingHandler>());

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var publisher = scope.ServiceProvider.GetRequiredService<IPublisher>();

        var task = publisher.Publish(new AmbiguousSiblingNotification());
        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => task);

        Assert.Contains(typeof(AmbiguousSiblingHandler).FullName!, ex.Message, StringComparison.Ordinal);
        Assert.Contains(typeof(ISiblingNotificationA).FullName!, ex.Message, StringComparison.Ordinal);
        Assert.Contains(typeof(ISiblingNotificationB).FullName!, ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Publish_Polymorphic_HandlerImplementingInheritedInterfaces_InvokedOnceViaMostSpecificInterface()
    {
        var services = new ServiceCollection();
        services.AddAsterMediator(o =>
            o.RegisterServicesFromAssemblyContaining<HierarchicalInterfaceHandler>());

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var publisher = scope.ServiceProvider.GetRequiredService<IPublisher>();

        var log = new ExecutionLog();
        await publisher.Publish(new HierarchicalInterfaceNotification(log));

        Assert.Equal(["iface:sub"], log.Snapshot());
    }
}
