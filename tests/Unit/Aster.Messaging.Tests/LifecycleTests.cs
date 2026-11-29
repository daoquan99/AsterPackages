using Aster.Messaging;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Aster.Messaging.Tests;

public sealed class LifecycleTests
{
    private sealed class BlockingState
    {
        public TaskCompletionSource Entered { get; } = TestAsync.NewTcs();
        public TaskCompletionSource Release { get; } = TestAsync.NewTcs();
        public TaskCompletionSource Cancelled { get; } = TestAsync.NewTcs();
    }

    private sealed class BlockingConsumer(BlockingState state) : IConsumer<OrderCreated>
    {
        public async Task Consume(ConsumeContext<OrderCreated> context)
        {
            state.Entered.TrySetResult();
            try
            {
                await state.Release.Task.WaitAsync(context.CancellationToken);
            }
            catch (OperationCanceledException)
            {
                state.Cancelled.TrySetResult();
                throw;
            }
        }
    }

    private sealed class RepublishDeadlockState
    {
        public TaskCompletionSource FirstEntered { get; } = TestAsync.NewTcs();
        public TaskCompletionSource CanRepublish { get; } = TestAsync.NewTcs();
        public TaskCompletionSource RepublishAttempted { get; } = TestAsync.NewTcs();
        public TaskCompletionSource<Exception?> RepublishError { get; } = TestAsync.NewTcs<Exception?>();
    }

    private sealed class RepublishingConsumer(RepublishDeadlockState state) : IConsumer<OrderCreated>
    {
        public async Task Consume(ConsumeContext<OrderCreated> context)
        {
            if (context.Message.OrderId != "first")
            {
                return;
            }

            state.FirstEntered.TrySetResult();
            await state.CanRepublish.Task;

            state.RepublishAttempted.TrySetResult();
            try
            {
                await context.PublishEndpoint.Publish(new OrderCreated("third", 3m));
                state.RepublishError.TrySetResult(null);
            }
            catch (Exception ex)
            {
                state.RepublishError.TrySetResult(ex);
            }
        }
    }

    [Fact]
    public async Task Stop_WaitsForInFlight_ThenStopsTransport()
    {
        var state = new BlockingState();
        InMemoryTransport? transport = null;

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<InMemoryTransport>("default", t => transport = t);
                b.AddConsumer<BlockingConsumer>();
            },
            s => s.AddSingleton(state));

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await publisher.Publish(new OrderCreated("in-flight", 1m));
        await state.Entered.Task.WaitAsync(TestAsync.SafetyTimeout);

        var stopTask = host.StopAsync();
        Assert.False(stopTask.IsCompleted);

        state.Release.TrySetResult();
        await stopTask.WaitAsync(TestAsync.SafetyTimeout);

        Assert.NotNull(transport);
        Assert.Empty(transport.GetDeadLetters("blocking"));
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            publisher.Publish(new OrderCreated("after-stop", 2m)));
    }

    [Fact]
    public async Task Stop_CancelledToken_CancelsInFlightAndAbandons()
    {
        var state = new BlockingState();
        InMemoryTransport? transport = null;

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<InMemoryTransport>("default", t => transport = t);
                b.AddConsumer<BlockingConsumer>();
            },
            s => s.AddSingleton(state));

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await publisher.Publish(new OrderCreated("in-flight", 1m));
        await state.Entered.Task.WaitAsync(TestAsync.SafetyTimeout);

        using var stopCts = new CancellationTokenSource();
        var stopTask = host.StopAsync(stopCts.Token);
        stopCts.Cancel();

        await state.Cancelled.Task.WaitAsync(TestAsync.SafetyTimeout);
        await stopTask.WaitAsync(TestAsync.SafetyTimeout);

        Assert.Empty(transport!.GetDeadLetters("blocking"));
    }

    [Fact]
    public async Task Stop_WhileConsumerRepublishesIntoFullQueue_Completes()
    {
        var state = new RepublishDeadlockState();

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<InMemoryTransport>("default", t => t.QueueCapacity = 1);
                b.AddConsumer<RepublishingConsumer>();
                b.ConfigureEndpoint<RepublishingConsumer>(e => e.ConcurrentMessageLimit = 1);
            },
            s => s.AddSingleton(state));

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();

        // 1. "first" is dequeued and blocks waiting for CanRepublish.
        await publisher.Publish(new OrderCreated("first", 1m));
        await state.FirstEntered.Task.WaitAsync(TestAsync.SafetyTimeout);

        // 2. "second" fills the bounded queue (capacity = 1).
        await publisher.Publish(new OrderCreated("second", 2m));

        // 3. Release "first" so it calls Publish("third") and blocks on the full queue.
        state.CanRepublish.TrySetResult();
        await state.RepublishAttempted.Task.WaitAsync(TestAsync.SafetyTimeout);

        // 4. Stop must complete without deadlock and unblock the republish with InvalidOperationException.
        await host.StopAsync().WaitAsync(TestAsync.SafetyTimeout);

        var err = await state.RepublishError.Task.WaitAsync(TestAsync.SafetyTimeout);
        Assert.IsType<InvalidOperationException>(err);
    }

    [Fact]
    public async Task Start_Twice_Throws()
    {
        using var host = HostFactory.CreateHost(b =>
            b.AddTransport<InMemoryTransport>("default"));

        var hostedServices = host.Services.GetServices<IHostedService>().ToArray();
        var messagingService = Assert.Single(hostedServices);

        await messagingService.StartAsync(CancellationToken.None);
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            messagingService.StartAsync(CancellationToken.None));

        await messagingService.StopAsync(CancellationToken.None);
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            messagingService.StartAsync(CancellationToken.None));
    }

    [Fact]
    public async Task Dispose_Twice_Safe()
    {
        var services = new ServiceCollection();
        services.AddAsterMessaging(b => b.AddTransport<InMemoryTransport>("default"));

        var sp = services.BuildServiceProvider();
        var hostedService = sp.GetRequiredService<IHostedService>();
        await hostedService.StartAsync(CancellationToken.None);

        await sp.DisposeAsync();
        await sp.DisposeAsync();
    }
}
