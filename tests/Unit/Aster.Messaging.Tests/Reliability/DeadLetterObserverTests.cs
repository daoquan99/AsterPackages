using System.Collections.Concurrent;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Messaging.Tests.Reliability;

public sealed class DeadLetterObserverTests
{
    private const string Sentinel = "ASTER-SECRET-SENTINEL";

    internal sealed class ObserverLog
    {
        public ConcurrentQueue<string> Order { get; } = new();

        public TaskCompletionSource BlockingEntered { get; } = TestAsync.NewTcs();

        public TaskCompletionSource NeverReleased { get; } = TestAsync.NewTcs();

        public CancellationToken BlockingToken { get; set; }
    }

    internal sealed class ThrowingObserver(ObserverLog log) : IDeadLetterObserver
    {
        public Task OnDeadLettering(DeadLetterContext context, CancellationToken cancellationToken)
        {
            log.Order.Enqueue("throwing");
            throw new InvalidOperationException("observer failure " + Sentinel);
        }
    }

    internal sealed class BlockingObserver(ObserverLog log) : IDeadLetterObserver
    {
        public Task OnDeadLettering(DeadLetterContext context, CancellationToken cancellationToken)
        {
            log.Order.Enqueue("blocking");
            log.BlockingToken = cancellationToken;
            log.BlockingEntered.TrySetResult();

            // Deliberately ignores its token: the runtime must still bound the wait.
            return log.NeverReleased.Task;
        }
    }

    internal sealed class LastObserver(ObserverLog log) : IDeadLetterObserver
    {
        public ConcurrentQueue<DeadLetterContext> Contexts { get; } = new();

        public Task OnDeadLettering(DeadLetterContext context, CancellationToken cancellationToken)
        {
            log.Order.Enqueue("last");
            Contexts.Enqueue(context);
            return Task.CompletedTask;
        }
    }

    [Fact]
    public async Task Observer_CalledInOrder_ExceptionSwallowed_TimeoutBounded()
    {
        var log = new ObserverLog();
        await using var fx = await ReliabilityFixture.StartAsync(
            configure: m =>
            {
                m.AddDeadLetterObserver<ThrowingObserver>();
                m.AddDeadLetterObserver<BlockingObserver>();
                m.AddDeadLetterObserver<LastObserver>();
            },
            services: s => s.AddSingleton(log));
        fx.Script.Behavior = (_, _) => throw new TimeoutException("transient");

        var delivery = fx.Deliver(new OrderCreated("o-1", 1m));
        await log.BlockingEntered.Task.WaitAsync(TestAsync.SafetyTimeout);
        Assert.False(delivery.IsCompleted);

        fx.Time.Advance(TimeSpan.FromSeconds(5));
        var outcome = await delivery.WaitAsync(TestAsync.SafetyTimeout);

        Assert.Equal(DeliveryDisposition.DeadLettered, outcome.Disposition);
        Assert.IsType<TimeoutException>(outcome.Exception);
        Assert.Equal(new[] { "throwing", "blocking", "last" }, log.Order.ToArray());
        Assert.True(log.BlockingToken.IsCancellationRequested);
        Assert.Single(fx.Host.Services.GetRequiredService<LastObserver>().Contexts);

        // The recording observer registered first by the fixture also ran.
        Assert.Single(fx.Observer.Contexts);

        var failures = fx.LogsWithId(2104);
        Assert.Equal(2, failures.Count);
        Assert.Contains(failures, f => f.Message.Contains("timedOut=False", StringComparison.OrdinalIgnoreCase) && f.Message.Contains(typeof(InvalidOperationException).FullName!, StringComparison.Ordinal));
        Assert.Contains(failures, f => f.Message.Contains("timedOut=True", StringComparison.OrdinalIgnoreCase));
        Assert.All(failures, f => Assert.DoesNotContain(Sentinel, f.Message, StringComparison.Ordinal));
    }

    [Fact]
    public async Task Observer_ContextHasNoExceptionMessage()
    {
        await using var fx = await ReliabilityFixture.StartAsync();
        fx.Script.Behavior = (_, _) => throw new TimeoutException("failure " + Sentinel);

        await fx.Deliver(new OrderCreated(Sentinel, 1m));

        var context = Assert.Single(fx.Observer.Contexts);
        Assert.Equal(typeof(TimeoutException).FullName, context.ExceptionType);
        Assert.Equal("scripted", context.TransportName);
        Assert.Equal(ReliabilityFixture.Endpoint, context.EndpointName);
        Assert.Equal(new MessageContractId("orders.created", 1), context.Contract);
        Assert.DoesNotContain(Sentinel, context.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task Observer_RecordExceptionTypeFalse_ExceptionTypeNull()
    {
        await using var fx = await ReliabilityFixture.StartAsync(configure: m => m.DeadLetter.RecordExceptionType = false);
        fx.Script.Behavior = (_, _) => throw new TimeoutException("transient");

        await fx.Deliver(new OrderCreated("o-1", 1m));

        Assert.Null(Assert.Single(fx.Observer.Contexts).ExceptionType);
    }

    [Fact]
    public async Task Observer_NotCalledOnSuccess()
    {
        await using var fx = await ReliabilityFixture.StartAsync();

        var outcome = await fx.Deliver(new OrderCreated("o-1", 1m));

        Assert.Equal(DeliveryDisposition.Acked, outcome.Disposition);
        Assert.Empty(fx.Observer.Contexts);
    }
}
