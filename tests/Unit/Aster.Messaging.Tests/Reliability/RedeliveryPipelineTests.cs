using Aster.Messaging.Transport;

namespace Aster.Messaging.Tests.Reliability;

public sealed class RedeliveryPipelineTests
{
    private static Action<AsterMessagingBuilder> Intervals(params int[] seconds) => m =>
    {
        foreach (var s in seconds)
        {
            m.DefaultRedelivery.Intervals.Add(TimeSpan.FromSeconds(s));
        }
    };

    private static Task FailAlways(ConsumeContext context, int call) => throw new TimeoutException("transient failure");

    private sealed class OffGridRedeliveryPolicy : IRedeliveryPolicy
    {
        public IReadOnlyList<TimeSpan> Intervals { get; } = [TimeSpan.FromSeconds(1)];

        public TimeSpan? GetRedeliveryDelay(int redeliveryCount, Exception exception) => TimeSpan.FromSeconds(3);
    }

    private sealed class ThrowingRedeliveryPolicy : IRedeliveryPolicy
    {
        public IReadOnlyList<TimeSpan> Intervals { get; } = [TimeSpan.FromSeconds(1)];

        public TimeSpan? GetRedeliveryDelay(int redeliveryCount, Exception exception) => throw new InvalidOperationException("policy-bug");
    }

    private sealed class AlwaysFirstIntervalPolicy : IRedeliveryPolicy
    {
        public IReadOnlyList<TimeSpan> Intervals { get; } = [TimeSpan.FromSeconds(1)];

        public TimeSpan? GetRedeliveryDelay(int redeliveryCount, Exception exception) => TimeSpan.FromSeconds(1);
    }

    [Fact]
    public async Task Redelivery_AfterRetriesExhausted_ScheduledWithNextCount_OriginalAcked()
    {
        await using var fx = await ReliabilityFixture.StartAsync(
            configure: Intervals(2, 5),
            endpoint: e => e.Retry = new RetryPolicyOptions { MaxAttempts = 2, InitialDelay = TimeSpan.Zero, MaxDelay = TimeSpan.Zero });
        fx.Script.Behavior = FailAlways;
        var envelope = fx.Envelope(new OrderCreated("o-1", 1m));

        var outcome = await fx.Transport.Deliver(ReliabilityFixture.Endpoint, envelope);

        Assert.Equal(DeliveryDisposition.Acked, outcome.Disposition);
        Assert.Equal(2, fx.Script.CallCount);
        var scheduled = Assert.Single(fx.Scripted.Scheduled);
        Assert.Equal(TimeSpan.FromSeconds(2), scheduled.Delay);
        Assert.Equal(1, scheduled.RedeliveryCount);
        Assert.Same(envelope, scheduled.Message.Envelope);
        Assert.Empty(fx.Observer.Contexts);
        Assert.Single(fx.LogsWithId(2105));
        Assert.Empty(fx.LogsWithId(2002));
    }

    [Fact]
    public async Task Redelivery_RedeliveryCountIncrements_ThenExhausted_DeadLettered_ReasonRetriesExhausted()
    {
        await using var fx = await ReliabilityFixture.StartAsync(configure: Intervals(2, 5));
        fx.Script.Behavior = FailAlways;
        var envelope = fx.Envelope(new OrderCreated("o-1", 1m));

        var first = await fx.Transport.Deliver(ReliabilityFixture.Endpoint, envelope, redeliveryCount: 0);
        var second = await fx.Transport.Deliver(ReliabilityFixture.Endpoint, envelope, redeliveryCount: 1);
        var third = await fx.Transport.Deliver(ReliabilityFixture.Endpoint, envelope, redeliveryCount: 2);

        Assert.Equal(DeliveryDisposition.Acked, first.Disposition);
        Assert.Equal(DeliveryDisposition.Acked, second.Disposition);
        Assert.Equal(DeliveryDisposition.DeadLettered, third.Disposition);
        Assert.IsType<TimeoutException>(third.Exception);

        Assert.Equal(
            new[] { (TimeSpan.FromSeconds(2), 1), (TimeSpan.FromSeconds(5), 2) },
            fx.Scripted.Scheduled.Select(s => (s.Delay, s.RedeliveryCount)).ToArray());
        Assert.Equal(new[] { 0, 1, 2 }, fx.Script.Calls.Select(c => c.Delivery.RedeliveryCount).ToArray());
        Assert.All(fx.Script.Calls, c => Assert.Equal(envelope.MessageId, c.MessageId));

        var context = Assert.Single(fx.Observer.Contexts);
        Assert.Equal(DeadLetterReason.RetriesExhausted, context.Reason);
        Assert.Equal(2, context.RedeliveryCount);
        Assert.Equal(1, context.Attempts);
    }

    [Fact]
    public async Task Redelivery_SchedulerThrows_DeadLettered_RedeliveryFailed()
    {
        await using var fx = await ReliabilityFixture.StartAsync(configure: Intervals(2));
        fx.Script.Behavior = FailAlways;
        fx.Scripted.ScheduleBehavior = (_, _, _, _) => throw new InvalidOperationException("broker said no: secret-detail");

        var outcome = await fx.Deliver(new OrderCreated("o-1", 1m));

        Assert.Equal(DeliveryDisposition.DeadLettered, outcome.Disposition);
        Assert.Equal("consumer-faulted", outcome.Reason);
        var thrown = Assert.IsType<MessagingException>(outcome.Exception);
        Assert.Equal("Delayed redelivery could not be scheduled.", thrown.Message);
        Assert.Null(thrown.InnerException);
        Assert.Empty(fx.Scripted.Scheduled);

        var context = Assert.Single(fx.Observer.Contexts);
        Assert.Equal(DeadLetterReason.RedeliveryFailed, context.Reason);
        Assert.Equal(typeof(TimeoutException).FullName, context.ExceptionType);
        var log = Assert.Single(fx.LogsWithId(2106));
        Assert.Contains(typeof(InvalidOperationException).FullName!, log.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("secret-detail", log.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Redelivery_PolicyReturnsDelayNotInIntervals_TreatedAsNull_LoggedError()
    {
        await using var fx = await ReliabilityFixture.StartAsync(configure: m => m.UseRedeliveryPolicy(new OffGridRedeliveryPolicy()));
        fx.Script.Behavior = FailAlways;

        var outcome = await fx.Deliver(new OrderCreated("o-1", 1m));

        Assert.Equal(DeliveryDisposition.DeadLettered, outcome.Disposition);
        Assert.Empty(fx.Scripted.Scheduled);
        var log = Assert.Single(fx.LogsWithId(2103));
        Assert.Equal(Microsoft.Extensions.Logging.LogLevel.Error, log.Level);
        Assert.Equal(DeadLetterReason.RetriesExhausted, Assert.Single(fx.Observer.Contexts).Reason);
    }

    [Fact]
    public async Task Redelivery_PolicyThrows_DeadLettered_Logged()
    {
        await using var fx = await ReliabilityFixture.StartAsync(configure: m => m.UseRedeliveryPolicy(new ThrowingRedeliveryPolicy()));
        fx.Script.Behavior = FailAlways;

        var outcome = await fx.Deliver(new OrderCreated("o-1", 1m));

        Assert.Equal(DeliveryDisposition.DeadLettered, outcome.Disposition);
        Assert.Empty(fx.Scripted.Scheduled);
        Assert.DoesNotContain("policy-bug", Assert.Single(fx.LogsWithId(2109)).Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Redelivery_TransportCountAtLimit_NotScheduled()
    {
        await using var fx = await ReliabilityFixture.StartAsync(configure: m => m.UseRedeliveryPolicy(new AlwaysFirstIntervalPolicy()));
        fx.Script.Behavior = FailAlways;

        var atLimit = await fx.Deliver(new OrderCreated("o-1", 1m), redeliveryCount: 1_000);
        var belowLimit = await fx.Deliver(new OrderCreated("o-2", 1m), redeliveryCount: 999);

        Assert.Equal(DeliveryDisposition.DeadLettered, atLimit.Disposition);
        Assert.Equal(DeliveryDisposition.Acked, belowLimit.Disposition);
        Assert.Equal(1_000, Assert.Single(fx.Scripted.Scheduled).RedeliveryCount);
    }

    [Fact]
    public async Task Stop_DuringScheduleRedelivery_Abandons_NotDeadLettered()
    {
        await using var fx = await ReliabilityFixture.StartAsync(configure: Intervals(2));
        fx.Script.Behavior = FailAlways;
        var entered = TestAsync.NewTcs();
        fx.Scripted.ScheduleBehavior = async (_, _, _, ct) =>
        {
            entered.TrySetResult();
            await Task.Delay(Timeout.InfiniteTimeSpan, ct);
        };

        var delivery = fx.Deliver(new OrderCreated("o-1", 1m));
        await entered.Task.WaitAsync(TestAsync.SafetyTimeout);
        fx.Transport.CancelInFlight();

        var outcome = await delivery.WaitAsync(TestAsync.SafetyTimeout);
        Assert.Equal(DeliveryDisposition.Abandoned, outcome.Disposition);
        Assert.Empty(fx.Observer.Contexts);
        Assert.Empty(fx.LogsWithId(2106));
    }

    [Fact]
    public async Task Redelivery_EndpointOptionsOverrideDefault()
    {
        await using var fx = await ReliabilityFixture.StartAsync(
            configure: Intervals(2),
            endpoint: e =>
            {
                e.Redelivery = new RedeliveryPolicyOptions();
                e.Redelivery.Intervals.Add(TimeSpan.FromSeconds(9));
            });
        fx.Script.Behavior = FailAlways;

        await fx.Deliver(new OrderCreated("o-1", 1m));

        Assert.Equal(TimeSpan.FromSeconds(9), Assert.Single(fx.Scripted.Scheduled).Delay);
        Assert.Equal(new[] { TimeSpan.FromSeconds(9) }, Assert.Single(fx.Transport.Provisioned).RedeliveryIntervals);
    }

    [Fact]
    public async Task Redelivery_OnTransportWithoutCapability_FailsAtStart()
    {
        // Implements ITransportRedeliveryScheduler but advertises DelayedRedelivery=false.
        PlainScriptedTransport? created = null;
        await using var noFlag = await ReliabilityFixture.StartAsync(
            configure: Intervals(2),
            start: false,
            configureTransport: t =>
            {
                created = t;
                t.MutableCapabilities = t.MutableCapabilities with { DelayedRedelivery = false };
            });
        var flagError = await Assert.ThrowsAsync<UnsupportedTransportCapabilityException>(() => noFlag.Host.StartAsync());
        Assert.Contains("delayed redelivery", flagError.Message, StringComparison.Ordinal);
        Assert.Empty(created!.Provisioned);

        // Advertises DelayedRedelivery=true but does not implement ITransportRedeliveryScheduler.
        await using var noScheduler = await ReliabilityFixture.StartAsync(configure: Intervals(2), plainTransport: true, start: false);
        var schedulerError = await Assert.ThrowsAsync<UnsupportedTransportCapabilityException>(() => noScheduler.Host.StartAsync());
        Assert.Contains("delayed redelivery", schedulerError.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task NoRedeliveryConfigured_TransportWithoutCapability_StartsNormally()
    {
        await using var fx = await ReliabilityFixture.StartAsync(
            plainTransport: true,
            configureTransport: t => t.MutableCapabilities = t.MutableCapabilities with { DelayedRedelivery = false });

        Assert.True(fx.Runtime.IsStarted);
        Assert.Empty(Assert.Single(fx.Transport.Provisioned).RedeliveryIntervals);
    }
}
