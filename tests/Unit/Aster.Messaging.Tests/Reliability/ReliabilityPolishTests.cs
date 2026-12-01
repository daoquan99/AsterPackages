using System.Diagnostics;
using Aster.Messaging.Tests.Telemetry;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Aster.Messaging.Tests.Reliability;

/// <summary>
/// Security review polish round 1 (P2 fixes) for the w1-runtime lane.
/// </summary>
[Collection(ActivityTestGroup.Name)]
public sealed class ReliabilityPolishTests
{
    private static Task FailAlways(ConsumeContext context, int call) => throw new TimeoutException("transient failure");

    private sealed class FixedRetryPolicy(TimeSpan delay) : IRetryPolicy
    {
        public TimeSpan? GetRetryDelay(int failedAttempt, Exception exception) => delay;
    }

    private sealed class OrdersConsumer : IConsumer<OrderCreated>
    {
        public Task Consume(ConsumeContext<OrderCreated> context) => Task.CompletedTask;
    }

    // P2-1 + P2-2: TimeSpan.MaxValue must neither overflow the budget check nor be honoured; it falls through to redelivery.
    [Fact]
    public async Task CustomRetryPolicy_MaxValueDelay_NoOverflow_FallsThroughToRedelivery()
    {
        await using var fx = await ReliabilityFixture.StartAsync(configure: m =>
        {
            m.UseRetryPolicy(new FixedRetryPolicy(TimeSpan.MaxValue));
            m.DefaultRedelivery.Intervals.Add(TimeSpan.FromSeconds(2));
        });
        fx.Script.Behavior = FailAlways;

        var outcome = await fx.Deliver(new OrderCreated("o-1", 1m));

        Assert.Equal(DeliveryDisposition.Acked, outcome.Disposition);
        Assert.Equal(1, fx.Script.CallCount);
        Assert.Empty(fx.Armed.Delays);
        Assert.Equal(TimeSpan.FromSeconds(2), Assert.Single(fx.Scripted.Scheduled).Delay);
        Assert.Single(fx.LogsWithId(2107));
    }

    // P2-2: custom delays above the 30 s immediate-retry ceiling stop immediate retries (step 7/8) and are logged.
    [Fact]
    public async Task CustomRetryPolicy_DelayAbove30Seconds_StopsRetrying_Logged2107()
    {
        await using var fx = await ReliabilityFixture.StartAsync(
            configure: m => m.UseRetryPolicy(new FixedRetryPolicy(TimeSpan.FromSeconds(30) + TimeSpan.FromTicks(1))));
        fx.Script.Behavior = FailAlways;

        var outcome = await fx.Deliver(new OrderCreated("o-1", 1m));

        Assert.Equal(DeliveryDisposition.DeadLettered, outcome.Disposition);
        Assert.Equal(1, fx.Script.CallCount);
        Assert.Empty(fx.Armed.Delays);
        Assert.Single(fx.LogsWithId(2107));
        Assert.Equal(DeadLetterReason.RetriesExhausted, Assert.Single(fx.Observer.Contexts).Reason);
    }

    [Fact]
    public async Task CustomRetryPolicy_DelayExactly30Seconds_Honoured()
    {
        await using var fx = await ReliabilityFixture.StartAsync(
            configure: m => m.UseRetryPolicy(new FixedRetryPolicy(TimeSpan.FromSeconds(30))));
        fx.Script.Behavior = (_, call) => call == 1 ? throw new TimeoutException("transient") : Task.CompletedTask;

        var delivery = fx.Deliver(new OrderCreated("o-1", 1m));
        await fx.Armed.WaitAsync();
        fx.Time.Advance(TimeSpan.FromSeconds(30));

        Assert.Equal(DeliveryDisposition.Acked, (await delivery.WaitAsync(TestAsync.SafetyTimeout)).Disposition);
        Assert.Empty(fx.LogsWithId(2107));
    }

    // P2-3: an ExponentialBackoffRetryPolicy instance gets the same static MaxRetryBudget validation as options.
    [Fact]
    public void RetryBudget_StaticExceeded_ViaPolicyInstance_ConfigError()
    {
        static ExponentialBackoffRetryPolicy Heavy() => new(new RetryPolicyOptions
        {
            MaxAttempts = 10,
            AttemptTimeout = TimeSpan.FromMinutes(10),
        });

        var endpointLevel = Assert.Throws<MessagingConfigurationException>(() => new ServiceCollection().AddAsterMessaging(m =>
        {
            m.MaxRetryBudget = TimeSpan.FromMinutes(25);
            m.AddTransport<FakeTransport>("fake");
            m.AddConsumer<OrdersConsumer>();
            m.ConfigureEndpoint<OrdersConsumer>(e =>
            {
                e.Name = "orders";
                e.RetryPolicy = Heavy();
            });
        }));
        Assert.Contains(endpointLevel.Errors, e => e.Contains("Endpoint 'orders' RetryPolicy", StringComparison.Ordinal) && e.Contains("exceeds MaxRetryBudget", StringComparison.Ordinal));

        var builderLevel = Assert.Throws<MessagingConfigurationException>(() => new ServiceCollection().AddAsterMessaging(m =>
        {
            m.MaxRetryBudget = TimeSpan.FromMinutes(25);
            m.AddTransport<FakeTransport>("fake");
            m.AddConsumer<OrdersConsumer>();
            m.UseRetryPolicy(Heavy());
        }));
        Assert.Contains(builderLevel.Errors, e => e.Contains("UseRetryPolicy", StringComparison.Ordinal) && e.Contains("exceeds MaxRetryBudget", StringComparison.Ordinal));
    }

    // P2-3: at runtime the next attempt's AttemptTimeout counts against the remaining budget.
    [Fact]
    public async Task RetryBudget_Runtime_IncludesNextAttemptTimeout()
    {
        var gates = new[] { TestAsync.NewTcs(), TestAsync.NewTcs(), TestAsync.NewTcs() };
        var entered = new[] { TestAsync.NewTcs(), TestAsync.NewTcs(), TestAsync.NewTcs() };
        await using var fx = await ReliabilityFixture.StartAsync(endpoint: e => e.Retry = new RetryPolicyOptions
        {
            MaxAttempts = 3,
            InitialDelay = TimeSpan.Zero,
            MaxDelay = TimeSpan.Zero,
            AttemptTimeout = TimeSpan.FromMinutes(5),
        });
        fx.Script.Behavior = async (_, call) =>
        {
            // Ignores its cancellation token: the attempt overruns its timeout until the test releases it.
            entered[call - 1].TrySetResult();
            await gates[call - 1].Task;
            throw new TimeoutException("transient");
        };

        var delivery = fx.Deliver(new OrderCreated("o-1", 1m));

        // Attempt 1 ends at t=7 min: 7 + 0 + 5 <= 15 -> retry.
        await entered[0].Task.WaitAsync(TestAsync.SafetyTimeout);
        fx.Time.Advance(TimeSpan.FromMinutes(7));
        gates[0].TrySetResult();

        // Attempt 2 ends at t=14 min: 14 + 0 + 5 > 15 -> stop (without the timeout term it would retry).
        await entered[1].Task.WaitAsync(TestAsync.SafetyTimeout);
        fx.Time.Advance(TimeSpan.FromMinutes(7));
        gates[1].TrySetResult();

        var outcome = await delivery.WaitAsync(TestAsync.SafetyTimeout);
        Assert.Equal(DeliveryDisposition.DeadLettered, outcome.Disposition);
        Assert.Equal(2, fx.Script.CallCount);
        Assert.Single(fx.LogsWithId(2108));
    }

    // P2-4: redelivery keeps the original failure visible (type only).
    [Fact]
    public async Task Redelivery_Scheduled_LogIncludesOriginalExceptionType_MetricErrorType()
    {
        await using var fx = await ReliabilityFixture.StartAsync(configure: m => m.DefaultRedelivery.Intervals.Add(TimeSpan.FromSeconds(2)));
        using var capture = new TelemetryCapture(fx.Runtime);
        fx.Script.Behavior = (_, _) => throw new TimeoutException("detail must not leak");

        await fx.Deliver(new OrderCreated("o-1", 1m));

        var log = Assert.Single(fx.LogsWithId(2105));
        Assert.Contains(typeof(TimeoutException).FullName!, log.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("must not leak", log.Message, StringComparison.Ordinal);
        var redelivery = Assert.Single(capture.Instrument("aster.messaging.redeliveries"));
        Assert.Equal(typeof(TimeoutException).FullName, TelemetryCapture.Tag(redelivery, "error.type"));
    }

    [Fact]
    public async Task Redelivery_ScheduleFails_ConsumerFaultLoggedBeforeScheduleFailure()
    {
        await using var fx = await ReliabilityFixture.StartAsync(configure: m => m.DefaultRedelivery.Intervals.Add(TimeSpan.FromSeconds(2)));
        fx.Script.Behavior = FailAlways;
        fx.Scripted.ScheduleBehavior = (_, _, _, _) => throw new InvalidOperationException("broker down");

        await fx.Deliver(new OrderCreated("o-1", 1m));

        var ids = fx.Logs.Records.Select(r => r.EventId.Id).Where(id => id is 2002 or 2106).ToArray();
        Assert.Equal(new[] { 2002, 2106 }, ids);
        Assert.Contains(typeof(TimeoutException).FullName!, fx.LogsWithId(2002).Single().Message, StringComparison.Ordinal);
    }

    // P2-5: once the stop token is cancelled the runtime abandons instead of dead-lettering.
    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task StopRequested_BeforeDeadLetter_Abandons_NoObserver(bool permanent)
    {
        await using var fx = await ReliabilityFixture.StartAsync();
        fx.Script.Behavior = (_, _) =>
        {
            fx.Transport.CancelInFlight();
            throw permanent ? new ArgumentException("bad") : new TimeoutException("transient");
        };

        var outcome = await fx.Deliver(new OrderCreated("o-1", 1m));

        Assert.Equal(DeliveryDisposition.Abandoned, outcome.Disposition);
        Assert.Empty(fx.Observer.Contexts);
    }

    internal sealed class StopGate
    {
        public TaskCompletionSource Entered { get; } = TestAsync.NewTcs();
    }

    internal sealed class BlockingUntilStopObserver(StopGate gate) : IDeadLetterObserver
    {
        public async Task OnDeadLettering(DeadLetterContext context, CancellationToken cancellationToken)
        {
            gate.Entered.TrySetResult();
            await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
        }
    }

    [Fact]
    public async Task StopRequested_WhileObserverRuns_Abandons()
    {
        var gate = new StopGate();
        await using var fx = await ReliabilityFixture.StartAsync(
            configure: m => m.AddDeadLetterObserver<BlockingUntilStopObserver>(),
            services: s => s.AddSingleton(gate));
        fx.Script.Behavior = FailAlways;

        var delivery = fx.Deliver(new OrderCreated("o-1", 1m));
        await gate.Entered.Task.WaitAsync(TestAsync.SafetyTimeout);
        fx.Transport.CancelInFlight();

        Assert.Equal(DeliveryDisposition.Abandoned, (await delivery.WaitAsync(TestAsync.SafetyTimeout)).Disposition);
        Assert.Empty(fx.LogsWithId(2104));
    }

    // NIT-3: a missing or invalid traceparent yields a root process span even when an ambient activity exists.
    [Theory]
    [InlineData(null)]
    [InlineData("not-a-valid-traceparent")]
    public async Task Process_NoValidTraceParent_AmbientActivity_StillRoot(string? traceParent)
    {
        await using var fx = await ReliabilityFixture.StartAsync();
        using var capture = new TelemetryCapture(fx.Runtime);
        var envelope = fx.Envelope(new OrderCreated("o-1", 1m)) with { TraceParent = traceParent };
        Activity? seenByConsumer = null;
        fx.Script.Behavior = (_, _) =>
        {
            seenByConsumer = Activity.Current;
            return Task.CompletedTask;
        };

        using var ambient = new Activity("transport-worker").SetIdFormat(ActivityIdFormat.W3C).Start();
        await fx.Transport.Deliver(ReliabilityFixture.Endpoint, envelope);

        var process = Assert.Single(capture.ByKind(ActivityKind.Consumer));
        Assert.Null(process.ParentId);
        Assert.Equal(default, process.ParentSpanId);
        Assert.NotEqual(ambient.TraceId, process.TraceId);
        Assert.Same(process, seenByConsumer);
        Assert.Same(ambient, Activity.Current);
    }
}
