using Aster.Messaging.Transport;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;

namespace Aster.Messaging.Tests.Reliability;

public sealed class ConsumeRetryPipelineTests
{
    private static Action<EndpointConfigurator> Retry(int maxAttempts, TimeSpan? delay = null, TimeSpan? attemptTimeout = null) => e =>
        e.Retry = new RetryPolicyOptions
        {
            MaxAttempts = maxAttempts,
            InitialDelay = delay ?? TimeSpan.Zero,
            MaxDelay = delay ?? TimeSpan.Zero,
            JitterFactor = 0,
            AttemptTimeout = attemptTimeout,
        };

    private static Task FailAlways(ConsumeContext context, int call) => throw new TimeoutException("transient failure");

    private sealed class DelegateRetryPolicy(Func<int, Exception, TimeSpan?> next) : IRetryPolicy
    {
        public TimeSpan? GetRetryDelay(int failedAttempt, Exception exception) => next(failedAttempt, exception);
    }

    private sealed class DelegateClassifier(Func<Exception, ErrorDisposition> classify) : IErrorClassifier
    {
        public ErrorDisposition Classify(Exception exception) => classify(exception);
    }

    [Fact]
    public async Task NoRetryConfigured_BehaviorUnchanged_DeadLetterOnFirstFailure()
    {
        await using var fx = await ReliabilityFixture.StartAsync();
        fx.Script.Behavior = FailAlways;

        var outcome = await fx.Deliver(new OrderCreated("o-1", 1m));

        Assert.Equal(DeliveryDisposition.DeadLettered, outcome.Disposition);
        Assert.Equal("consumer-faulted", outcome.Reason);
        Assert.IsType<TimeoutException>(outcome.Exception);
        Assert.Equal(1, fx.Script.CallCount);
        Assert.Empty(fx.Armed.Delays);
        Assert.Empty(fx.Scripted.Scheduled);
        Assert.Single(fx.LogsWithId(2002));
        Assert.Empty(fx.LogsWithId(2102));

        var context = Assert.Single(fx.Observer.Contexts);
        Assert.Equal(DeadLetterReason.RetriesExhausted, context.Reason);
        Assert.Equal(1, context.Attempts);
    }

    private sealed class FailingInMemoryConsumer(AttemptScript script) : IConsumer<OrderCreated>, IConsumer<SentinelPing>
    {
        public Task Consume(ConsumeContext<OrderCreated> context)
        {
            script.Calls.Enqueue((context.Delivery, context.Envelope.MessageId, context.Message, Guid.Empty));
            throw new TimeoutException("transient");
        }

        public Task Consume(ConsumeContext<SentinelPing> context)
        {
            script.Behavior?.Invoke(context, 0);
            return Task.CompletedTask;
        }
    }

    [Fact]
    public async Task NoRetryConfigured_InMemory_DeadLetterOnFirstFailure_SingleAttempt()
    {
        var script = new AttemptScript();
        var sentinel = TestAsync.NewTcs();
        script.Behavior = (_, _) =>
        {
            sentinel.TrySetResult();
            return Task.CompletedTask;
        };
        InMemoryTransport? transport = null;
        using var host = HostFactory.CreateHost(
            m =>
            {
                m.AddTransport<InMemoryTransport>("mem", t => transport = t);
                m.AddConsumer<FailingInMemoryConsumer>();
                m.ConfigureEndpoint<FailingInMemoryConsumer>(e =>
                {
                    e.Name = "orders-mem";
                    e.ConcurrentMessageLimit = 1;
                });
            },
            s => s.AddSingleton(script));
        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await publisher.Publish(new OrderCreated("o-1", 1m));
        await publisher.Publish(new SentinelPing("s-1"));
        await sentinel.Task.WaitAsync(TestAsync.SafetyTimeout);

        var deadLetter = Assert.Single(transport!.GetDeadLetters("orders-mem"));
        Assert.Equal("consumer-faulted", deadLetter.Reason);
        Assert.Single(script.Calls);
        await host.StopAsync();
    }

    [Fact]
    public async Task Transient_RetriedUpToMaxAttempts_ThenDeadLettered()
    {
        await using var fx = await ReliabilityFixture.StartAsync(endpoint: Retry(3));
        fx.Script.Behavior = FailAlways;

        var outcome = await fx.Deliver(new OrderCreated("o-1", 1m));

        Assert.Equal(DeliveryDisposition.DeadLettered, outcome.Disposition);
        Assert.Equal("consumer-faulted", outcome.Reason);
        Assert.IsType<TimeoutException>(outcome.Exception);
        Assert.Equal(3, fx.Script.CallCount);
        Assert.Equal(new[] { 1, 2, 3 }, fx.Script.Calls.Select(c => c.Delivery.Attempt));
        Assert.Equal(2, fx.LogsWithId(2102).Count);
        Assert.All(fx.LogsWithId(2102), r => Assert.Equal(LogLevel.Warning, r.Level));
        Assert.All(fx.LogsWithId(2102), r => Assert.DoesNotContain("transient failure", r.Message, StringComparison.Ordinal));
        Assert.Single(fx.LogsWithId(2002));

        var context = Assert.Single(fx.Observer.Contexts);
        Assert.Equal(DeadLetterReason.RetriesExhausted, context.Reason);
        Assert.Equal(3, context.Attempts);
        Assert.Equal(typeof(TimeoutException).FullName, context.ExceptionType);
    }

    [Fact]
    public async Task Transient_SucceedsOnRetry_Acked_NoObserver()
    {
        await using var fx = await ReliabilityFixture.StartAsync(endpoint: Retry(3));
        fx.Script.Behavior = (_, call) => call < 2 ? throw new TimeoutException("transient") : Task.CompletedTask;

        var outcome = await fx.Deliver(new OrderCreated("o-1", 1m));

        Assert.Equal(DeliveryDisposition.Acked, outcome.Disposition);
        Assert.Equal(2, fx.Script.CallCount);
        Assert.Empty(fx.Observer.Contexts);
        Assert.Empty(fx.LogsWithId(2002));
    }

    [Fact]
    public async Task Retry_DefaultRetryFromBuilder_AppliesToEndpoint()
    {
        await using var fx = await ReliabilityFixture.StartAsync(configure: m =>
        {
            m.DefaultRetry.MaxAttempts = 2;
            m.DefaultRetry.InitialDelay = TimeSpan.Zero;
            m.DefaultRetry.MaxDelay = TimeSpan.Zero;
        });
        fx.Script.Behavior = FailAlways;

        await fx.Deliver(new OrderCreated("o-1", 1m));

        Assert.Equal(2, fx.Script.CallCount);
    }

    [Fact]
    public async Task Retry_EachAttemptNewScope()
    {
        await using var fx = await ReliabilityFixture.StartAsync(endpoint: Retry(3));
        fx.Script.Behavior = FailAlways;

        await fx.Deliver(new OrderCreated("o-1", 1m));

        var scopeIds = fx.Script.Calls.Select(c => c.ScopeId).ToArray();
        Assert.Equal(3, scopeIds.Length);
        Assert.Equal(3, scopeIds.Distinct().Count());
    }

    [Fact]
    public async Task Retry_DelayHonoured_ViaFakeTime()
    {
        var delay = TimeSpan.FromMilliseconds(200);
        TimerRecordingTimeProvider? timers = null;
        await using var fx = await ReliabilityFixture.StartAsync(
            endpoint: Retry(2, delay: delay),
            wrapTime: fake => timers = new TimerRecordingTimeProvider(fake, delay));
        var secondAttempt = TestAsync.NewTcs();
        fx.Script.Behavior = (_, call) =>
        {
            if (call == 1)
            {
                throw new TimeoutException("transient");
            }

            secondAttempt.TrySetResult();
            return Task.CompletedTask;
        };

        var delivery = fx.Deliver(new OrderCreated("o-1", 1m));
        await fx.Armed.WaitAsync();

        Assert.Equal(TimeSpan.FromMilliseconds(200), Assert.Single(fx.Armed.Delays));
        Assert.Equal(1, fx.Script.CallCount);

        // Deterministic oracle: exactly one timer with the policy delay was armed on the runtime TimeProvider, and FakeTimeProvider
        // runs due callbacks inline inside Advance, so "not fired" right after Advance(delay - 1 ms) is a synchronous fact.
        Assert.NotNull(timers);
        Assert.Equal(1, timers.CreatedCount);
        fx.Time.Advance(delay - TimeSpan.FromMilliseconds(1));
        Assert.False(timers.Fired.Task.IsCompleted);
        Assert.Equal(1, fx.Script.CallCount);
        Assert.False(secondAttempt.Task.IsCompleted);

        fx.Time.Advance(TimeSpan.FromMilliseconds(1));
        Assert.True(timers.Fired.Task.IsCompleted);
        await secondAttempt.Task.WaitAsync(TestAsync.SafetyTimeout);

        var outcome = await delivery.WaitAsync(TestAsync.SafetyTimeout);
        Assert.Equal(DeliveryDisposition.Acked, outcome.Disposition);
        Assert.Equal(2, fx.Script.CallCount);
    }

    [Fact]
    public async Task Permanent_NotRetried()
    {
        await using var fx = await ReliabilityFixture.StartAsync(endpoint: Retry(3));
        fx.Script.Behavior = (_, _) => throw new ArgumentException("bad");

        var outcome = await fx.Deliver(new OrderCreated("o-1", 1m));

        Assert.Equal(DeliveryDisposition.DeadLettered, outcome.Disposition);
        Assert.Equal("consumer-faulted", outcome.Reason);
        Assert.IsType<ArgumentException>(outcome.Exception);
        Assert.Equal(1, fx.Script.CallCount);
        Assert.Empty(fx.Armed.Delays);
        Assert.Equal(DeadLetterReason.PermanentFailure, Assert.Single(fx.Observer.Contexts).Reason);
    }

    [Fact]
    public async Task Permanent_NotRedelivered()
    {
        await using var fx = await ReliabilityFixture.StartAsync(configure: m => m.DefaultRedelivery.Intervals.Add(TimeSpan.FromSeconds(2)));
        fx.Script.Behavior = (_, _) => throw new FormatException("bad");

        var outcome = await fx.Deliver(new OrderCreated("o-1", 1m));

        Assert.Equal(DeliveryDisposition.DeadLettered, outcome.Disposition);
        Assert.Empty(fx.Scripted.Scheduled);
        Assert.Equal(DeadLetterReason.PermanentFailure, Assert.Single(fx.Observer.Contexts).Reason);
    }

    [Fact]
    public async Task Rejected_NotRetried_NotRedelivered()
    {
        await using var fx = await ReliabilityFixture.StartAsync(
            configure: m => m.DefaultRedelivery.Intervals.Add(TimeSpan.FromSeconds(2)),
            endpoint: Retry(3));
        var forged = fx.Envelope(new OrderCreated("o-1", 1m)) with { MessageType = "orders.forged" };

        var outcome = await fx.Transport.Deliver(ReliabilityFixture.Endpoint, forged);

        Assert.Equal(DeliveryDisposition.DeadLettered, outcome.Disposition);
        Assert.Equal("rejected", outcome.Reason);
        Assert.Equal(0, fx.Script.CallCount);
        Assert.Empty(fx.Armed.Delays);
        Assert.Empty(fx.Scripted.Scheduled);

        var context = Assert.Single(fx.Observer.Contexts);
        Assert.Equal(DeadLetterReason.Rejected, context.Reason);
        Assert.Equal(new MessageContractId("orders.forged", 1), context.Contract);
        Assert.Equal(typeof(MessageRejectedException).FullName, context.ExceptionType);
        Assert.Equal(0, context.Attempts);
    }

    [Fact]
    public async Task Rejected_UndeserializablePayload_NotRetried()
    {
        await using var fx = await ReliabilityFixture.StartAsync(endpoint: Retry(3));
        var broken = fx.Envelope(new OrderCreated("o-1", 1m)) with { Body = "{ not json"u8.ToArray() };

        var outcome = await fx.Transport.Deliver(ReliabilityFixture.Endpoint, broken);

        Assert.Equal("rejected", outcome.Reason);
        Assert.Equal(0, fx.Script.CallCount);
        Assert.Equal(DeadLetterReason.Rejected, Assert.Single(fx.Observer.Contexts).Reason);
    }

    [Fact]
    public async Task StopDuringRetryWait_Abandons_NotDeadLettered()
    {
        await using var fx = await ReliabilityFixture.StartAsync(endpoint: Retry(3, delay: TimeSpan.FromSeconds(1)));
        fx.Script.Behavior = FailAlways;

        var delivery = fx.Deliver(new OrderCreated("o-1", 1m));
        await fx.Armed.WaitAsync();
        fx.Transport.CancelInFlight();

        var outcome = await delivery.WaitAsync(TestAsync.SafetyTimeout);
        Assert.Equal(DeliveryDisposition.Abandoned, outcome.Disposition);
        Assert.Equal(1, fx.Script.CallCount);
        Assert.Empty(fx.Observer.Contexts);
        Assert.Empty(fx.LogsWithId(2002));
    }

    [Fact]
    public async Task ConsumerOperationCanceled_OnStop_Abandons_EvenWithRetries()
    {
        await using var fx = await ReliabilityFixture.StartAsync(endpoint: Retry(3));
        var entered = TestAsync.NewTcs();
        fx.Script.Behavior = async (ctx, _) =>
        {
            entered.TrySetResult();
            await Task.Delay(Timeout.InfiniteTimeSpan, ctx.CancellationToken);
        };

        var delivery = fx.Deliver(new OrderCreated("o-1", 1m));
        await entered.Task.WaitAsync(TestAsync.SafetyTimeout);
        fx.Transport.CancelInFlight();

        var outcome = await delivery.WaitAsync(TestAsync.SafetyTimeout);
        Assert.Equal(DeliveryDisposition.Abandoned, outcome.Disposition);
        Assert.Equal(1, fx.Script.CallCount);
        Assert.Empty(fx.Observer.Contexts);
    }

    [Fact]
    public async Task AttemptTimeout_TreatedTransient_Retried()
    {
        await using var fx = await ReliabilityFixture.StartAsync(endpoint: Retry(2, attemptTimeout: TimeSpan.FromMilliseconds(100)));
        var firstEntered = TestAsync.NewTcs();
        var firstTokenCancelled = false;
        fx.Script.Behavior = async (ctx, call) =>
        {
            if (call == 1)
            {
                firstEntered.TrySetResult();
                try
                {
                    await Task.Delay(Timeout.InfiniteTimeSpan, ctx.CancellationToken);
                }
                finally
                {
                    firstTokenCancelled = ctx.CancellationToken.IsCancellationRequested;
                }
            }
        };

        var delivery = fx.Deliver(new OrderCreated("o-1", 1m));
        await firstEntered.Task.WaitAsync(TestAsync.SafetyTimeout);
        fx.Time.Advance(TimeSpan.FromMilliseconds(100));

        var outcome = await delivery.WaitAsync(TestAsync.SafetyTimeout);
        Assert.Equal(DeliveryDisposition.Acked, outcome.Disposition);
        Assert.Equal(2, fx.Script.CallCount);
        Assert.True(firstTokenCancelled);
        Assert.Contains(fx.LogsWithId(2102), r => r.Message.Contains(typeof(TimeoutException).FullName!, StringComparison.Ordinal));
    }

    [Fact]
    public async Task AttemptTimeout_Exhausted_DeadLetteredAsTimeout()
    {
        await using var fx = await ReliabilityFixture.StartAsync(endpoint: Retry(1, attemptTimeout: TimeSpan.FromMilliseconds(100)));
        var entered = TestAsync.NewTcs();
        fx.Script.Behavior = async (ctx, _) =>
        {
            entered.TrySetResult();
            await Task.Delay(Timeout.InfiniteTimeSpan, ctx.CancellationToken);
        };

        var delivery = fx.Deliver(new OrderCreated("o-1", 1m));
        await entered.Task.WaitAsync(TestAsync.SafetyTimeout);
        fx.Time.Advance(TimeSpan.FromMilliseconds(100));

        var outcome = await delivery.WaitAsync(TestAsync.SafetyTimeout);
        Assert.Equal(DeliveryDisposition.DeadLettered, outcome.Disposition);
        Assert.IsType<TimeoutException>(outcome.Exception);
        Assert.Equal(typeof(TimeoutException).FullName, Assert.Single(fx.Observer.Contexts).ExceptionType);
    }

    [Fact]
    public async Task SimulatedCrash_NotRetried()
    {
        await using var fx = await ReliabilityFixture.StartAsync(endpoint: Retry(3));
        fx.Script.Behavior = (_, _) => throw new SimulatedCrashException();

        var outcome = await fx.Deliver(new OrderCreated("o-1", 1m));

        Assert.Equal(DeliveryDisposition.Crashed, outcome.Disposition);
        Assert.Equal(1, fx.Script.CallCount);
        Assert.Empty(fx.Armed.Delays);
        Assert.Empty(fx.Observer.Contexts);
    }

    [Fact]
    public async Task DeliveryInfo_ExposesAttemptAndRedeliveryCount()
    {
        await using var fx = await ReliabilityFixture.StartAsync(endpoint: Retry(2));
        fx.Script.Behavior = (_, call) => call == 1 ? throw new TimeoutException("transient") : Task.CompletedTask;

        await fx.Deliver(new OrderCreated("o-1", 1m), deliveryCount: 2, redeliveryCount: 3);

        Assert.Equal(
            new[] { new DeliveryInfo(2, 3, 1), new DeliveryInfo(2, 3, 2) },
            fx.Script.Calls.Select(c => c.Delivery).ToArray());
    }

    [Fact]
    public async Task SameMessageIdAcrossAttempts()
    {
        await using var fx = await ReliabilityFixture.StartAsync(endpoint: Retry(3));
        fx.Script.Behavior = FailAlways;
        var envelope = fx.Envelope(new OrderCreated("o-1", 1m));

        await fx.Transport.Deliver(ReliabilityFixture.Endpoint, envelope);

        Assert.All(fx.Script.Calls, c => Assert.Equal(envelope.MessageId, c.MessageId));
        Assert.Equal(envelope.MessageId, Assert.Single(fx.Observer.Contexts).MessageId);
    }

    [Fact]
    public async Task Retry_Attempt2_DeserializesFreshInstance()
    {
        await using var fx = await ReliabilityFixture.StartAsync(endpoint: Retry(2));
        var observedValues = new List<string?>();
        fx.Script.Behavior = (ctx, call) =>
        {
            var message = ((ConsumeContext<MutableOrder>)ctx).Message;
            observedValues.Add(message.Value);
            if (call == 1)
            {
                message.Value = "mutated-by-attempt-1";
                throw new TimeoutException("transient");
            }

            return Task.CompletedTask;
        };

        var outcome = await fx.Deliver(new MutableOrder { Value = "original" });

        Assert.Equal(DeliveryDisposition.Acked, outcome.Disposition);
        Assert.Equal(new[] { "original", "original" }, observedValues);
        var instances = fx.Script.Calls.Select(c => c.Message).ToArray();
        Assert.NotSame(instances[0], instances[1]);
    }

    [Fact]
    public async Task RetryBudget_CustomPolicy_StopsAtBudget_ViaFakeTime()
    {
        await using var fx = await ReliabilityFixture.StartAsync(
            configure: m =>
            {
                m.MaxRetryBudget = TimeSpan.FromMinutes(1);
                m.UseRetryPolicy(new DelegateRetryPolicy((_, _) => TimeSpan.FromSeconds(25)));
            });
        fx.Script.Behavior = FailAlways;

        var delivery = fx.Deliver(new OrderCreated("o-1", 1m));

        // attempt 1 at t=0 s: 0 + 25 <= 60 -> wait.
        await fx.Armed.WaitAsync();
        fx.Time.Advance(TimeSpan.FromSeconds(25));

        // attempt 2 at t=25 s: 25 + 25 <= 60 -> wait.
        await fx.Armed.WaitAsync();
        fx.Time.Advance(TimeSpan.FromSeconds(25));

        // attempt 3 at t=50 s: 50 + 25 > 60 -> stop and dead-letter.
        var outcome = await delivery.WaitAsync(TestAsync.SafetyTimeout);
        Assert.Equal(DeliveryDisposition.DeadLettered, outcome.Disposition);
        Assert.Equal(3, fx.Script.CallCount);
        Assert.Equal(2, fx.Armed.Delays.Count);
        Assert.Single(fx.LogsWithId(2108));
        var context = Assert.Single(fx.Observer.Contexts);
        Assert.Equal(DeadLetterReason.RetriesExhausted, context.Reason);
        Assert.Equal(3, context.Attempts);
    }

    [Fact]
    public async Task CustomRetryPolicy_ZeroDelayForever_HardLimitTenAttempts()
    {
        await using var fx = await ReliabilityFixture.StartAsync(
            configure: m => m.UseRetryPolicy(new DelegateRetryPolicy((_, _) => TimeSpan.Zero)));
        fx.Script.Behavior = FailAlways;

        var outcome = await fx.Deliver(new OrderCreated("o-1", 1m));

        Assert.Equal(DeliveryDisposition.DeadLettered, outcome.Disposition);
        Assert.Equal(10, fx.Script.CallCount);
    }

    [Fact]
    public async Task EndpointRetryPolicy_OverridesBuilderPolicy()
    {
        await using var fx = await ReliabilityFixture.StartAsync(
            configure: m => m.UseRetryPolicy(new DelegateRetryPolicy((_, _) => TimeSpan.Zero)),
            endpoint: e => e.RetryPolicy = new DelegateRetryPolicy((attempt, _) => attempt < 2 ? TimeSpan.Zero : null));
        fx.Script.Behavior = FailAlways;

        await fx.Deliver(new OrderCreated("o-1", 1m));

        Assert.Equal(2, fx.Script.CallCount);
    }

    [Fact]
    public async Task RetryPolicyThrows_StopsRetrying_Logged()
    {
        await using var fx = await ReliabilityFixture.StartAsync(
            configure: m => m.UseRetryPolicy(new DelegateRetryPolicy((_, _) => throw new InvalidOperationException("policy-bug"))));
        fx.Script.Behavior = FailAlways;

        var outcome = await fx.Deliver(new OrderCreated("o-1", 1m));

        Assert.Equal(DeliveryDisposition.DeadLettered, outcome.Disposition);
        Assert.IsType<TimeoutException>(outcome.Exception);
        Assert.Equal(1, fx.Script.CallCount);
        var log = Assert.Single(fx.LogsWithId(2107));
        Assert.DoesNotContain("policy-bug", log.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task RetryPolicyNegativeDelay_TreatedAsStop()
    {
        await using var fx = await ReliabilityFixture.StartAsync(
            configure: m => m.UseRetryPolicy(new DelegateRetryPolicy((_, _) => TimeSpan.FromSeconds(-1))));
        fx.Script.Behavior = FailAlways;

        await fx.Deliver(new OrderCreated("o-1", 1m));

        Assert.Equal(1, fx.Script.CallCount);
    }

    [Fact]
    public async Task DefaultErrorClassifier_ClassifierThrows_TreatedPermanent_Logged()
    {
        await using var fx = await ReliabilityFixture.StartAsync(
            configure: m => m.UseErrorClassifier(new DelegateClassifier(_ => throw new InvalidOperationException("classifier-bug"))),
            endpoint: Retry(3));
        fx.Script.Behavior = FailAlways;

        var outcome = await fx.Deliver(new OrderCreated("o-1", 1m));

        Assert.Equal(DeliveryDisposition.DeadLettered, outcome.Disposition);
        Assert.Equal(1, fx.Script.CallCount);
        var log = Assert.Single(fx.LogsWithId(2101));
        Assert.Equal(LogLevel.Error, log.Level);
        Assert.DoesNotContain("classifier-bug", log.Message, StringComparison.Ordinal);
        Assert.Equal(DeadLetterReason.PermanentFailure, Assert.Single(fx.Observer.Contexts).Reason);
    }

    [Fact]
    public async Task CustomErrorClassifier_ReplacesDefault()
    {
        // Custom classifier marks everything transient, so even ArgumentException is retried.
        await using var fx = await ReliabilityFixture.StartAsync(
            configure: m => m.UseErrorClassifier(new DelegateClassifier(_ => ErrorDisposition.Transient)),
            endpoint: Retry(2));
        fx.Script.Behavior = (_, _) => throw new ArgumentException("bad");

        await fx.Deliver(new OrderCreated("o-1", 1m));

        Assert.Equal(2, fx.Script.CallCount);
        Assert.Equal(DeadLetterReason.RetriesExhausted, Assert.Single(fx.Observer.Contexts).Reason);
    }

    [Fact]
    public async Task Retry_ConsumeContextToken_IsStopTokenWithoutAttemptTimeout()
    {
        await using var fx = await ReliabilityFixture.StartAsync();
        CancellationToken observed = default;
        fx.Script.Behavior = (ctx, _) =>
        {
            observed = ctx.CancellationToken;
            return Task.CompletedTask;
        };

        await fx.Deliver(new OrderCreated("o-1", 1m));

        Assert.Equal(fx.Transport.StopToken, observed);
    }

    [Fact]
    public async Task Retry_WithInMemoryTransport_RetriedThenAcked()
    {
        var time = new FakeTimeProvider();
        var script = new AttemptScript();
        var done = TestAsync.NewTcs();
        script.Behavior = (_, call) =>
        {
            if (call < 3)
            {
                throw new TimeoutException("transient");
            }

            done.TrySetResult();
            return Task.CompletedTask;
        };
        using var host = HostFactory.CreateHost(
            m =>
            {
                m.AddTransport<InMemoryTransport>("mem");
                m.AddConsumer<ScriptedOrderConsumer>();
                m.ConfigureEndpoint<ScriptedOrderConsumer>(e =>
                {
                    e.Name = "orders-mem";
                    e.Retry = new RetryPolicyOptions { MaxAttempts = 3, InitialDelay = TimeSpan.Zero, MaxDelay = TimeSpan.Zero };
                });
            },
            s =>
            {
                s.AddSingleton<TimeProvider>(time);
                s.AddSingleton(script);
                s.AddScoped<ScopedMarker>();
            });
        await host.StartAsync();

        await host.Services.GetRequiredService<IPublishEndpoint>().Publish(new OrderCreated("o-1", 1m));
        await done.Task.WaitAsync(TestAsync.SafetyTimeout);

        Assert.Equal(3, script.CallCount);
        await host.StopAsync();
    }
}
