using System.Collections.Concurrent;
using Aster.Messaging.Tests.Reliability;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Time.Testing;

namespace Aster.Messaging.Tests.InMemory;

public sealed class InMemoryPhase6Tests
{
    private const string Sentinel = "ASTER-SECRET-SENTINEL";

    private sealed class RedeliveryTestConsumer(
        ConcurrentQueue<(DeliveryInfo Delivery, string MessageId, DateTimeOffset SeenAt)> calls,
        Func<ConsumeContext, int, Task> behavior,
        TaskCompletionSource? sentinelTcs = null) : IConsumer<OrderCreated>, IConsumer<SentinelPing>
    {
        public Task Consume(ConsumeContext<OrderCreated> context)
        {
            calls.Enqueue((context.Delivery, context.Envelope.MessageId, DateTimeOffset.UtcNow));
            return behavior(context, calls.Count);
        }

        public Task Consume(ConsumeContext<SentinelPing> context)
        {
            sentinelTcs?.TrySetResult();
            return Task.CompletedTask;
        }
    }

    [Fact]
    public async Task Redelivery_InMemory_TimerArmedThenAdvance()
    {
        var delay = TimeSpan.FromSeconds(2);
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 11, 30, 0, 0, 0, TimeSpan.Zero));
        var recordingTime = new TimerRecordingTimeProvider(fakeTime, delay);
        using var armed = new ArmedSignal();
        var calls = new ConcurrentQueue<(DeliveryInfo Delivery, string MessageId, DateTimeOffset SeenAt)>();
        var secondAttemptDone = TestAsync.NewTcs();

        using var host = HostFactory.CreateHost(
            m =>
            {
                m.AddTransport<InMemoryTransport>("mem", t =>
                {
                    t.TimeProvider = recordingTime;
                    t.TestHooks = new InMemoryTestHooks { OnRedeliveryTimerArmed = armed.OnArmed };
                });
                m.DefaultRedelivery.Intervals.Add(delay);
                m.AddConsumer<RedeliveryTestConsumer>();
                m.ConfigureEndpoint<RedeliveryTestConsumer>(e =>
                {
                    e.Name = "orders-mem";
                    e.ConcurrentMessageLimit = 1;
                });
            },
            s =>
            {
                s.AddSingleton<TimeProvider>(recordingTime);
                s.AddSingleton(calls);
                s.AddSingleton<Func<ConsumeContext, int, Task>>((_, attemptCall) =>
                {
                    if (attemptCall == 1)
                    {
                        throw new TimeoutException("transient");
                    }

                    secondAttemptDone.TrySetResult();
                    return Task.CompletedTask;
                });
            });

        await host.StartAsync();
        await host.Services.GetRequiredService<IPublishEndpoint>().Publish(new OrderCreated("o-1", 1m));

        // Wait until InMemoryTransport arms its delayed redelivery timer.
        await armed.WaitAsync();
        Assert.Equal(delay, Assert.Single(armed.Delays));
        Assert.Equal(1, recordingTime.CreatedCount);
        Assert.Single(calls);

        // Q2.1 oracle: Advance(delay - 1 ms) must not fire the timer.
        fakeTime.Advance(delay - TimeSpan.FromMilliseconds(1));
        Assert.False(recordingTime.Fired.Task.IsCompleted);

        // Advance final 1 ms -> timer fires synchronously inside FakeTimeProvider.Advance.
        fakeTime.Advance(TimeSpan.FromMilliseconds(1));
        Assert.True(recordingTime.Fired.Task.IsCompleted);
        await secondAttemptDone.Task.WaitAsync(TestAsync.SafetyTimeout);

        var recorded = calls.ToArray();
        Assert.Equal(2, recorded.Length);
        Assert.Equal(new DeliveryInfo(1, 0, 1), recorded[0].Delivery);
        Assert.Equal(new DeliveryInfo(1, 1, 1), recorded[1].Delivery);
        Assert.Equal(recorded[0].MessageId, recorded[1].MessageId);

        await host.StopAsync();
    }

    [Fact]
    public async Task Redelivery_AfterInterval_RedeliveryCountIncrements()
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 11, 30, 0, 0, 0, TimeSpan.Zero));
        using var armed = new ArmedSignal();
        var calls = new ConcurrentQueue<(DeliveryInfo Delivery, string MessageId, DateTimeOffset SeenAt)>();
        var sentinelDone = TestAsync.NewTcs();
        var observer = new RecordingDeadLetterObserver();
        InMemoryTransport? transport = null;

        using var host = HostFactory.CreateHost(
            m =>
            {
                m.AddTransport<InMemoryTransport>("mem", t =>
                {
                    transport = t;
                    t.TimeProvider = fakeTime;
                    t.TestHooks = new InMemoryTestHooks { OnRedeliveryTimerArmed = armed.OnArmed };
                });
                m.DefaultRedelivery.Intervals.Add(TimeSpan.FromSeconds(2));
                m.DefaultRedelivery.Intervals.Add(TimeSpan.FromSeconds(5));
                m.AddDeadLetterObserver<RecordingDeadLetterObserver>();
                m.AddConsumer<RedeliveryTestConsumer>();
                m.ConfigureEndpoint<RedeliveryTestConsumer>(e =>
                {
                    e.Name = "orders-mem";
                    e.ConcurrentMessageLimit = 1;
                });
            },
            s =>
            {
                s.AddSingleton<TimeProvider>(fakeTime);
                s.AddSingleton(calls);
                s.AddSingleton<Func<ConsumeContext, int, Task>>((_, _) => throw new TimeoutException("always-transient"));
                s.AddSingleton(sentinelDone);
                s.AddSingleton(observer);
            });

        await host.StartAsync();

        var publish = host.Services.GetRequiredService<IPublishEndpoint>();
        await publish.Publish(new OrderCreated("o-1", 1m));

        // 1st failure (RedeliveryCount = 0) arms 2 s timer.
        await armed.WaitAsync();
        Assert.Single(calls);

        fakeTime.Advance(TimeSpan.FromSeconds(2));

        // 2nd failure (RedeliveryCount = 1) arms 5 s timer.
        await armed.WaitAsync();
        Assert.Equal(2, calls.Count);

        fakeTime.Advance(TimeSpan.FromSeconds(5));

        // Send sentinel after the 3rd delivery (RedeliveryCount = 2) is enqueued to confirm completion deterministically.
        await publish.Publish(new SentinelPing("s-exhausted"));
        await sentinelDone.Task.WaitAsync(TestAsync.SafetyTimeout);

        var recorded = calls.ToArray();
        Assert.Equal(
            [new DeliveryInfo(1, 0, 1), new DeliveryInfo(1, 1, 1), new DeliveryInfo(1, 2, 1)],
            recorded.Select(c => c.Delivery).ToArray());
        Assert.Single(recorded.Select(c => c.MessageId).Distinct(StringComparer.Ordinal));
        Assert.Equal([TimeSpan.FromSeconds(2), TimeSpan.FromSeconds(5)], armed.Delays.ToArray());

        var dlCtx = Assert.Single(observer.Contexts);
        Assert.Equal(DeadLetterReason.RetriesExhausted, dlCtx.Reason);
        Assert.Equal(2, dlCtx.RedeliveryCount);
        Assert.Equal(1, dlCtx.Attempts);

        var dlq = Assert.Single(transport!.GetDeadLetters("orders-mem"));
        Assert.Equal("consumer-faulted", dlq.Reason);
        Assert.Equal(2, dlq.Message.RedeliveryCount);

        await host.StopAsync();
    }

    [Fact]
    public async Task Redelivery_StopCancelsPendingTimers()
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 11, 30, 0, 0, 0, TimeSpan.Zero));
        var recordingTime = new TimerRecordingTimeProvider(fakeTime, TimeSpan.FromSeconds(2));
        using var armed = new ArmedSignal();
        var calls = new ConcurrentQueue<(DeliveryInfo Delivery, string MessageId, DateTimeOffset SeenAt)>();
        InMemoryTransport? transport = null;

        using var host = HostFactory.CreateHost(
            m =>
            {
                m.AddTransport<InMemoryTransport>("mem", t =>
                {
                    transport = t;
                    t.TimeProvider = recordingTime;
                    t.TestHooks = new InMemoryTestHooks { OnRedeliveryTimerArmed = armed.OnArmed };
                });
                m.DefaultRedelivery.Intervals.Add(TimeSpan.FromSeconds(2));
                m.AddConsumer<RedeliveryTestConsumer>();
                m.ConfigureEndpoint<RedeliveryTestConsumer>(e =>
                {
                    e.Name = "orders-mem";
                    e.ConcurrentMessageLimit = 1;
                });
            },
            s =>
            {
                s.AddSingleton<TimeProvider>(recordingTime);
                s.AddSingleton(calls);
                s.AddSingleton<Func<ConsumeContext, int, Task>>((_, _) => throw new TimeoutException("transient"));
            });

        await host.StartAsync();
        await host.Services.GetRequiredService<IPublishEndpoint>().Publish(new OrderCreated("o-stop", 1m));
        await armed.WaitAsync();

        Assert.Equal(1, recordingTime.CreatedCount);
        await host.StopAsync();

        fakeTime.Advance(TimeSpan.FromSeconds(10));
        Assert.False(recordingTime.Fired.Task.IsCompleted);
        Assert.Empty(transport!.GetDeadLetters("orders-mem"));
    }

    [Fact]
    public async Task Inspect_InMemory_Snapshot_NoBody()
    {
        var props = typeof(DeadLetterMessageInfo).GetProperties().Select(p => p.Name).OrderBy(n => n, StringComparer.Ordinal).ToArray();
        Assert.Equal(
            ["CorrelationId", "CreatedAtUtc", "ExceptionType", "MessageId", "MessageType", "Reason", "SchemaVersion"],
            props);
        Assert.DoesNotContain("Body", props);
        Assert.DoesNotContain("Headers", props);
        Assert.DoesNotContain("TenantId", props);
        Assert.DoesNotContain("PartitionKey", props);

        var calls = new ConcurrentQueue<(DeliveryInfo Delivery, string MessageId, DateTimeOffset SeenAt)>();
        var sentinelDone = TestAsync.NewTcs();

        using var host = HostFactory.CreateHost(
            m =>
            {
                m.AddTransport<InMemoryTransport>("mem");
                m.AddConsumer<RedeliveryTestConsumer>();
                m.ConfigureEndpoint<RedeliveryTestConsumer>(e =>
                {
                    e.Name = "orders-mem";
                    e.ConcurrentMessageLimit = 1;
                });
            },
            s =>
            {
                s.AddSingleton(calls);
                s.AddSingleton<Func<ConsumeContext, int, Task>>((_, _) =>
                    throw new InvalidOperationException("consumer failure"));
                s.AddSingleton(sentinelDone);
            });

        await host.StartAsync();

        var busState = host.Services.GetRequiredService<IMessageBusState>();
        Assert.Equal(new TransportHealth(TransportHealthStatus.Healthy, "healthy"), busState.GetTransportHealth("mem"));

        var publish = host.Services.GetRequiredService<IPublishEndpoint>();
        for (var i = 1; i <= 3; i++)
        {
            var opts = new PublishOptions
            {
                MessageId = $"snap-{i}",
                CorrelationId = $"corr-{i}",
            };
            opts.Headers["x-header"] = $"val-{i}";
            await publish.Publish(new OrderCreated($"body-{i}", i), opts);
        }

        await publish.Publish(new SentinelPing("s-snap"));
        await sentinelDone.Task.WaitAsync(TestAsync.SafetyTimeout);

        var admin = host.Services.GetRequiredService<IDeadLetterAdmin>();
        var snapshot = await admin.Inspect("mem", "orders-mem", 2);
        Assert.Equal(["snap-1", "snap-2"], snapshot.Select(x => x.MessageId).ToArray());
        Assert.All(snapshot, item =>
        {
            Assert.Equal("orders.created", item.MessageType);
            Assert.Equal(1, item.SchemaVersion);
            Assert.Equal("consumer-faulted", item.Reason);
            Assert.Equal(typeof(InvalidOperationException).FullName, item.ExceptionType);
        });

        // Snapshot did not drain the DLQ; all 3 entries remain.
        Assert.Equal(3, (await admin.Inspect("mem", "orders-mem", 10)).Count);

        await host.StopAsync();
        Assert.Equal(new TransportHealth(TransportHealthStatus.Unhealthy, "transport-stopped"), busState.GetTransportHealth("mem"));
    }

    [Fact]
    public async Task Privacy_Sentinel_NotIn_DeadLetterInfo()
    {
        var calls = new ConcurrentQueue<(DeliveryInfo Delivery, string MessageId, DateTimeOffset SeenAt)>();
        var sentinelDone = TestAsync.NewTcs();
        InMemoryTransport? transport = null;

        using var host = HostFactory.CreateHost(
            m =>
            {
                m.AddTransport<InMemoryTransport>("mem", t => transport = t);
                m.AddConsumer<RedeliveryTestConsumer>();
                m.ConfigureEndpoint<RedeliveryTestConsumer>(e =>
                {
                    e.Name = "orders-mem";
                    e.ConcurrentMessageLimit = 1;
                });
            },
            s =>
            {
                s.AddSingleton(calls);
                s.AddSingleton<Func<ConsumeContext, int, Task>>((_, _) =>
                    throw new InvalidOperationException("consumer secret: " + Sentinel));
                s.AddSingleton(sentinelDone);
            });

        await host.StartAsync();

        var publish = host.Services.GetRequiredService<IPublishEndpoint>();
        var opts = new PublishOptions
        {
            MessageId = "priv-1",
            CorrelationId = "corr-priv",
            TenantId = Sentinel,
            PartitionKey = Sentinel,
        };
        opts.Headers["x-user-secret"] = Sentinel;
        await publish.Publish(new OrderCreated(Sentinel, 1m), opts);

        await publish.Publish(new SentinelPing("s-priv"));
        await sentinelDone.Task.WaitAsync(TestAsync.SafetyTimeout);

        // Positive control: sentinel really entered the stored transport dead letter.
        var raw = Assert.Single(transport!.GetDeadLetters("orders-mem"));
        Assert.Equal(Sentinel, raw.Message.Envelope.TenantId);
        Assert.Equal(Sentinel, raw.Message.Envelope.PartitionKey);
        Assert.Equal(Sentinel, raw.Message.Envelope.Headers["x-user-secret"]);

        var admin = host.Services.GetRequiredService<IDeadLetterAdmin>();
        var info = Assert.Single(await admin.Inspect("mem", "orders-mem", 10));
        Assert.Equal(typeof(InvalidOperationException).FullName, info.ExceptionType);
        Assert.DoesNotContain(Sentinel, info.ToString(), StringComparison.Ordinal);

        await host.StopAsync();
    }

    [Fact]
    public async Task Requeue_InMemory_MovesOldestN_ResetsRedeliveryCount()
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 11, 30, 0, 0, 0, TimeSpan.Zero));
        using var armed = new ArmedSignal();
        var calls = new ConcurrentQueue<(DeliveryInfo Delivery, string MessageId, DateTimeOffset SeenAt)>();
        var sentinelDone = TestAsync.NewTcs();
        var requeuedDone = TestAsync.NewTcs();
        var failMode = true;
        var requeuedCalls = new ConcurrentQueue<DeliveryInfo>();
        InMemoryTransport? transport = null;

        using var host = HostFactory.CreateHost(
            m =>
            {
                m.AddTransport<InMemoryTransport>("mem", t =>
                {
                    transport = t;
                    t.TimeProvider = fakeTime;
                    t.TestHooks = new InMemoryTestHooks { OnRedeliveryTimerArmed = armed.OnArmed };
                });
                m.DefaultRedelivery.Intervals.Add(TimeSpan.FromSeconds(2));
                m.AddConsumer<RedeliveryTestConsumer>();
                m.ConfigureEndpoint<RedeliveryTestConsumer>(e =>
                {
                    e.Name = "orders-mem";
                    e.ConcurrentMessageLimit = 1;
                });
            },
            s =>
            {
                s.AddSingleton<TimeProvider>(fakeTime);
                s.AddSingleton(calls);
                s.AddSingleton<Func<ConsumeContext, int, Task>>((ctx, _) =>
                {
                    if (Volatile.Read(ref failMode))
                    {
                        throw new TimeoutException("transient-until-deadletter");
                    }

                    requeuedCalls.Enqueue(ctx.Delivery);
                    if (requeuedCalls.Count == 2)
                    {
                        requeuedDone.TrySetResult();
                    }

                    return Task.CompletedTask;
                });
                s.AddSingleton(sentinelDone);
            });

        await host.StartAsync();

        var publish = host.Services.GetRequiredService<IPublishEndpoint>();
        for (var i = 1; i <= 3; i++)
        {
            await publish.Publish(new OrderCreated($"o-{i}", i), new PublishOptions { MessageId = $"rq-{i}" });
            await armed.WaitAsync();
            fakeTime.Advance(TimeSpan.FromSeconds(2));
        }

        await publish.Publish(new SentinelPing("s-rq"));
        await sentinelDone.Task.WaitAsync(TestAsync.SafetyTimeout);

        // Confirm all 3 dead-lettered messages had RedeliveryCount == 1 before Requeue.
        var beforeDlq = transport!.GetDeadLetters("orders-mem");
        Assert.Equal(3, beforeDlq.Count);
        Assert.All(beforeDlq, d => Assert.Equal(1, d.Message.RedeliveryCount));

        // Requeue oldest 2 back to endpoint; RedeliveryCount must reset to 0.
        Volatile.Write(ref failMode, false);
        var admin = host.Services.GetRequiredService<IDeadLetterAdmin>();
        var moved = await admin.Requeue("mem", "orders-mem", 2);
        Assert.Equal(2, moved);

        await requeuedDone.Task.WaitAsync(TestAsync.SafetyTimeout);
        Assert.Equal([new DeliveryInfo(1, 0, 1), new DeliveryInfo(1, 0, 1)], requeuedCalls.ToArray());

        var remaining = await admin.Inspect("mem", "orders-mem", 10);
        Assert.Equal("rq-3", Assert.Single(remaining).MessageId);

        await host.StopAsync();
    }
}
