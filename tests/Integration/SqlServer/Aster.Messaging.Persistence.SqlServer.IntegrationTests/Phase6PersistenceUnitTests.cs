using System.Collections.Concurrent;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.InMemory;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;

namespace Aster.Messaging.Persistence.SqlServer.IntegrationTests;

public sealed class Phase6PersistenceUnitTests
{
    private const string Sentinel = "ASTER-SECRET-SENTINEL";

    [Fact]
    public async Task NotBefore_SetsNextAttemptAtUtc_FromTimeProvider()
    {
        var now = new DateTimeOffset(2026, 6, 15, 12, 0, 0, TimeSpan.Zero);
        var fakeTime = new FakeTimeProvider(now);

        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(fakeTime);
        services.AddDbContext<OrdersDbContext>(o => o.UseSqlServer("Server=.;Database=unit_model_only;Trusted_Connection=True;"));
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddMessageContract<OrderCreatedEvent>();
        });
        services.AddAsterOutbox<OrdersDbContext>(o => o.DefaultTransport = "mem");

        await using var sp = services.BuildServiceProvider();
        await using var scope = sp.CreateAsyncScope();
        var db = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();
        var outbox = scope.ServiceProvider.GetRequiredService<IOutboxPublisher<OrdersDbContext>>();

        // 1. Future NotBefore with non-UTC offset -> converted to UTC on OutboxDelivery.NextAttemptAtUtc.
        var futurePlus2 = new DateTimeOffset(2026, 6, 15, 15, 30, 0, TimeSpan.FromHours(2)); // 13:30 UTC
        await outbox.EnqueueAsync(
            new OrderCreatedEvent(Guid.NewGuid(), "ORD-NB-FUTURE", 10m),
            new OutboxPublishOptions { MessageId = "nb-future", NotBefore = futurePlus2 });

        // 2. Past NotBefore -> stays default(DateTime) so DB DEFAULT SYSUTCDATETIME() applies.
        await outbox.EnqueueAsync(
            new OrderCreatedEvent(Guid.NewGuid(), "ORD-NB-PAST", 10m),
            new OutboxPublishOptions { MessageId = "nb-past", NotBefore = now.AddSeconds(-10) });

        // 3. Exact now -> stays default(DateTime) for immediate delivery.
        await outbox.EnqueueAsync(
            new OrderCreatedEvent(Guid.NewGuid(), "ORD-NB-NOW", 10m),
            new OutboxPublishOptions { MessageId = "nb-now", NotBefore = now });

        // 4. Boundary: exactly now + 365 days -> allowed.
        var maxAllowed = now.AddDays(365);
        await outbox.EnqueueAsync(
            new OrderCreatedEvent(Guid.NewGuid(), "ORD-NB-MAX", 10m),
            new OutboxPublishOptions { MessageId = "nb-max", NotBefore = maxAllowed });

        // 5. Beyond now + 365 days -> ArgumentOutOfRangeException.
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            outbox.EnqueueAsync(
                new OrderCreatedEvent(Guid.NewGuid(), "ORD-NB-TOO-FAR", 10m),
                new OutboxPublishOptions { NotBefore = now.AddDays(365).AddTicks(1) }));

        var entries = db.ChangeTracker.Entries<OutboxMessage>().ToDictionary(e => e.Entity.MessageId, e => e.Entity);

        var futureDelivery = Assert.Single(entries["nb-future"].Deliveries);
        Assert.Equal(new DateTime(2026, 6, 15, 13, 30, 0, DateTimeKind.Utc), futureDelivery.NextAttemptAtUtc);
        Assert.Equal(DateTimeKind.Utc, futureDelivery.NextAttemptAtUtc.Kind);

        var pastDelivery = Assert.Single(entries["nb-past"].Deliveries);
        Assert.Equal(default, pastDelivery.NextAttemptAtUtc);

        var nowDelivery = Assert.Single(entries["nb-now"].Deliveries);
        Assert.Equal(default, nowDelivery.NextAttemptAtUtc);

        var maxDelivery = Assert.Single(entries["nb-max"].Deliveries);
        Assert.Equal(maxAllowed.UtcDateTime, maxDelivery.NextAttemptAtUtc);
    }

    [Fact]
    public async Task Disabled_ByDefault_NoStoreCalls()
    {
        var store = new FakeCleanupStore();
        var fakeTime = new FakeTimeProvider();

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddSingleton<TimeProvider>(fakeTime);
                services.AddSingleton<IMessagingCleanupStore>(store);
                services.AddAsterMessagingCleanup(_ => { }); // Enabled defaults to false
            })
            .Build();

        await host.StartAsync();
        try
        {
            // Sync point: the disabled service's ExecuteAsync must have run to completion (no loop, no timer armed).
            var cleanupService = Assert.Single(host.Services.GetServices<IHostedService>().OfType<MessagingCleanupService>());
            var executeTask = Assert.IsAssignableFrom<Task>(cleanupService.ExecuteTask);
            await executeTask.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(executeTask.IsCompletedSuccessfully);

            // Even after advancing far beyond any interval, nothing can call the store.
            fakeTime.Advance(TimeSpan.FromDays(2));
            Assert.Equal(0, store.OutboxCalls);
            Assert.Equal(0, store.InboxCalls);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Loops_UntilPartialBatch_OrMaxBatches()
    {
        // 1. Stops when returned count < BatchSize (partial batch).
        var partialStore = new FakeCleanupStore
        {
            OutboxResponses = new Queue<int>([3, 3, 2, 3]), // BatchSize = 3 => stops on 3rd call (2 < 3)
            InboxResponses = new Queue<int>([1]),            // stops on 1st call (1 < 3)
        };
        var partialService = new MessagingCleanupService(
            Options.Create(new MessagingCleanupOptions
            {
                Enabled = true,
                BatchSize = 3,
                MaxBatchesPerRun = 10,
            }),
            partialStore);

        var deleted1 = await partialService.RunOnceAsync(CancellationToken.None);
        Assert.Equal(9, deleted1);
        Assert.Equal(3, partialStore.OutboxCalls);
        Assert.Equal(1, partialStore.InboxCalls);

        // 2. Stops at MaxBatchesPerRun even when every batch is full.
        var fullStore = new FakeCleanupStore
        {
            DefaultReturn = 3,
        };
        var cappedService = new MessagingCleanupService(
            Options.Create(new MessagingCleanupOptions
            {
                Enabled = true,
                BatchSize = 3,
                MaxBatchesPerRun = 2,
            }),
            fullStore);

        var deleted2 = await cappedService.RunOnceAsync(CancellationToken.None);
        Assert.Equal(12, deleted2); // 2 batches * 3 outbox + 2 batches * 3 inbox
        Assert.Equal(2, fullStore.OutboxCalls);
        Assert.Equal(2, fullStore.InboxCalls);
    }

    [Fact]
    public async Task WarnsWhenInboxRetentionBelowRedeliveryHorizon()
    {
        var logCapture = new CapturingLoggerProvider();
        using var host = Host.CreateDefaultBuilder()
            .ConfigureLogging(l =>
            {
                l.ClearProviders();
                l.SetMinimumLevel(LogLevel.Trace);
                l.AddProvider(logCapture);
            })
            .ConfigureServices(services =>
            {
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<DelayedRedeliveryTestTransport>("delayed");
                    m.AddConsumer<UnitTestDummyConsumer>();
                    m.DefaultRedelivery.Intervals.Add(TimeSpan.FromHours(1));
                    m.DefaultRedelivery.Intervals.Add(TimeSpan.FromHours(24)); // sum = 25h, 2x = 50h
                });
                services.AddSingleton<IMessagingCleanupStore>(new FakeCleanupStore());
                services.AddAsterMessagingCleanup(o =>
                {
                    o.Enabled = true;
                    o.ReplayHorizon = TimeSpan.FromHours(1);
                    o.ProcessedInboxRetention = TimeSpan.FromHours(49); // < 50h (2 * 25h)
                });
            })
            .Build();

        await host.StartAsync();
        await host.StopAsync();

        Assert.Contains(logCapture.Entries, e => e.Level == LogLevel.Warning && e.EventId.Id == 3201);
    }

    [Fact]
    public async Task RetentionWarning_IncludesReplayHorizon()
    {
        var logCapture = new CapturingLoggerProvider();
        using var host = Host.CreateDefaultBuilder()
            .ConfigureLogging(l =>
            {
                l.ClearProviders();
                l.SetMinimumLevel(LogLevel.Trace);
                l.AddProvider(logCapture);
            })
            .ConfigureServices(services =>
            {
                services.AddSingleton<IMessagingCleanupStore>(new FakeCleanupStore());
                services.AddAsterMessagingCleanup(o =>
                {
                    o.Enabled = true;
                    // Default ReplayHorizon is 3 days; redelivery horizon is 0 -> effective horizon = 3 days.
                    o.ProcessedInboxRetention = TimeSpan.FromDays(2);
                });
            })
            .Build();

        await host.StartAsync();
        await host.StopAsync();

        Assert.Contains(logCapture.Entries, e => e.Level == LogLevel.Warning && e.EventId.Id == 3201);
    }

    [Fact]
    public async Task MissingSagaCleanupStore_WhenRetentionSet_FailsStart()
    {
        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddSingleton<IMessagingCleanupStore>(new FakeCleanupStore());
                services.AddAsterMessagingCleanup(o =>
                {
                    o.Enabled = true;
                    o.CompletedSagaRetention = TimeSpan.FromDays(7);
                });
            })
            .Build();

        await Assert.ThrowsAsync<MessagingConfigurationException>(() => host.StartAsync());
    }

    [Fact]
    public async Task Cleanup_MissingCleanupStore_WhenEnabled_FailsStart()
    {
        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddAsterMessagingCleanup(o => o.Enabled = true);
            })
            .Build();

        await Assert.ThrowsAsync<MessagingConfigurationException>(() => host.StartAsync());
    }

    [Fact]
    public async Task Cleanup_InvalidOptions_FailsStart()
    {
        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddSingleton<IMessagingCleanupStore>(new FakeCleanupStore());
                services.AddAsterMessagingCleanup(o =>
                {
                    o.Enabled = true;
                    o.Interval = TimeSpan.FromSeconds(5); // < 10s
                    o.PublishedOutboxRetention = TimeSpan.FromMinutes(30); // < 1h
                    o.ProcessedInboxRetention = TimeSpan.FromMinutes(30); // < 1h
                    o.CompletedSagaRetention = TimeSpan.Zero; // <= 0
                    o.BatchSize = 5001; // > 5000
                    o.MaxBatchesPerRun = 1001; // > 1000
                });
            })
            .Build();

        var ex = await Assert.ThrowsAsync<MessagingConfigurationException>(() => host.StartAsync());
        Assert.Contains("Interval", ex.Message, StringComparison.Ordinal);
        Assert.Contains("BatchSize", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Cleanup_DeadlockExhausted_LogsWarning3202_AndContinues()
    {
        var logCapture = new CapturingLoggerProvider();
        using var loggerFactory = LoggerFactory.Create(b => b.AddProvider(logCapture));
        var store = new FakeCleanupStore
        {
            // The real exhausted-retry exception produced by the SQL Server store's deadlock retry wrapper.
            OnDeleteOutbox = _ => throw SqlServerOutboxStore.CreateDeadlockRetryExhaustedException(),
            InboxResponses = new Queue<int>([2]),
        };
        var sagaStore = new FakeSagaCleanupStore(3);

        var service = new MessagingCleanupService(
            Options.Create(new MessagingCleanupOptions { Enabled = true, BatchSize = 10, CompletedSagaRetention = TimeSpan.FromDays(1) }),
            store,
            sagaStore,
            logger: loggerFactory.CreateLogger<MessagingCleanupService>());

        // Must log Warning 3202 for the outbox step, NOT throw, and still run the inbox and saga steps.
        var deleted = await service.RunOnceAsync(CancellationToken.None);
        Assert.Equal(5, deleted);
        Assert.Equal(1, store.OutboxCalls);
        Assert.Equal(1, store.InboxCalls);
        Assert.Equal(1, sagaStore.Calls);
        Assert.Single(logCapture.Entries, e => e.Level == LogLevel.Warning && e.EventId.Id == 3202);
        Assert.DoesNotContain(logCapture.Entries, e => e.EventId.Id == 3203);
    }

    [Fact]
    public async Task Cleanup_NonDeadlockMessagingException_LogsError3203_NotDeadlock_OtherStepsStillRun()
    {
        var logCapture = new CapturingLoggerProvider();
        using var loggerFactory = LoggerFactory.Create(b => b.AddProvider(logCapture));
        var store = new FakeCleanupStore
        {
            // A plain MessagingException (e.g. third-party store failure) must not be reported as a deadlock.
            OnDeleteOutbox = _ => throw new MessagingException("The operation was chosen as a deadlock victim repeatedly."),
            OnDeleteInbox = _ => throw new InvalidOperationException(Sentinel),
        };
        var sagaStore = new FakeSagaCleanupStore(4);

        var service = new MessagingCleanupService(
            Options.Create(new MessagingCleanupOptions { Enabled = true, BatchSize = 10, CompletedSagaRetention = TimeSpan.FromDays(1) }),
            store,
            sagaStore,
            logger: loggerFactory.CreateLogger<MessagingCleanupService>());

        var deleted = await service.RunOnceAsync(CancellationToken.None);

        Assert.Equal(4, deleted);
        Assert.Equal(1, store.OutboxCalls);
        Assert.Equal(1, store.InboxCalls);
        Assert.Equal(1, sagaStore.Calls);
        Assert.DoesNotContain(logCapture.Entries, e => e.EventId.Id == 3202);
        Assert.Equal(2, logCapture.Entries.Count(e => e.Level == LogLevel.Error && e.EventId.Id == 3203));
        Assert.All(logCapture.Messages, m => Assert.DoesNotContain(Sentinel, m, StringComparison.Ordinal));

        // Cancellation is still propagated (not swallowed by step isolation).
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => service.RunOnceAsync(cts.Token));
    }

    [Fact]
    public async Task Dispatcher_RefreshStatistics_SlowQuery_BoundedByTimeout_Logs3204()
    {
        var fakeTime = new FakeTimeProvider();
        var logCapture = new CapturingLoggerProvider();
        using var loggerFactory = LoggerFactory.Create(b => b.AddProvider(logCapture));
        var admin = new HangingStatisticsAdmin();

        var dispatcher = new OutboxDispatcher(
            new FakeOutboxStore(),
            new NoOpEnvelopePublisher(),
            new SingleTopology("mem"),
            new StartedBusState(),
            Options.Create(new OutboxDispatcherOptions { StatisticsInterval = TimeSpan.FromSeconds(30) }),
            loggerFactory.CreateLogger<OutboxDispatcher>(),
            fakeTime,
            outboxAdmin: admin);

        var refresh = dispatcher.RefreshStatisticsAsync(CancellationToken.None);
        await admin.Entered.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.False(refresh.IsCompleted);

        // Not yet at the bound: still waiting.
        fakeTime.Advance(OutboxDispatcher.StatisticsRefreshTimeout - TimeSpan.FromMilliseconds(1));
        Assert.False(refresh.IsCompleted);

        // At the bound: the linked CTS cancels the query; refresh completes without throwing and logs 3204.
        fakeTime.Advance(TimeSpan.FromMilliseconds(1));
        await refresh.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(admin.ObservedCancellation);
        Assert.Null(dispatcher.GetCachedStatisticsSnapshot());
        Assert.Contains(logCapture.Entries, e => e.Level == LogLevel.Warning && e.EventId.Id == 3204);
    }

    [Fact]
    public void Telemetry_DispatchScope_RestoresPreviousActivity_WithAndWithoutListener()
    {
        using var outerSource = new ActivitySource("Aster.Tests.Outer." + Guid.NewGuid().ToString("N"));
        using var outerListener = new ActivityListener
        {
            ShouldListenTo = s => ReferenceEquals(s, outerSource),
            Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
        };
        ActivitySource.AddActivityListener(outerListener);

        var previousAmbient = Activity.Current;
        try
        {
            using var outer = outerSource.StartActivity("outer");
            Assert.NotNull(outer);
            var delivery = MakeClaimed("mem", "publish:orders.order-created/v1", "orders.order-created", 1);

            // 1. No listener on the persistence source: the no-op scope must leave Activity.Current untouched.
            using (var telemetry = new OutboxDispatcherTelemetry())
            {
                using (var scope = telemetry.StartDispatch(delivery, "mem", "orders", "orders.order-created", null, null))
                {
                    Assert.Null(scope.Activity);
                    Assert.Same(outer, Activity.Current);
                }

                Assert.Same(outer, Activity.Current);
            }

            // 2. Listener present: the dispatch span is a new root, and disposing restores the previous Activity.Current.
            using (var telemetry = new OutboxDispatcherTelemetry())
            {
                using var listener = new ActivityListener
                {
                    ShouldListenTo = s => ReferenceEquals(s, telemetry.Source),
                    Sample = (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
                };
                ActivitySource.AddActivityListener(listener);

                using (var scope = telemetry.StartDispatch(delivery, "mem", "orders", "orders.order-created", null, null))
                {
                    Assert.NotNull(scope.Activity);
                    Assert.Null(scope.Activity!.Parent);
                    Assert.Same(scope.Activity, Activity.Current);
                }

                Assert.Same(outer, Activity.Current);

                // 3. Default (never-started) scope disposal is a no-op.
                default(OutboxDispatcherTelemetry.DispatchActivityScope).Dispose();
                Assert.Same(outer, Activity.Current);
            }
        }
        finally
        {
            Activity.Current = previousAmbient;
        }
    }

    [Fact]
    public async Task Cleanup_EmitsDeletedMetricWithKindTag()
    {
        var measurements = new ConcurrentQueue<(string Name, long Value, KeyValuePair<string, object?>[] Tags)>();
        using var telemetry = new PersistenceTelemetry();
        using var listener = new MeterListener
        {
            InstrumentPublished = (instrument, l) =>
            {
                if (ReferenceEquals(instrument.Meter, telemetry.Meter))
                {
                    l.EnableMeasurementEvents(instrument);
                }
            },
        };
        listener.SetMeasurementEventCallback<long>((inst, val, tags, _) =>
            measurements.Enqueue((inst.Name, val, tags.ToArray())));
        listener.Start();

        var store = new FakeCleanupStore { OutboxResponses = new Queue<int>([4]), InboxResponses = new Queue<int>([7]) };
        var sagaStore = new FakeSagaCleanupStore(5);

        var service = new MessagingCleanupService(
            Options.Create(new MessagingCleanupOptions
            {
                Enabled = true,
                CompletedSagaRetention = TimeSpan.FromDays(1),
                BatchSize = 10,
            }),
            store,
            sagaStore,
            telemetry: telemetry);

        var total = await service.RunOnceAsync(CancellationToken.None);
        Assert.Equal(16, total);

        var deletedMetrics = measurements.Where(m => m.Name == "aster.messaging.cleanup.deleted").ToArray();
        Assert.Equal(3, deletedMetrics.Length);
        Assert.Contains(deletedMetrics, m => m.Value == 4 && Equals(m.Tags.Single(t => t.Key == "kind").Value, "outbox"));
        Assert.Contains(deletedMetrics, m => m.Value == 7 && Equals(m.Tags.Single(t => t.Key == "kind").Value, "inbox"));
        Assert.Contains(deletedMetrics, m => m.Value == 5 && Equals(m.Tags.Single(t => t.Key == "kind").Value, "saga"));
    }

    [Fact]
    public async Task ExecuteWithDeadlockRetry_NonDeadlock_PropagatesWithoutRetry()
    {
        var attempts = 0;
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            SqlServerOutboxStore.ExecuteWithDeadlockRetry<int>(_ =>
            {
                attempts++;
                throw new InvalidOperationException("not a deadlock");
            }));

        Assert.Equal(1, attempts);
    }

    [Fact]
    public async Task ExecuteWithDeadlockRetry_ExhaustsAfter3_MessagingException()
    {
        var fakeTime = new FakeTimeProvider();
        var timerArmed = new Queue<TaskCompletionSource<TimeSpan>>();
        var recordingTime = new TimerTrackingTimeProvider(fakeTime, due =>
        {
            if (timerArmed.Count > 0)
            {
                timerArmed.Dequeue().TrySetResult(due);
            }
        });

        var attempts = 0;
        var delays = new List<TimeSpan>();
        var tcs1 = new TaskCompletionSource<TimeSpan>(TaskCreationOptions.RunContinuationsAsynchronously);
        var tcs2 = new TaskCompletionSource<TimeSpan>(TaskCreationOptions.RunContinuationsAsynchronously);
        var tcs3 = new TaskCompletionSource<TimeSpan>(TaskCreationOptions.RunContinuationsAsynchronously);
        timerArmed.Enqueue(tcs1);
        timerArmed.Enqueue(tcs2);
        timerArmed.Enqueue(tcs3);

        var runTask = SqlServerOutboxStore.ExecuteWithDeadlockRetry<int>(
            _ =>
            {
                attempts++;
                throw new SimulatedDeadlockException("Transaction was deadlocked (SQL 1205) with secret info");
            },
            ex => ex is SimulatedDeadlockException,
            recordingTime,
            jitterSource: () => 0.5); // 0.5 => multiplier 1.0 => exact 50 / 100 / 200 ms

        foreach (var (tcs, expectedDelay) in new[]
                 {
                     (tcs1, TimeSpan.FromMilliseconds(50)),
                     (tcs2, TimeSpan.FromMilliseconds(100)),
                     (tcs3, TimeSpan.FromMilliseconds(200)),
                 })
        {
            var armedDelay = await tcs.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(expectedDelay, armedDelay);
            delays.Add(armedDelay);
            fakeTime.Advance(armedDelay);
        }

        var ex = await Assert.ThrowsAsync<MessagingException>(() => runTask.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Equal("The operation was chosen as a deadlock victim repeatedly.", ex.Message);
        Assert.Null(ex.InnerException);
        Assert.Equal(true, ex.Data[SqlServerOutboxStore.DeadlockRetryExhaustedDataKey]);
        Assert.DoesNotContain("SQL 1205", ex.ToString(), StringComparison.Ordinal);
        Assert.Equal(4, attempts); // 1 initial + 3 retries
        Assert.Equal([TimeSpan.FromMilliseconds(50), TimeSpan.FromMilliseconds(100), TimeSpan.FromMilliseconds(200)], delays);

        // Succeeding on retry 3 (attempt 4) returns the result without throwing.
        var okAttempts = 0;
        var okTimer = new TaskCompletionSource<TimeSpan>(TaskCreationOptions.RunContinuationsAsynchronously);
        timerArmed.Enqueue(okTimer);
        var okTask = SqlServerOutboxStore.ExecuteWithDeadlockRetry<string>(
            _ =>
            {
                okAttempts++;
                if (okAttempts == 1)
                {
                    throw new SimulatedDeadlockException("deadlock");
                }

                return Task.FromResult("ok");
            },
            ex => ex is SimulatedDeadlockException,
            recordingTime,
            jitterSource: () => 0.0); // 0.0 => -50% jitter => 25 ms

        var d1 = await okTimer.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(TimeSpan.FromMilliseconds(25), d1);
        fakeTime.Advance(d1);
        Assert.Equal("ok", await okTask.WaitAsync(TimeSpan.FromSeconds(5)));
    }

    [Theory]
    [InlineData(10_000_000L)]
    [InlineData(1_000_000_000L)]
    [InlineData(2_500_000_000L)]
    public void TimerTrackingTimeProvider_DelegatesTimestampFrequency_FromInnerProvider(long frequencyHz)
    {
        var inner = new HighFrequencyTimeProvider(frequencyHz);
        var wrapper = new TimerTrackingTimeProvider(inner, static _ => { });

        Assert.Equal(inner.TimestampFrequency, wrapper.TimestampFrequency);
        var start = wrapper.GetTimestamp();
        inner.Advance(TimeSpan.FromMilliseconds(25));
        var end = wrapper.GetTimestamp();
        Assert.Equal(TimeSpan.FromMilliseconds(25), wrapper.GetElapsedTime(start, end));
    }

    private sealed class HighFrequencyTimeProvider(long frequencyHz) : TimeProvider
    {
        private readonly long _frequencyHz = frequencyHz;
        private long _timestamp = frequencyHz;
        private DateTimeOffset _utcNow = new(2026, 12, 8, 12, 0, 0, TimeSpan.Zero);

        public override long TimestampFrequency => _frequencyHz;

        public override long GetTimestamp() => _timestamp;

        public override DateTimeOffset GetUtcNow() => _utcNow;

        public void Advance(TimeSpan delta)
        {
            _utcNow += delta;
            _timestamp += checked((long)((Int128)delta.Ticks * _frequencyHz / TimeSpan.TicksPerSecond));
        }
    }

    [Fact]
    public async Task Dispatcher_KeyedSnapshotProvider_RespectsTelemetryAndStatisticsInterval()
    {
        // 1. Telemetry.Enabled = false disables OutboxDispatcherTelemetry and EFCore PersistenceTelemetry ActivitySource/Meter when resolved via DI.
        var servicesDisabled = new ServiceCollection();
        servicesDisabled.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.Telemetry.Enabled = false;
        });
        servicesDisabled.AddSingleton<IOutboxStore>(new FakeOutboxStore());
        servicesDisabled.AddAsterOutboxDispatcher(o => o.Enabled = false);
        servicesDisabled.AddAsterMessagingCleanup(o => o.Enabled = false);

        await using (var sp = servicesDisabled.BuildServiceProvider())
        {
            var dispatcherTelemetry = sp.GetRequiredService<OutboxDispatcherTelemetry>();
            Assert.False(dispatcherTelemetry.Enabled);
            Assert.Null(dispatcherTelemetry.Source);
            Assert.Null(dispatcherTelemetry.Meter);

            var efCoreTelemetry = sp.GetRequiredService<PersistenceTelemetry>();
            Assert.False(efCoreTelemetry.Enabled);
            Assert.Null(efCoreTelemetry.Source);
            Assert.Null(efCoreTelemetry.Meter);
        }

        // 2. Keyed snapshot provider returns null when StatisticsInterval == 0 or before first refresh, and returns snapshot once populated.
        var fakeTime = new FakeTimeProvider();
        var store = new FakeOutboxStore
        {
            Stats = new OutboxStatistics(Pending: 42, Leased: 1, DeadLettered: 0, OldestPendingAge: TimeSpan.FromSeconds(15)),
        };

        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(fakeTime);
        services.AddSingleton<IOutboxStore>(store);
        services.AddSingleton<IOutboxAdmin>(store);
        services.AddSingleton<IMessagingTopology>(new SingleTopology("mem"));
        services.AddSingleton<IMessageBusState>(new StartedBusState());
        services.AddSingleton<ITransportEnvelopePublisher>(new NoOpEnvelopePublisher());
        services.AddAsterOutboxDispatcher(o =>
        {
            o.Enabled = true;
            o.StatisticsInterval = TimeSpan.FromSeconds(10);
        });

        await using var provider = services.BuildServiceProvider();
        var snapshotFn = provider.GetRequiredKeyedService<Func<OutboxStatistics?>>("aster.outbox.statistics-snapshot");
        var dispatcher = provider.GetRequiredService<OutboxDispatcher>();

        Assert.Null(snapshotFn());
        await dispatcher.RefreshStatisticsAsync(CancellationToken.None);
        var snap = snapshotFn();
        Assert.NotNull(snap);
        Assert.Equal(42, snap.Pending);

        // Snapshot expires when stale (> 2 * StatisticsInterval = 20s).
        fakeTime.Advance(TimeSpan.FromSeconds(21));
        Assert.Null(snapshotFn());
    }

    [Fact]
    public async Task Dispatcher_StatisticsInterval_Validation()
    {
        var store = new FakeOutboxStore();
        var pub = new NoOpEnvelopePublisher();
        var topology = new SingleTopology("mem");
        var bus = new StartedBusState();

        var invalid = new OutboxDispatcher(
            store,
            pub,
            topology,
            bus,
            Options.Create(new OutboxDispatcherOptions { StatisticsInterval = TimeSpan.FromSeconds(4) }));

        await Assert.ThrowsAsync<MessagingConfigurationException>(() => invalid.StartAsync(CancellationToken.None));

        var disabled = new OutboxDispatcher(
            store,
            pub,
            topology,
            bus,
            Options.Create(new OutboxDispatcherOptions { Enabled = false, StatisticsInterval = TimeSpan.Zero }));

        await disabled.StartAsync(CancellationToken.None);
        await disabled.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task Dispatcher_Telemetry_MetricsTagKeysAndValues_Bounded()
    {
        var allowedKeys = new HashSet<string>(StringComparer.Ordinal)
        {
            "messaging.system",
            "aster.transport.name",
            "aster.endpoint.name",
            "messaging.destination.name",
            "aster.message.type",
            "messaging.operation.name",
            "outcome",
            "error.type",
            "kind",
            "reason",
        };

        var measurements = new ConcurrentQueue<(string Name, double Value, KeyValuePair<string, object?>[] Tags)>();
        using var telemetry = new OutboxDispatcherTelemetry();
        using var listener = new MeterListener
        {
            InstrumentPublished = (instrument, l) =>
            {
                if (ReferenceEquals(instrument.Meter, telemetry.Meter))
                {
                    l.EnableMeasurementEvents(instrument);
                }
            },
        };
        listener.SetMeasurementEventCallback<long>((inst, val, tags, _) =>
            measurements.Enqueue((inst.Name, val, tags.ToArray())));
        listener.SetMeasurementEventCallback<double>((inst, val, tags, _) =>
            measurements.Enqueue((inst.Name, val, tags.ToArray())));
        listener.Start();

        var delPublished = MakeClaimed("mem", "publish:orders.order-created/v1", "orders.order-created", 1);
        var delRescheduled = MakeClaimed("mem", "send:unknown-ep", "forged.type", 1);
        var delDeadLettered = MakeClaimed("mem", "publish:forged.bad/v9", "forged.bad", 2, attempt: 1);

        var store = new FakeOutboxStore
        {
            Claimed = [delPublished, delRescheduled, delDeadLettered],
            Stats = new OutboxStatistics(Pending: 12, Leased: 3, DeadLettered: 1, OldestPendingAge: TimeSpan.FromSeconds(42)),
        };

        var pub = new RoutingEnvelopePublisher(d =>
        {
            if (d.MessageType == "orders.order-created")
            {
                return Task.FromResult(new TransportPublishResult(true, true));
            }

            if (d.MessageType == "forged.type")
            {
                return Task.FromResult(new TransportPublishResult(false, true));
            }

            throw new MessageRejectedException(Sentinel);
        });

        var registry = new StubContractRegistry(new MessageContract(new MessageContractId("orders.order-created", 1), typeof(OrderCreatedEvent)));
        var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SingleTopology("mem"),
            new StartedBusState(),
            Options.Create(new OutboxDispatcherOptions { MaxAttempts = 5 }),
            contractRegistry: registry,
            outboxAdmin: store,
            telemetry: telemetry);

        var processed = await dispatcher.RunOnceAsync(CancellationToken.None);
        Assert.Equal(3, processed);

        await dispatcher.RefreshStatisticsAsync(CancellationToken.None);
        listener.RecordObservableInstruments();

        var dispatched = measurements.Where(m => m.Name == "aster.messaging.outbox.dispatched").ToArray();
        Assert.Equal(3, dispatched.Length);
        Assert.Equal(
            ["published", "rescheduled", "dead_lettered"],
            dispatched.Select(m => m.Tags.First(t => t.Key == "outcome").Value?.ToString() ?? string.Empty).ToArray());

        foreach (var m in measurements)
        {
            foreach (var tag in m.Tags)
            {
                Assert.Contains(tag.Key, allowedKeys);
                Assert.DoesNotContain(Sentinel, tag.Value?.ToString() ?? string.Empty, StringComparison.Ordinal);
            }
        }

        // Forged type & unknown send endpoint must be bounded to _unknown / _other.
        var reschedTags = dispatched[1].Tags.ToDictionary(t => t.Key, t => t.Value?.ToString());
        Assert.Equal("_unknown", reschedTags["aster.message.type"]);
        Assert.Equal("_other", reschedTags["messaging.destination.name"]);

        // Gauges reflect snapshot.
        Assert.Equal(12, measurements.Single(m => m.Name == "aster.messaging.outbox.pending").Value);
        Assert.Equal(42d, measurements.Single(m => m.Name == "aster.messaging.outbox.oldest_pending_age").Value);
    }

    private static ClaimedOutboxDelivery MakeClaimed(string transport, string dest, string msgType, int schemaVer, int attempt = 1) =>
        new(
            Guid.NewGuid(),
            Guid.NewGuid(),
            attempt,
            transport,
            dest,
            null,
            new MessageEnvelope(
                Guid.NewGuid().ToString("N"),
                msgType,
                schemaVer,
                "application/json",
                DateTimeOffset.UtcNow,
                null,
                null,
                null,
                Sentinel,
                Sentinel,
                new Dictionary<string, string> { ["x-user"] = Sentinel },
                System.Text.Encoding.UTF8.GetBytes($$"""{"secret":"{{Sentinel}}"}""")));

    [AsterMessage("tests.unit-dummy", 1)]
    public sealed record UnitDummyMessage(string Value);

    private sealed class UnitTestDummyConsumer : IConsumer<UnitDummyMessage>
    {
        public Task Consume(ConsumeContext<UnitDummyMessage> context) => Task.CompletedTask;
    }

    private sealed class FakeCleanupStore : IMessagingCleanupStore
    {
        public int OutboxCalls { get; private set; }
        public int InboxCalls { get; private set; }
        public Queue<int> OutboxResponses { get; set; } = new();
        public Queue<int> InboxResponses { get; set; } = new();
        public int DefaultReturn { get; set; }
        public Func<CancellationToken, Task<int>>? OnDeleteOutbox { get; set; }
        public Func<CancellationToken, Task<int>>? OnDeleteInbox { get; set; }

        public Task<int> DeletePublishedOlderThan(TimeSpan age, int batchSize, CancellationToken cancellationToken = default)
        {
            OutboxCalls++;
            if (OnDeleteOutbox is not null)
            {
                return OnDeleteOutbox(cancellationToken);
            }

            return Task.FromResult(OutboxResponses.Count > 0 ? OutboxResponses.Dequeue() : DefaultReturn);
        }

        public Task<int> DeleteProcessedInboxOlderThan(TimeSpan age, int batchSize, CancellationToken cancellationToken = default)
        {
            InboxCalls++;
            if (OnDeleteInbox is not null)
            {
                return OnDeleteInbox(cancellationToken);
            }

            return Task.FromResult(InboxResponses.Count > 0 ? InboxResponses.Dequeue() : DefaultReturn);
        }
    }

    private sealed class FakeSagaCleanupStore(int toReturn) : ISagaCleanupStore
    {
        private int _calls;

        public int Calls => Volatile.Read(ref _calls);

        public Task<int> DeleteCompletedSagasOlderThan(TimeSpan age, int batchSize, CancellationToken cancellationToken = default) =>
            Task.FromResult(Interlocked.Increment(ref _calls) == 1 ? toReturn : 0);
    }

    private sealed class HangingStatisticsAdmin : IOutboxAdmin
    {
        public TaskCompletionSource Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public bool ObservedCancellation { get; private set; }

        public async Task<OutboxStatistics> GetStatistics(CancellationToken cancellationToken = default)
        {
            Entered.TrySetResult();
            try
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
            }
            catch (OperationCanceledException)
            {
                ObservedCancellation = true;
                throw;
            }

            throw new InvalidOperationException("unreachable");
        }

        public Task<IReadOnlyList<OutboxDeadLetteredDelivery>> GetDeadLettered(int maxCount, CancellationToken cancellationToken = default) => Task.FromResult<IReadOnlyList<OutboxDeadLetteredDelivery>>([]);
        public Task<int> Replay(IReadOnlyCollection<Guid> deliveryIds, CancellationToken cancellationToken = default) => Task.FromResult(0);
        public Task<bool> CancelScheduled(string messageId, CancellationToken cancellationToken = default) => Task.FromResult(false);
    }

    private sealed class FakeOutboxStore : IOutboxStore, IOutboxAdmin
    {
        public List<ClaimedOutboxDelivery> Claimed { get; set; } = [];
        public OutboxStatistics Stats { get; set; } = new(0, 0, 0, null);

        public Task<IReadOnlyList<ClaimedOutboxDelivery>> Claim(int batchSize, TimeSpan leaseDuration, IReadOnlyCollection<string> transportNames, CancellationToken cancellationToken = default)
        {
            var result = Claimed.ToArray();
            Claimed.Clear();
            return Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>(result);
        }

        public Task<bool> MarkPublished(Guid deliveryId, Guid leaseToken, CancellationToken cancellationToken = default) => Task.FromResult(true);
        public Task<bool> Reschedule(Guid deliveryId, Guid leaseToken, TimeSpan delay, string error, CancellationToken cancellationToken = default) => Task.FromResult(true);
        public Task<bool> MarkDeadLettered(Guid deliveryId, Guid leaseToken, string error, CancellationToken cancellationToken = default) => Task.FromResult(true);
        public Task<bool> ReleaseLease(Guid deliveryId, Guid leaseToken, CancellationToken cancellationToken = default) => Task.FromResult(true);
        public Task<OutboxStatistics> GetStatistics(CancellationToken cancellationToken = default) => Task.FromResult(Stats);
        public Task<IReadOnlyList<OutboxDeadLetteredDelivery>> GetDeadLettered(int maxCount, CancellationToken cancellationToken = default) => Task.FromResult<IReadOnlyList<OutboxDeadLetteredDelivery>>([]);
        public Task<int> Replay(IReadOnlyCollection<Guid> deliveryIds, CancellationToken cancellationToken = default) => Task.FromResult(0);
        public Task<bool> CancelScheduled(string messageId, CancellationToken cancellationToken = default) => Task.FromResult(false);
    }

    private sealed class NoOpEnvelopePublisher : ITransportEnvelopePublisher
    {
        public Task<TransportPublishResult> Publish(string transportName, MessageEnvelope envelope, CancellationToken cancellationToken = default) =>
            Task.FromResult(new TransportPublishResult(true, true));
        public Task<TransportPublishResult> Send(string transportName, string destination, MessageEnvelope envelope, CancellationToken cancellationToken = default) =>
            Task.FromResult(new TransportPublishResult(true, true));
    }

    private sealed class RoutingEnvelopePublisher(Func<MessageEnvelope, Task<TransportPublishResult>> handler) : ITransportEnvelopePublisher
    {
        public Task<TransportPublishResult> Publish(string transportName, MessageEnvelope envelope, CancellationToken cancellationToken = default) =>
            handler(envelope);
        public Task<TransportPublishResult> Send(string transportName, string destination, MessageEnvelope envelope, CancellationToken cancellationToken = default) =>
            handler(envelope);
    }

    private sealed class SingleTopology(string name) : IMessagingTopology
    {
        public string DefaultTransport => name;
        public IReadOnlyList<string> Transports => [name];
        public IReadOnlyList<EndpointDefinition> Endpoints => [];
        public IReadOnlyDictionary<string, Type> EndpointConsumers => new Dictionary<string, Type>();
    }

    private sealed class StartedBusState : IMessageBusState
    {
        public bool IsStarted => true;
        public Task WhenStarted(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public ITransportCapabilities GetTransportCapabilities(string transportName) =>
            new TransportCapabilities { PublisherConfirms = true, MessagingSystem = "aster_test" };
    }

    private sealed class DelayedRedeliveryTestTransport : IMessageTransport, ITransportRedeliveryScheduler
    {
        public ITransportCapabilities Capabilities { get; } = new TransportCapabilities
        {
            PublisherConfirms = true,
            DelayedRedelivery = true,
            MessagingSystem = "delayed_test",
        };
        public ITransportPublisher Publisher { get; } = new NoOpTransportPublisher();
        public IEndpointProvisioner Provisioner { get; } = new NoOpProvisioner();

        public Task Start(string transportName, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task Stop(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler) => new NoOpConsumer(endpoint);
        public Task ScheduleRedelivery(TransportMessage message, TimeSpan delay, int redeliveryCount, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        private sealed class NoOpTransportPublisher : ITransportPublisher
        {
            public Task<TransportPublishResult> Publish(MessageEnvelope envelope, CancellationToken cancellationToken = default) =>
                Task.FromResult(new TransportPublishResult(true, true));
            public Task<TransportPublishResult> Send(MessageEnvelope envelope, string destination, CancellationToken cancellationToken = default) =>
                Task.FromResult(new TransportPublishResult(true, true));
        }

        private sealed class NoOpProvisioner : IEndpointProvisioner
        {
            public Task Provision(EndpointDefinition endpoint, CancellationToken cancellationToken = default) => Task.CompletedTask;
        }

        private sealed class NoOpConsumer(EndpointDefinition endpoint) : ITransportConsumer
        {
            public EndpointDefinition Endpoint => endpoint;
            public Task Start(CancellationToken cancellationToken = default) => Task.CompletedTask;
            public Task Stop(CancellationToken cancellationToken = default) => Task.CompletedTask;
            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }
    }

    private sealed class SimulatedDeadlockException(string message) : Exception(message);

    private sealed class TimerTrackingTimeProvider(TimeProvider inner, Action<TimeSpan> onTimerCreated) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => inner.GetUtcNow();
        public override long GetTimestamp() => inner.GetTimestamp();
        public override long TimestampFrequency => inner.TimestampFrequency;
        public override TimeZoneInfo LocalTimeZone => inner.LocalTimeZone;

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = inner.CreateTimer(callback, state, dueTime, period);
            onTimerCreated(dueTime);
            return timer;
        }
    }

    private sealed class StubContractRegistry(params MessageContract[] contracts) : IMessageContractRegistry
    {
        public IReadOnlyCollection<MessageContract> Contracts => contracts;

        public bool TryGetByType(Type clrType, [System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out MessageContract? contract)
        {
            contract = contracts.FirstOrDefault(c => c.ClrType == clrType);
            return contract is not null;
        }

        public bool TryGetByName(string name, int version, [System.Diagnostics.CodeAnalysis.NotNullWhen(true)] out MessageContract? contract)
        {
            contract = contracts.FirstOrDefault(c => c.Id.Name == name && c.Id.Version == version);
            return contract is not null;
        }
    }
}
