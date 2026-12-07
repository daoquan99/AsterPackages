using System.Collections.Concurrent;
using System.Data.Common;
using System.Diagnostics.Metrics;
using System.Text;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Transport;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;

namespace Aster.Messaging.Persistence.EFCore.Tests;

public sealed class DispatcherMarkRetryUnitTests
{
    [Fact]
    public async Task Dispatcher_BatchMark_TransientFailuresThenSucceeds_MarksOnceWithoutRepublish()
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 7, 10, 0, 0, TimeSpan.Zero));
        var store = new RetryStubOutboxStore(fakeTime);
        for (var i = 0; i < 4; i++)
        {
            store.EnqueuePending($"msg-batch-{i}");
        }

        var markAttempts = 0;
        store.OnMarkPublishedBatch = (deliveries, ct) =>
        {
            var attempt = Interlocked.Increment(ref markAttempts);
            if (attempt == 1)
            {
                throw new FakeTransientDbException("transient sql timeout");
            }

            if (attempt == 2)
            {
                throw new TimeoutException("transient connection drop");
            }

            if (attempt == 3)
            {
                throw new OperationCanceledException("simulated per-attempt SQL timeout");
            }

            return Task.FromResult<IReadOnlyList<Guid>>(store.CommitBatchPublished(deliveries));
        };

        var transport = new StubTransportPublisher();
        var logger = new TestLogger<OutboxDispatcher>();
        using var telemetry = new OutboxDispatcherTelemetry(enabled: true);
        using var dispatcher = new OutboxDispatcher(
            store,
            transport,
            new StubTopology(),
            new StartedBusState(),
            Options.Create(new OutboxDispatcherOptions
            {
                BatchSize = 10,
                LeaseDuration = TimeSpan.FromSeconds(20),
                PublishTimeout = TimeSpan.FromSeconds(5),
                MaxPublishConcurrency = 4,
            }),
            logger,
            fakeTime,
            telemetry: telemetry);

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var runTask = dispatcher.RunOnceAsync(cts.Token);
        await DriveFakeTimeUntilAsync(fakeTime, runTask, TimeSpan.FromMilliseconds(150), cts.Token);

        var processed = await runTask;
        Assert.Equal(4, processed);
        Assert.Equal(4, markAttempts);
        Assert.Equal(4, transport.PublishedMessageIds.Count);
        Assert.Equal(4, store.PublishedDeliveryIds.Count);
        Assert.Equal(0, store.RescheduleCalls);
        Assert.Equal(0, store.ReleaseLeaseCalls);
        Assert.DoesNotContain(logger.Entries, e => e.EventId.Id == 3061);
    }

    [Fact]
    public async Task Dispatcher_SingleMark_TransientFailuresThenSucceeds_MarksOnceWithoutRepublish()
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 7, 10, 5, 0, TimeSpan.Zero));
        var store = new RetryStubOutboxStore(fakeTime);
        store.EnqueuePending("msg-single-1");

        var markAttempts = 0;
        store.OnMarkPublished = (deliveryId, leaseToken, ct) =>
        {
            var attempt = Interlocked.Increment(ref markAttempts);
            if (attempt == 1)
            {
                throw new FakeTransientDbException("transient SQL 1205/pool error");
            }

            if (attempt == 2)
            {
                throw new TimeoutException("transient SQL command timeout");
            }

            return Task.FromResult(store.CommitSinglePublished(deliveryId, leaseToken));
        };

        var transport = new StubTransportPublisher();
        var logger = new TestLogger<OutboxDispatcher>();
        using var telemetry = new OutboxDispatcherTelemetry(enabled: true);
        using var dispatcher = new OutboxDispatcher(
            store,
            transport,
            new StubTopology(),
            new StartedBusState(),
            Options.Create(new OutboxDispatcherOptions
            {
                BatchSize = 10,
                LeaseDuration = TimeSpan.FromSeconds(20),
                PublishTimeout = TimeSpan.FromSeconds(5),
                MaxPublishConcurrency = 1,
            }),
            logger,
            fakeTime,
            telemetry: telemetry);

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var runTask = dispatcher.RunOnceAsync(cts.Token);
        await DriveFakeTimeUntilAsync(fakeTime, runTask, TimeSpan.FromMilliseconds(150), cts.Token);

        var processed = await runTask;
        Assert.Equal(1, processed);
        Assert.Equal(3, markAttempts);
        Assert.Single(transport.PublishedMessageIds);
        Assert.Single(store.PublishedDeliveryIds);
        Assert.Equal(0, store.RescheduleCalls);
        Assert.Equal(0, store.ReleaseLeaseCalls);
        Assert.DoesNotContain(logger.Entries, e => e.EventId.Id == 2002);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task Dispatcher_MarkFailsPastLeaseBudget_GivesUpLogsOnceEmitsMetricsAndLeavesLeaseUntouched(int concurrency)
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 7, 10, 10, 0, TimeSpan.Zero));
        var store = new RetryStubOutboxStore(fakeTime);
        store.EnqueuePending("secret-payload-msg-1", secretBody: "ASTER-PAYLOAD-SENTINEL");

        var markAttempts = 0;
        store.OnMarkPublished = (_, _, _) =>
        {
            Interlocked.Increment(ref markAttempts);
            throw new FakeTransientDbException("persistent SQL outage ASTER-SECRET-SENTINEL");
        };
        store.OnMarkPublishedBatch = (_, _) =>
        {
            Interlocked.Increment(ref markAttempts);
            throw new FakeTransientDbException("persistent SQL outage ASTER-SECRET-SENTINEL");
        };

        long retryMetric = 0;
        long failureMetric = 0;
        long leaseLostDispatched = 0;
        using var telemetry = new OutboxDispatcherTelemetry(enabled: true);
        using var meterListener = new MeterListener();
        meterListener.InstrumentPublished = (instrument, listener) =>
        {
            if (ReferenceEquals(instrument.Meter, telemetry.Meter))
            {
                listener.EnableMeasurementEvents(instrument);
            }
        };
        meterListener.SetMeasurementEventCallback<long>((instrument, measurement, tags, _) =>
        {
            if (instrument.Name == "aster.messaging.outbox.mark_retries")
            {
                Interlocked.Add(ref retryMetric, measurement);
            }
            else if (instrument.Name == "aster.messaging.outbox.mark_failures")
            {
                Interlocked.Add(ref failureMetric, measurement);
            }
            else if (instrument.Name == "aster.messaging.outbox.dispatched")
            {
                foreach (var tag in tags)
                {
                    if (tag.Key == "outcome" && string.Equals(tag.Value?.ToString(), "lease_lost", StringComparison.Ordinal))
                    {
                        Interlocked.Add(ref leaseLostDispatched, measurement);
                    }
                }
            }
        });
        meterListener.Start();

        var transport = new StubTransportPublisher();
        var logger = new TestLogger<OutboxDispatcher>();
        var startTs = fakeTime.GetTimestamp();

        using var dispatcher = new OutboxDispatcher(
            store,
            transport,
            new StubTopology(),
            new StartedBusState(),
            Options.Create(new OutboxDispatcherOptions
            {
                BatchSize = 10,
                LeaseDuration = TimeSpan.FromSeconds(10),
                PublishTimeout = TimeSpan.FromSeconds(4),
                MaxPublishConcurrency = concurrency,
            }),
            logger,
            fakeTime,
            telemetry: telemetry);

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var runTask = dispatcher.RunOnceAsync(cts.Token);
        await DriveFakeTimeUntilAsync(fakeTime, runTask, TimeSpan.FromMilliseconds(100), cts.Token);
        await runTask;

        var totalElapsed = fakeTime.GetElapsedTime(startTs);
        Assert.True(markAttempts >= 2, $"Expected at least 2 mark attempts before budget exhaustion, saw {markAttempts}.");
        Assert.True(totalElapsed <= TimeSpan.FromSeconds(10), $"Retry loop exceeded LeaseDuration (elapsed {totalElapsed}).");

        Assert.Equal(0, store.RescheduleCalls);
        Assert.Equal(0, store.ReleaseLeaseCalls);
        Assert.Equal(0, store.DeadLetterCalls);
        Assert.Empty(store.PublishedDeliveryIds);

        var expectedEventId = concurrency == 1 ? 2002 : 3061;
        var failureLog = Assert.Single(logger.Entries, e => e.EventId.Id == expectedEventId);
        Assert.Contains("lease_budget_exhausted", failureLog.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("ASTER-SECRET-SENTINEL", failureLog.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("ASTER-PAYLOAD-SENTINEL", failureLog.Message, StringComparison.Ordinal);

        Assert.True(Interlocked.Read(ref retryMetric) >= 1, "Expected mark retry metric > 0.");
        Assert.Equal(1, Interlocked.Read(ref failureMetric));
        Assert.Equal(1, Interlocked.Read(ref leaseLostDispatched));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task Dispatcher_Mark_PreviousAttemptCommittedBeforeTimeout_RetryHandlesLostIdsCleanly(int concurrency)
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 7, 10, 15, 0, TimeSpan.Zero));
        var store = new RetryStubOutboxStore(fakeTime);
        store.EnqueuePending("msg-committed-before-timeout");

        var attempts = 0;
        store.OnMarkPublished = (id, token, ct) =>
        {
            if (Interlocked.Increment(ref attempts) == 1)
            {
                Assert.True(store.CommitSinglePublished(id, token));
                throw new TimeoutException("client timed out after server commit");
            }

            return Task.FromResult(store.CommitSinglePublished(id, token));
        };
        store.OnMarkPublishedBatch = (refs, ct) =>
        {
            if (Interlocked.Increment(ref attempts) == 1)
            {
                var lost = store.CommitBatchPublished(refs);
                Assert.Empty(lost);
                throw new TimeoutException("client timed out after server commit");
            }

            return Task.FromResult<IReadOnlyList<Guid>>(store.CommitBatchPublished(refs));
        };

        var transport = new StubTransportPublisher();
        var logger = new TestLogger<OutboxDispatcher>();
        using var dispatcher = new OutboxDispatcher(
            store,
            transport,
            new StubTopology(),
            new StartedBusState(),
            Options.Create(new OutboxDispatcherOptions
            {
                BatchSize = 10,
                LeaseDuration = TimeSpan.FromSeconds(15),
                PublishTimeout = TimeSpan.FromSeconds(5),
                MaxPublishConcurrency = concurrency,
            }),
            logger,
            fakeTime);

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var runTask = dispatcher.RunOnceAsync(cts.Token);
        await DriveFakeTimeUntilAsync(fakeTime, runTask, TimeSpan.FromMilliseconds(150), cts.Token);
        await runTask;

        Assert.Equal(2, attempts);
        Assert.Single(store.PublishedDeliveryIds);
        Assert.Equal(0, store.RescheduleCalls);
        Assert.DoesNotContain(logger.Entries, e => e.EventId.Id is 2002 or 3061);
    }

    [Fact]
    public async Task Dispatcher_MarkRetry_HonorsHostShutdownCancellationImmediately()
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 7, 10, 20, 0, TimeSpan.Zero));
        var store = new RetryStubOutboxStore(fakeTime);
        store.EnqueuePending("msg-shutdown-1");

        using var shutdownCts = new CancellationTokenSource();
        var attempts = 0;
        store.OnMarkPublishedBatch = (_, _) =>
        {
            Interlocked.Increment(ref attempts);
            shutdownCts.Cancel();
            throw new FakeTransientDbException("transient error during shutdown");
        };

        var logger = new TestLogger<OutboxDispatcher>();
        using var dispatcher = new OutboxDispatcher(
            store,
            new StubTransportPublisher(),
            new StubTopology(),
            new StartedBusState(),
            Options.Create(new OutboxDispatcherOptions
            {
                BatchSize = 10,
                LeaseDuration = TimeSpan.FromSeconds(30),
                PublishTimeout = TimeSpan.FromSeconds(5),
                MaxPublishConcurrency = 4,
            }),
            logger,
            fakeTime);

        var runTask = dispatcher.RunOnceAsync(shutdownCts.Token);
        await runTask.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(1, attempts);
        Assert.Equal(0, store.RescheduleCalls);
        var failureLog = Assert.Single(logger.Entries, e => e.EventId.Id == 3061);
        Assert.Contains("shutdown_cancelled", failureLog.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Dispatcher_BatchMark_PerAttemptTimeoutDerivedFromRemainingLease()
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 7, 10, 25, 0, TimeSpan.Zero));
        var store = new RetryStubOutboxStore(fakeTime);
        store.EnqueuePending("msg-derived-timeout-1");

        var attempt1CancelledAt = TimeSpan.Zero;
        var markStart = DateTimeOffset.MinValue;
        var attempts = 0;

        store.OnMarkPublishedBatch = async (refs, ct) =>
        {
            var attempt = Interlocked.Increment(ref attempts);
            if (attempt == 1)
            {
                markStart = fakeTime.GetUtcNow();
                try
                {
                    await Task.Delay(Timeout.InfiniteTimeSpan, ct);
                }
                catch (OperationCanceledException)
                {
                    attempt1CancelledAt = fakeTime.GetUtcNow() - markStart;
                    throw;
                }
            }

            return store.CommitBatchPublished(refs);
        };

        var transport = new StubTransportPublisher
        {
            OnPublish = () => fakeTime.Advance(TimeSpan.FromSeconds(5)),
        };

        using var dispatcher = new OutboxDispatcher(
            store,
            transport,
            new StubTopology(),
            new StartedBusState(),
            Options.Create(new OutboxDispatcherOptions
            {
                BatchSize = 10,
                LeaseDuration = TimeSpan.FromSeconds(12),
                PublishTimeout = TimeSpan.FromSeconds(8),
                MaxPublishConcurrency = 4,
            }),
            new TestLogger<OutboxDispatcher>(),
            fakeTime);

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var runTask = dispatcher.RunOnceAsync(cts.Token);
        await DriveFakeTimeUntilAsync(fakeTime, runTask, TimeSpan.FromMilliseconds(200), cts.Token);
        await runTask;

        // With 12s lease and 5s spent publishing, remaining budget is ~5.8s, so attempt 1 timeout must be
        // strictly below hardcoded 5s CompletionTimeout (~1.9s derived from remaining lease), allowing attempt 2 to succeed.
        Assert.Equal(2, attempts);
        Assert.Single(store.PublishedDeliveryIds);
        Assert.True(
            attempt1CancelledAt > TimeSpan.Zero && attempt1CancelledAt < TimeSpan.FromSeconds(4.5),
            $"Expected derived per-attempt timeout < 4.5s, observed {attempt1CancelledAt}.");
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task Dispatcher_MarkRetry_ShutdownCancellationDuringBackoff_StopsImmediately(int concurrency)
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 7, 10, 30, 0, TimeSpan.Zero));
        var store = new RetryStubOutboxStore(fakeTime);
        store.EnqueuePending("msg-cancel-backoff");

        using var shutdownCts = new CancellationTokenSource();
        var attempts = 0;
        var firstFailed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        store.OnMarkPublished = (_, _, _) =>
        {
            Interlocked.Increment(ref attempts);
            firstFailed.TrySetResult();
            throw new FakeTransientDbException("transient error");
        };
        store.OnMarkPublishedBatch = (_, _) =>
        {
            Interlocked.Increment(ref attempts);
            firstFailed.TrySetResult();
            throw new FakeTransientDbException("transient error");
        };

        var logger = new TestLogger<OutboxDispatcher>();
        using var dispatcher = new OutboxDispatcher(
            store,
            new StubTransportPublisher(),
            new StubTopology(),
            new StartedBusState(),
            Options.Create(new OutboxDispatcherOptions
            {
                BatchSize = 10,
                LeaseDuration = TimeSpan.FromSeconds(30),
                PublishTimeout = TimeSpan.FromSeconds(5),
                MaxPublishConcurrency = concurrency,
            }),
            logger,
            fakeTime);

        var runTask = dispatcher.RunOnceAsync(shutdownCts.Token);
        await firstFailed.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await Task.Delay(20);
        shutdownCts.Cancel();

        await runTask.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(1, attempts);
        Assert.Equal(0, store.RescheduleCalls);
        var expectedEventId = concurrency == 1 ? 2002 : 3061;
        var failureLog = Assert.Single(logger.Entries, e => e.EventId.Id == expectedEventId);
        Assert.Contains("shutdown_cancelled", failureLog.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task Dispatcher_Mark_NonTransientError_DoesNotRetryAndLogsOnce(int concurrency)
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 7, 10, 35, 0, TimeSpan.Zero));
        var store = new RetryStubOutboxStore(fakeTime);
        store.EnqueuePending("msg-nontransient-1");

        var attempts = 0;
        store.OnMarkPublished = (_, _, _) =>
        {
            Interlocked.Increment(ref attempts);
            throw new InvalidOperationException("ASTER-SECRET-SENTINEL contract error");
        };
        store.OnMarkPublishedBatch = (_, _) =>
        {
            Interlocked.Increment(ref attempts);
            throw new InvalidOperationException("ASTER-SECRET-SENTINEL contract error");
        };

        var logger = new TestLogger<OutboxDispatcher>();
        using var dispatcher = new OutboxDispatcher(
            store,
            new StubTransportPublisher(),
            new StubTopology(),
            new StartedBusState(),
            Options.Create(new OutboxDispatcherOptions
            {
                BatchSize = 10,
                LeaseDuration = TimeSpan.FromSeconds(30),
                PublishTimeout = TimeSpan.FromSeconds(5),
                MaxPublishConcurrency = concurrency,
            }),
            logger,
            fakeTime);

        var processed = await dispatcher.RunOnceAsync(CancellationToken.None);

        Assert.Equal(1, processed);
        Assert.Equal(1, attempts);
        Assert.Equal(0, store.RescheduleCalls);
        var expectedEventId = concurrency == 1 ? 2002 : 3061;
        var failureLog = Assert.Single(logger.Entries, e => e.EventId.Id == expectedEventId);
        Assert.Contains("non_transient_error", failureLog.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("ASTER-SECRET-SENTINEL", failureLog.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task Dispatcher_Mark_SmallPositiveRemainingBudget_UsesMinAttemptFloorAndReportsMarkDuration(int concurrency)
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 7, 10, 40, 0, TimeSpan.Zero));
        var store = new RetryStubOutboxStore(fakeTime);
        store.EnqueuePending("msg-small-budget-1");

        var attempts = 0;
        store.OnMarkPublished = async (id, token, ct) =>
        {
            Interlocked.Increment(ref attempts);
            await Task.Delay(TimeSpan.FromMilliseconds(50), fakeTime, ct);
            return store.CommitSinglePublished(id, token);
        };
        store.OnMarkPublishedBatch = async (refs, ct) =>
        {
            Interlocked.Increment(ref attempts);
            await Task.Delay(TimeSpan.FromMilliseconds(50), fakeTime, ct);
            return store.CommitBatchPublished(refs);
        };

        var transport = new StubTransportPublisher
        {
            // Lease=12s, PublishTimeout=5s -> safetyMargin<=2s; advancing 9.99s leaves ~10ms remainingBudget (<250ms floor).
            OnPublish = () => fakeTime.Advance(TimeSpan.FromMilliseconds(9_990)),
        };

        var logger = new TestLogger<OutboxDispatcher>();
        using var dispatcher = new OutboxDispatcher(
            store,
            transport,
            new StubTopology(),
            new StartedBusState(),
            Options.Create(new OutboxDispatcherOptions
            {
                BatchSize = 10,
                LeaseDuration = TimeSpan.FromSeconds(12),
                PublishTimeout = TimeSpan.FromSeconds(5),
                MaxPublishConcurrency = concurrency,
            }),
            logger,
            fakeTime);

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var runTask = dispatcher.RunOnceAsync(cts.Token);
        await DriveFakeTimeUntilAsync(fakeTime, runTask, TimeSpan.FromMilliseconds(10), cts.Token);
        var processed = await runTask;

        Assert.Equal(1, processed);
        Assert.Equal(1, attempts);
        Assert.Single(store.PublishedDeliveryIds);
        Assert.DoesNotContain(logger.Entries, e => e.EventId.Id is 2002 or 3061);

        var diagLog = Assert.Single(logger.Entries, e => e.EventId.Id == 3065);
        Assert.DoesNotContain("mark=0.0ms", diagLog.Message, StringComparison.Ordinal);
        Assert.Contains("mark=50.0ms", diagLog.Message, StringComparison.Ordinal);
    }

    private static async Task DriveFakeTimeUntilAsync(
        FakeTimeProvider fakeTime,
        Task targetTask,
        TimeSpan step,
        CancellationToken cancellationToken)
    {
        while (!targetTask.IsCompleted)
        {
            cancellationToken.ThrowIfCancellationRequested();
            fakeTime.Advance(step);
            await Task.Delay(5, cancellationToken).ConfigureAwait(false);
        }
    }

    private sealed class FakeTransientDbException(string message) : DbException(message);

    private sealed class RetryStubOutboxStore(FakeTimeProvider time) : IOutboxStore, IOutboxBatchStore
    {
        private readonly ConcurrentQueue<ClaimedOutboxDelivery> _pending = new();
        private readonly ConcurrentDictionary<Guid, Guid> _activeLeases = new();

        public ConcurrentBag<Guid> PublishedDeliveryIds { get; } = [];
        public int RescheduleCalls => _rescheduleCalls;
        public int ReleaseLeaseCalls => _releaseLeaseCalls;
        public int DeadLetterCalls => _deadLetterCalls;

        private int _rescheduleCalls;
        private int _releaseLeaseCalls;
        private int _deadLetterCalls;

        public Func<Guid, Guid, CancellationToken, Task<bool>>? OnMarkPublished { get; set; }
        public Func<IReadOnlyList<OutboxLeaseRef>, CancellationToken, Task<IReadOnlyList<Guid>>>? OnMarkPublishedBatch { get; set; }

        public void EnqueuePending(string messageId, string secretBody = "payload")
        {
            var deliveryId = Guid.NewGuid();
            var leaseToken = Guid.NewGuid();
            _activeLeases[deliveryId] = leaseToken;
            var env = new MessageEnvelope(
                messageId,
                "unit.retry.event",
                1,
                "application/json",
                time.GetUtcNow(),
                null,
                null,
                null,
                null,
                null,
                new Dictionary<string, string>(),
                Encoding.UTF8.GetBytes(secretBody));

            _pending.Enqueue(new ClaimedOutboxDelivery(
                deliveryId,
                leaseToken,
                1,
                "inmem",
                $"{OutboxDestinations.PublishPrefix}unit.retry.event/v1",
                null,
                env));
        }

        public bool CommitSinglePublished(Guid deliveryId, Guid leaseToken)
        {
            if (_activeLeases.TryGetValue(deliveryId, out var active)
                && active == leaseToken
                && _activeLeases.TryRemove(deliveryId, out _))
            {
                PublishedDeliveryIds.Add(deliveryId);
                return true;
            }

            return false;
        }

        public Guid[] CommitBatchPublished(IReadOnlyList<OutboxLeaseRef> refs)
        {
            var lost = new List<Guid>();
            foreach (var r in refs)
            {
                if (!CommitSinglePublished(r.DeliveryId, r.LeaseToken))
                {
                    lost.Add(r.DeliveryId);
                }
            }

            return [.. lost];
        }

        public Task<IReadOnlyList<ClaimedOutboxDelivery>> Claim(
            int batchSize,
            TimeSpan leaseDuration,
            IReadOnlyCollection<string> transportNames,
            CancellationToken cancellationToken = default)
        {
            var list = new List<ClaimedOutboxDelivery>();
            while (list.Count < batchSize && _pending.TryDequeue(out var item))
            {
                list.Add(item);
            }

            return Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>(list);
        }

        public Task<bool> MarkPublished(Guid deliveryId, Guid leaseToken, CancellationToken cancellationToken = default) =>
            OnMarkPublished is not null
                ? OnMarkPublished(deliveryId, leaseToken, cancellationToken)
                : Task.FromResult(CommitSinglePublished(deliveryId, leaseToken));

        public Task<IReadOnlyList<Guid>> MarkPublishedBatch(IReadOnlyList<OutboxLeaseRef> deliveries, CancellationToken cancellationToken = default) =>
            OnMarkPublishedBatch is not null
                ? OnMarkPublishedBatch(deliveries, cancellationToken)
                : Task.FromResult<IReadOnlyList<Guid>>(CommitBatchPublished(deliveries));

        public Task<bool> Reschedule(Guid deliveryId, Guid leaseToken, TimeSpan delay, string error, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _rescheduleCalls);
            return Task.FromResult(true);
        }

        public Task<bool> MarkDeadLettered(Guid deliveryId, Guid leaseToken, string error, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _deadLetterCalls);
            return Task.FromResult(true);
        }

        public Task<bool> ReleaseLease(Guid deliveryId, Guid leaseToken, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _releaseLeaseCalls);
            return Task.FromResult(true);
        }
    }

    private sealed class StubTransportPublisher : ITransportEnvelopePublisher, ITransportEnvelopeBatchPublisher
    {
        public ConcurrentQueue<string> PublishedMessageIds { get; } = new();
        public Action? OnPublish { get; set; }

        public bool SupportsNativeBatch(string transportName) => true;

        public Task<TransportPublishResult> Publish(string transportName, MessageEnvelope envelope, CancellationToken cancellationToken = default)
        {
            OnPublish?.Invoke();
            PublishedMessageIds.Enqueue(envelope.MessageId);
            return Task.FromResult(new TransportPublishResult(true, true));
        }

        public Task<TransportPublishResult> Send(string transportName, string destination, MessageEnvelope envelope, CancellationToken cancellationToken = default)
        {
            OnPublish?.Invoke();
            PublishedMessageIds.Enqueue(envelope.MessageId);
            return Task.FromResult(new TransportPublishResult(true, true));
        }

        public Task<IReadOnlyList<TransportBatchResult>> PublishBatch(string transportName, IReadOnlyList<TransportBatchItem> items, CancellationToken cancellationToken = default)
        {
            OnPublish?.Invoke();
            var results = new TransportBatchResult[items.Count];
            for (var i = 0; i < items.Count; i++)
            {
                PublishedMessageIds.Enqueue(items[i].Envelope.MessageId);
                results[i] = new TransportBatchResult(new TransportPublishResult(true, true));
            }

            return Task.FromResult<IReadOnlyList<TransportBatchResult>>(results);
        }
    }

    private sealed class StubTopology : IMessagingTopology
    {
        public string DefaultTransport => "inmem";
        public IReadOnlyList<string> Transports => ["inmem"];
        public IReadOnlyList<EndpointDefinition> Endpoints => [];
        public IReadOnlyDictionary<string, Type> EndpointConsumers => new Dictionary<string, Type>();
    }

    private sealed class StartedBusState : IMessageBusState
    {
        public bool IsStarted => true;
        public Task WhenStarted(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public ITransportCapabilities GetTransportCapabilities(string transportName) =>
            new TransportCapabilities
            {
                PublisherConfirms = true,
                MessagingSystem = "inmem",
            };
        public TransportHealth GetTransportHealth(string transportName) =>
            new(TransportHealthStatus.Healthy, "connected");
    }

    private sealed class TestLogger<T> : ILogger<T>
    {
        public ConcurrentQueue<(LogLevel Level, EventId EventId, string Message)> Entries { get; } = new();
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;
        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            Entries.Enqueue((logLevel, eventId, formatter(state, exception)));
        }
    }
}
