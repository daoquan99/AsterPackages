using System.Collections.Concurrent;
using System.Data.Common;
using System.Diagnostics.Metrics;
using System.Net.Sockets;
using System.Reflection;
using System.Reflection.Emit;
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
        var trackedTime = new TrackingFakeTimeProvider(fakeTime);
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
            trackedTime,
            telemetry: telemetry);

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var runTask = dispatcher.RunOnceAsync(cts.Token);
        await DriveFakeTimeUntilAsync(trackedTime, runTask, cts.Token);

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
        var trackedTime = new TrackingFakeTimeProvider(fakeTime);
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
            trackedTime,
            telemetry: telemetry);

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var runTask = dispatcher.RunOnceAsync(cts.Token);
        await DriveFakeTimeUntilAsync(trackedTime, runTask, cts.Token);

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
        long completionFailedDispatched = 0;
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
                    if (tag.Key == "outcome")
                    {
                        if (string.Equals(tag.Value?.ToString(), "completion_failed", StringComparison.Ordinal))
                        {
                            Interlocked.Add(ref completionFailedDispatched, measurement);
                        }
                        else if (string.Equals(tag.Value?.ToString(), "lease_lost", StringComparison.Ordinal))
                        {
                            Interlocked.Add(ref leaseLostDispatched, measurement);
                        }
                    }
                }
            }
        });
        meterListener.Start();

        var transport = new StubTransportPublisher();
        var logger = new TestLogger<OutboxDispatcher>();
        var startTs = fakeTime.GetTimestamp();

        var trackedTime = new TrackingFakeTimeProvider(fakeTime);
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
            trackedTime,
            telemetry: telemetry);

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var runTask = dispatcher.RunOnceAsync(cts.Token);
        await DriveFakeTimeUntilAsync(trackedTime, runTask, cts.Token);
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
        Assert.Equal(1, Interlocked.Read(ref completionFailedDispatched));
        Assert.Equal(0, Interlocked.Read(ref leaseLostDispatched));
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

        long unknownOutcomeMetric = 0;
        long leaseLostMetric = 0;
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
            if (instrument.Name == "aster.messaging.outbox.dispatched")
            {
                foreach (var tag in tags)
                {
                    if (tag.Key == "outcome")
                    {
                        if (string.Equals(tag.Value?.ToString(), "mark_outcome_unknown", StringComparison.Ordinal))
                        {
                            Interlocked.Add(ref unknownOutcomeMetric, measurement);
                        }
                        else if (string.Equals(tag.Value?.ToString(), "lease_lost", StringComparison.Ordinal))
                        {
                            Interlocked.Add(ref leaseLostMetric, measurement);
                        }
                    }
                }
            }
        });
        meterListener.Start();

        var transport = new StubTransportPublisher();
        var logger = new TestLogger<OutboxDispatcher>();
        var trackedTime = new TrackingFakeTimeProvider(fakeTime);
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
            trackedTime,
            telemetry: telemetry);

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var runTask = dispatcher.RunOnceAsync(cts.Token);
        await DriveFakeTimeUntilAsync(trackedTime, runTask, cts.Token);
        await runTask;

        Assert.Equal(2, attempts);
        Assert.Single(store.PublishedDeliveryIds);
        Assert.Equal(0, store.RescheduleCalls);
        Assert.DoesNotContain(logger.Entries, e => e.EventId.Id is 2001 or 2002 or 3061 or 3062);

        var expectedEventId = concurrency == 1 ? 3066 : 3067;
        Assert.Single(logger.Entries, e => e.EventId.Id == expectedEventId);
        Assert.Equal(1, Interlocked.Read(ref unknownOutcomeMetric));
        Assert.Equal(0, Interlocked.Read(ref leaseLostMetric));
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task Dispatcher_Mark_NonTimeoutTransientFailureThenLostLease_StillReportsLeaseLost(int concurrency)
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 7, 10, 17, 0, TimeSpan.Zero));
        var store = new RetryStubOutboxStore(fakeTime);
        store.EnqueuePending("msg-real-lease-lost");

        var attempts = 0;
        store.OnMarkPublished = (_, _, _) =>
        {
            if (Interlocked.Increment(ref attempts) == 1)
            {
                throw new FakeTransientDbException("transient deadlock (rolled back server-side)");
            }

            return Task.FromResult(false);
        };
        store.OnMarkPublishedBatch = (refs, _) =>
        {
            if (Interlocked.Increment(ref attempts) == 1)
            {
                throw new FakeTransientDbException("transient deadlock (rolled back server-side)");
            }

            return Task.FromResult<IReadOnlyList<Guid>>(refs.Select(static r => r.DeliveryId).ToArray());
        };

        long unknownOutcomeMetric = 0;
        long leaseLostMetric = 0;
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
            if (instrument.Name == "aster.messaging.outbox.dispatched")
            {
                foreach (var tag in tags)
                {
                    if (tag.Key == "outcome")
                    {
                        if (string.Equals(tag.Value?.ToString(), "mark_outcome_unknown", StringComparison.Ordinal))
                        {
                            Interlocked.Add(ref unknownOutcomeMetric, measurement);
                        }
                        else if (string.Equals(tag.Value?.ToString(), "lease_lost", StringComparison.Ordinal))
                        {
                            Interlocked.Add(ref leaseLostMetric, measurement);
                        }
                    }
                }
            }
        });
        meterListener.Start();

        var logger = new TestLogger<OutboxDispatcher>();
        var trackedTime = new TrackingFakeTimeProvider(fakeTime);
        using var dispatcher = new OutboxDispatcher(
            store,
            new StubTransportPublisher(),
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
            trackedTime,
            telemetry: telemetry);

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var runTask = dispatcher.RunOnceAsync(cts.Token);
        await DriveFakeTimeUntilAsync(trackedTime, runTask, cts.Token);
        await runTask;

        Assert.Equal(2, attempts);
        var expectedEventId = concurrency == 1 ? 2001 : 3062;
        Assert.Single(logger.Entries, e => e.EventId.Id == expectedEventId);
        Assert.DoesNotContain(logger.Entries, e => e.EventId.Id is 3066 or 3067);
        Assert.Equal(0, Interlocked.Read(ref unknownOutcomeMetric));
        Assert.Equal(1, Interlocked.Read(ref leaseLostMetric));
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

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task Dispatcher_Mark_SlowStoreWith3sBudgetRemaining_UsesFullCompletionTimeoutAndSucceeds(int concurrency)
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 7, 10, 25, 0, TimeSpan.Zero));
        var store = new RetryStubOutboxStore(fakeTime);
        store.EnqueuePending("msg-slow-mark-near-budget-1");

        var attempts = 0;
        var cancelledByTimeout = false;
        var markStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        store.OnMarkPublished = async (id, token, ct) =>
        {
            Interlocked.Increment(ref attempts);
            var delayTask = Task.Delay(TimeSpan.FromSeconds(2), fakeTime, ct);
            markStarted.TrySetResult();
            try
            {
                await delayTask;
            }
            catch (OperationCanceledException)
            {
                cancelledByTimeout = true;
                throw;
            }

            return store.CommitSinglePublished(id, token);
        };
        store.OnMarkPublishedBatch = async (refs, ct) =>
        {
            Interlocked.Increment(ref attempts);
            var delayTask = Task.Delay(TimeSpan.FromSeconds(2), fakeTime, ct);
            markStarted.TrySetResult();
            try
            {
                await delayTask;
            }
            catch (OperationCanceledException)
            {
                cancelledByTimeout = true;
                throw;
            }

            return store.CommitBatchPublished(refs);
        };

        var transport = new StubTransportPublisher
        {
            // Lease=12s, PublishTimeout=5s -> safetyMargin=2s (single) / 1.2s (batch).
            // Advancing 7s (single) / 7.8s (batch) leaves ~3s remainingBudget (< 5s), where old budget/3 (~1s) would cancel a 2s UPDATE.
            OnPublish = () => fakeTime.Advance(TimeSpan.FromMilliseconds(concurrency == 1 ? 7_000 : 7_800)),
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
        await markStarted.Task.WaitAsync(cts.Token);
        fakeTime.Advance(TimeSpan.FromSeconds(2));
        var processed = await runTask.WaitAsync(cts.Token);

        Assert.Equal(1, processed);
        Assert.Equal(1, attempts);
        Assert.False(cancelledByTimeout, "2s SQL mark should succeed under fixed 5s CompletionTimeout with ~3s budget remaining.");
        Assert.Single(store.PublishedDeliveryIds);
        Assert.Single(transport.PublishedMessageIds);
        Assert.DoesNotContain(logger.Entries, e => e.EventId.Id is 2001 or 2002 or 3061 or 3062);
    }

    [Fact]
    public async Task Dispatcher_BatchMark_HungAttemptReceivesFullCompletionTimeout_AndDoesNotStartRetryPastBudget()
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 7, 10, 27, 0, TimeSpan.Zero));
        var store = new RetryStubOutboxStore(fakeTime);
        store.EnqueuePending("msg-full-completion-timeout-1");

        var attempt1CancelledAt = TimeSpan.Zero;
        var markStart = DateTimeOffset.MinValue;
        var attempts = 0;
        CancellationToken attempt1Ct = default;
        var attempt1Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var attempt1Cancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        store.OnMarkPublishedBatch = async (refs, ct) =>
        {
            Interlocked.Increment(ref attempts);
            markStart = fakeTime.GetUtcNow();
            attempt1Ct = ct;
            var delayTask = Task.Delay(Timeout.InfiniteTimeSpan, ct);
            attempt1Started.TrySetResult();
            try
            {
                await delayTask;
            }
            catch (OperationCanceledException)
            {
                attempt1CancelledAt = fakeTime.GetUtcNow() - markStart;
                attempt1Cancelled.TrySetResult();
                throw;
            }

            return store.CommitBatchPublished(refs);
        };

        var transport = new StubTransportPublisher
        {
            // Lease=12s, batch safetyMargin=1.2s, publish=8s -> remainingBudget=2.8s.
            // Attempt 1 still receives full 5s CompletionTimeout; once it expires at 13s (> 10.8s budget), no retry starts.
            OnPublish = () => fakeTime.Advance(TimeSpan.FromSeconds(8)),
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
                MaxPublishConcurrency = 4,
            }),
            logger,
            fakeTime);

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var runTask = dispatcher.RunOnceAsync(cts.Token);
        await attempt1Started.Task.WaitAsync(cts.Token);

        // Verify attempt 1 remains uncanceled past the 2.8s remaining budget right up to 4.999s.
        fakeTime.Advance(TimeSpan.FromMilliseconds(4_999));
        Assert.False(attempt1Ct.IsCancellationRequested, "Hung attempt must receive full 5s CompletionTimeout.");
        Assert.False(runTask.IsCompleted);

        // Fire the exact 5s CompletionTimeout without any concurrent poller advancing fakeTime past 5s.
        fakeTime.Advance(TimeSpan.FromMilliseconds(1));
        Assert.True(attempt1Ct.IsCancellationRequested);
        await attempt1Cancelled.Task.WaitAsync(cts.Token);
        await runTask.WaitAsync(cts.Token);

        Assert.Equal(1, attempts);
        Assert.Equal(TimeSpan.FromSeconds(5), attempt1CancelledAt);
        var failureLog = Assert.Single(logger.Entries, e => e.EventId.Id == 3061);
        Assert.Contains("lease_budget_exhausted", failureLog.Message, StringComparison.Ordinal);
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
    public async Task Dispatcher_Mark_PermanentDbException_DoesNotRetryAndLogsOnce(int concurrency)
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 7, 10, 36, 0, TimeSpan.Zero));
        var store = new RetryStubOutboxStore(fakeTime);
        store.EnqueuePending("msg-permanent-db-1");

        var attempts = 0;
        store.OnMarkPublished = (_, _, _) =>
        {
            Interlocked.Increment(ref attempts);
            throw new FakeTransientDbException("permission denied / invalid object", isTransient: false);
        };
        store.OnMarkPublishedBatch = (_, _) =>
        {
            Interlocked.Increment(ref attempts);
            throw new FakeTransientDbException("permission denied / invalid object", isTransient: false);
        };

        long retryMetric = 0;
        long failureMetric = 0;
        using var telemetry = new OutboxDispatcherTelemetry(enabled: true);
        using var meterListener = new MeterListener();
        meterListener.InstrumentPublished = (instrument, listener) =>
        {
            if (ReferenceEquals(instrument.Meter, telemetry.Meter))
            {
                listener.EnableMeasurementEvents(instrument);
            }
        };
        meterListener.SetMeasurementEventCallback<long>((instrument, measurement, _, _) =>
        {
            if (instrument.Name == "aster.messaging.outbox.mark_retries")
            {
                Interlocked.Add(ref retryMetric, measurement);
            }
            else if (instrument.Name == "aster.messaging.outbox.mark_failures")
            {
                Interlocked.Add(ref failureMetric, measurement);
            }
        });
        meterListener.Start();

        var logger = new TestLogger<OutboxDispatcher>();
        var trackedTime = new TrackingFakeTimeProvider(fakeTime);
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
            trackedTime,
            telemetry: telemetry);

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var runTask = dispatcher.RunOnceAsync(cts.Token);
        await DriveFakeTimeUntilAsync(trackedTime, runTask, cts.Token);
        var processed = await runTask;

        Assert.Equal(1, processed);
        Assert.Equal(1, attempts);
        Assert.Equal(0, store.RescheduleCalls);
        Assert.Equal(0, Interlocked.Read(ref retryMetric));
        Assert.Equal(1, Interlocked.Read(ref failureMetric));
        var expectedEventId = concurrency == 1 ? 2002 : 3061;
        var failureLog = Assert.Single(logger.Entries, e => e.EventId.Id == expectedEventId);
        Assert.Contains("non_transient_error", failureLog.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task Dispatcher_Mark_TransientDbAndIOException_RetriesAndSucceeds(int concurrency)
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 7, 10, 38, 0, TimeSpan.Zero));
        var store = new RetryStubOutboxStore(fakeTime);
        store.EnqueuePending("msg-transient-io-1");

        var attempts = 0;
        store.OnMarkPublished = (id, token, _) =>
        {
            var attempt = Interlocked.Increment(ref attempts);
            if (attempt == 1)
            {
                throw new IOException("Unable to read data from transport", new SocketException((int)SocketError.ConnectionReset));
            }

            if (attempt == 2)
            {
                throw new EndOfStreamException("Connection closed prematurely");
            }

            if (attempt == 3)
            {
                throw new FakeTransientDbException("transient SQL error", isTransient: true);
            }

            return Task.FromResult(store.CommitSinglePublished(id, token));
        };
        store.OnMarkPublishedBatch = (refs, _) =>
        {
            var attempt = Interlocked.Increment(ref attempts);
            if (attempt == 1)
            {
                throw new IOException("Unable to read data from transport", new SocketException((int)SocketError.ConnectionReset));
            }

            if (attempt == 2)
            {
                throw new EndOfStreamException("Connection closed prematurely");
            }

            if (attempt == 3)
            {
                throw new FakeTransientDbException("transient SQL error", isTransient: true);
            }

            return Task.FromResult<IReadOnlyList<Guid>>(store.CommitBatchPublished(refs));
        };

        var logger = new TestLogger<OutboxDispatcher>();
        var trackedTime = new TrackingFakeTimeProvider(fakeTime);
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
            trackedTime);

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var runTask = dispatcher.RunOnceAsync(cts.Token);
        await DriveFakeTimeUntilAsync(trackedTime, runTask, cts.Token);
        var processed = await runTask;

        Assert.Equal(1, processed);
        Assert.Equal(4, attempts);
        Assert.Single(store.PublishedDeliveryIds);
        Assert.DoesNotContain(logger.Entries, e => e.EventId.Id is 2002 or 3061);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task Dispatcher_Mark_BareIOExceptionWithoutTransientInner_DoesNotRetryAndLogsOnce(int concurrency)
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 7, 10, 39, 0, TimeSpan.Zero));
        var store = new RetryStubOutboxStore(fakeTime);
        store.EnqueuePending("msg-bare-io-1");

        var attempts = 0;
        store.OnMarkPublished = (_, _, _) =>
        {
            Interlocked.Increment(ref attempts);
            throw new IOException("Simulated non-socket I/O failure");
        };
        store.OnMarkPublishedBatch = (_, _) =>
        {
            Interlocked.Increment(ref attempts);
            throw new IOException("Simulated non-socket I/O failure");
        };

        var logger = new TestLogger<OutboxDispatcher>();
        var trackedTime = new TrackingFakeTimeProvider(fakeTime);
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
            trackedTime);

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var runTask = dispatcher.RunOnceAsync(cts.Token);
        await DriveFakeTimeUntilAsync(trackedTime, runTask, cts.Token);
        var processed = await runTask;

        Assert.Equal(1, processed);
        Assert.Equal(1, attempts);
        var expectedEventId = concurrency == 1 ? 2002 : 3061;
        var failureLog = Assert.Single(logger.Entries, e => e.EventId.Id == expectedEventId);
        Assert.Contains("non_transient_error", failureLog.Message, StringComparison.Ordinal);
        Assert.Contains("IOException", failureLog.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task Dispatcher_Mark_SmallPositiveRemainingBudget_UsesCompletionTimeoutAndReportsMarkDuration(int concurrency)
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 7, 10, 40, 0, TimeSpan.Zero));
        var store = new RetryStubOutboxStore(fakeTime);
        store.EnqueuePending("msg-small-budget-1");

        var attempts = 0;
        store.OnMarkPublished = (id, token, _) =>
        {
            Interlocked.Increment(ref attempts);
            fakeTime.Advance(TimeSpan.FromMilliseconds(50));
            return Task.FromResult(store.CommitSinglePublished(id, token));
        };
        store.OnMarkPublishedBatch = (refs, _) =>
        {
            Interlocked.Increment(ref attempts);
            fakeTime.Advance(TimeSpan.FromMilliseconds(50));
            return Task.FromResult<IReadOnlyList<Guid>>(store.CommitBatchPublished(refs));
        };

        var transport = new StubTransportPublisher
        {
            // Lease=12s, PublishTimeout=5s -> safetyMargin<=2s; advancing 9.99s leaves ~10ms remainingBudget.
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

        var processed = await dispatcher.RunOnceAsync(CancellationToken.None);

        Assert.Equal(1, processed);
        Assert.Equal(1, attempts);
        Assert.Single(store.PublishedDeliveryIds);
        Assert.DoesNotContain(logger.Entries, e => e.EventId.Id is 2002 or 3061);

        var diagLog = Assert.Single(logger.Entries, e => e.EventId.Id == 3065);
        Assert.Contains("mark=50.0ms", diagLog.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task Dispatcher_Mark_AggregateExceptionAndDeepChainCap_ClassifiedCorrectly(int concurrency)
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 7, 10, 45, 0, TimeSpan.Zero));
        var store = new RetryStubOutboxStore(fakeTime);
        store.EnqueuePending("msg-agg-1");
        store.EnqueuePending("msg-deep-1");

        // Case 1: AggregateException wrapping a SocketException retries cleanly and commits.
        var attempts = 0;
        store.OnMarkPublished = (id, token, _) =>
        {
            var attempt = Interlocked.Increment(ref attempts);
            if (attempt == 1)
            {
                throw new AggregateException(
                    new InvalidOperationException("wrapper"),
                    new IOException("transport reset", new SocketException((int)SocketError.ConnectionReset)));
            }

            return Task.FromResult(store.CommitSinglePublished(id, token));
        };
        store.OnMarkPublishedBatch = (refs, _) =>
        {
            var attempt = Interlocked.Increment(ref attempts);
            if (attempt == 1)
            {
                throw new AggregateException(
                    new InvalidOperationException("wrapper"),
                    new IOException("transport reset", new SocketException((int)SocketError.ConnectionReset)));
            }

            return Task.FromResult<IReadOnlyList<Guid>>(store.CommitBatchPublished(refs));
        };

        var trackedTime = new TrackingFakeTimeProvider(fakeTime);
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        using (var dispatcher = new OutboxDispatcher(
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
            new TestLogger<OutboxDispatcher>(),
            trackedTime))
        {
            var t = dispatcher.RunOnceAsync(cts.Token);
            await DriveFakeTimeUntilAsync(trackedTime, t, cts.Token);
            Assert.Equal(2, await t);
        }

        Assert.Equal(2, store.PublishedDeliveryIds.Count);
        Assert.Equal(concurrency == 1 ? 3 : 2, attempts);

        // Case 2: chain > 32 deep terminates cleanly (maxVisited cap) as non-transient without overflow or looping.
        store.EnqueuePending("msg-deep-2");
        Exception deepEx = new TimeoutException("beyond cap 32");
        for (var i = 0; i < 40; i++)
        {
            deepEx = new InvalidOperationException($"outer-{i}", deepEx);
        }

        var deepAttempts = 0;
        store.OnMarkPublished = (_, _, _) =>
        {
            Interlocked.Increment(ref deepAttempts);
            throw deepEx;
        };
        store.OnMarkPublishedBatch = (_, _) =>
        {
            Interlocked.Increment(ref deepAttempts);
            throw deepEx;
        };

        var deepLogger = new TestLogger<OutboxDispatcher>();
        using (var deepDispatcher = new OutboxDispatcher(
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
            deepLogger,
            trackedTime))
        {
            var t2 = deepDispatcher.RunOnceAsync(cts.Token);
            await DriveFakeTimeUntilAsync(trackedTime, t2, cts.Token);
            Assert.Equal(1, await t2);
        }

        Assert.Equal(1, deepAttempts);
        var expectedEventId = concurrency == 1 ? 2002 : 3061;
        var deepLog = Assert.Single(deepLogger.Entries, e => e.EventId.Id == expectedEventId);
        Assert.Contains("non_transient_error", deepLog.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task Dispatcher_Mark_PostgresSqlState_ClassifiedWithoutReflectionViaDbExceptionSqlState(int concurrency)
    {
        // Case 1: PG 57014 (query_canceled / statement timeout) with IsTransient=false -> retries and emits mark_outcome_unknown on lost lease.
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 7, 10, 50, 0, TimeSpan.Zero));
        var store1 = new RetryStubOutboxStore(fakeTime);
        store1.EnqueuePending("msg-pg-57014");

        var attempts1 = 0;
        store1.OnMarkPublished = (_, _, _) =>
        {
            if (Interlocked.Increment(ref attempts1) == 1)
            {
                throw new FakePostgresDbException("canceling statement due to statement timeout", "57014");
            }

            return Task.FromResult(false);
        };
        store1.OnMarkPublishedBatch = (refs, _) =>
        {
            if (Interlocked.Increment(ref attempts1) == 1)
            {
                throw new FakePostgresDbException("canceling statement due to statement timeout", "57014");
            }

            return Task.FromResult<IReadOnlyList<Guid>>(refs.Select(static r => r.DeliveryId).ToArray());
        };

        var logger1 = new TestLogger<OutboxDispatcher>();
        var trackedTime = new TrackingFakeTimeProvider(fakeTime);
        using (var dispatcher1 = new OutboxDispatcher(
            store1,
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
            logger1,
            trackedTime))
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            var t1 = dispatcher1.RunOnceAsync(cts.Token);
            await DriveFakeTimeUntilAsync(trackedTime, t1, cts.Token);
            Assert.Equal(1, await t1);
        }

        Assert.Equal(2, attempts1);
        var unknownEventId = concurrency == 1 ? 3066 : 3067;
        Assert.Single(logger1.Entries, e => e.EventId.Id == unknownEventId && e.Level == LogLevel.Information);

        // Case 2: PG 40001 (serialization_failure) with IsTransient=false -> retries, and if lease lost afterward, still emits lease_lost (not mark_outcome_unknown).
        var store2 = new RetryStubOutboxStore(fakeTime);
        store2.EnqueuePending("msg-pg-40001");

        var attempts2 = 0;
        store2.OnMarkPublished = (_, _, _) =>
        {
            if (Interlocked.Increment(ref attempts2) == 1)
            {
                throw new FakePostgresDbException("could not serialize access due to concurrent update", "40001");
            }

            return Task.FromResult(false);
        };
        store2.OnMarkPublishedBatch = (refs, _) =>
        {
            if (Interlocked.Increment(ref attempts2) == 1)
            {
                throw new FakePostgresDbException("could not serialize access due to concurrent update", "40001");
            }

            return Task.FromResult<IReadOnlyList<Guid>>(refs.Select(static r => r.DeliveryId).ToArray());
        };

        var logger2 = new TestLogger<OutboxDispatcher>();
        using (var dispatcher2 = new OutboxDispatcher(
            store2,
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
            logger2,
            trackedTime))
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            var t2 = dispatcher2.RunOnceAsync(cts.Token);
            await DriveFakeTimeUntilAsync(trackedTime, t2, cts.Token);
            Assert.Equal(1, await t2);
        }

        Assert.Equal(2, attempts2);
        var leaseLostEventId = concurrency == 1 ? 2001 : 3062;
        Assert.Single(logger2.Entries, e => e.EventId.Id == leaseLostEventId && e.Level == LogLevel.Warning);
        Assert.DoesNotContain(logger2.Entries, e => e.EventId.Id is 3066 or 3067);

        // Case 3: PG 42P01 (undefined_table) -> non-transient, no retry.
        var store3 = new RetryStubOutboxStore(fakeTime);
        store3.EnqueuePending("msg-pg-42P01");

        var attempts3 = 0;
        store3.OnMarkPublished = (_, _, _) =>
        {
            Interlocked.Increment(ref attempts3);
            throw new FakePostgresDbException("relation does not exist", "42P01");
        };
        store3.OnMarkPublishedBatch = (_, _) =>
        {
            Interlocked.Increment(ref attempts3);
            throw new FakePostgresDbException("relation does not exist", "42P01");
        };

        var logger3 = new TestLogger<OutboxDispatcher>();
        using (var dispatcher3 = new OutboxDispatcher(
            store3,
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
            logger3,
            fakeTime))
        {
            Assert.Equal(1, await dispatcher3.RunOnceAsync(CancellationToken.None));
        }

        Assert.Equal(1, attempts3);
        var permanentEventId = concurrency == 1 ? 2002 : 3061;
        var permanentLog = Assert.Single(logger3.Entries, e => e.EventId.Id == permanentEventId);
        Assert.Contains("non_transient_error", permanentLog.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(1, 701, "Microsoft.Data.SqlClient.SqlException")]
    [InlineData(4, 701, "Microsoft.Data.SqlClient.SqlException")]
    [InlineData(1, 802, "Microsoft.Data.SqlClient.SqlException")]
    [InlineData(4, 802, "Microsoft.Data.SqlClient.SqlException")]
    [InlineData(1, 8645, "Microsoft.Data.SqlClient.SqlException")]
    [InlineData(4, 8645, "Microsoft.Data.SqlClient.SqlException")]
    [InlineData(1, 8651, "Microsoft.Data.SqlClient.SqlException")]
    [InlineData(4, 8651, "Microsoft.Data.SqlClient.SqlException")]
    [InlineData(1, 1205, "Microsoft.Data.SqlClient.SqlException")]
    [InlineData(4, 1222, "System.Data.SqlClient.SqlException")]
    [InlineData(1, 40197, "Microsoft.Data.SqlClient.SqlException")]
    public async Task Dispatcher_Mark_SqlServerTransientErrorNumbers_RetriesWithoutDbExceptionIsTransient(
        int concurrency,
        int sqlNumber,
        string exceptionFullName)
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 7, 11, 0, 0, TimeSpan.Zero));
        var store = new RetryStubOutboxStore(fakeTime);
        store.EnqueuePending($"msg-sql-{sqlNumber}-{concurrency}");

        var attempts = 0;
        store.OnMarkPublished = (id, token, _) =>
        {
            if (Interlocked.Increment(ref attempts) == 1)
            {
                throw FakeSqlExceptionFactory.Create(exceptionFullName, sqlNumber, $"SQL error {sqlNumber}");
            }

            return Task.FromResult(store.CommitSinglePublished(id, token));
        };
        store.OnMarkPublishedBatch = (refs, _) =>
        {
            if (Interlocked.Increment(ref attempts) == 1)
            {
                throw FakeSqlExceptionFactory.Create(exceptionFullName, sqlNumber, $"SQL error {sqlNumber}");
            }

            return Task.FromResult<IReadOnlyList<Guid>>(store.CommitBatchPublished(refs));
        };

        var logger = new TestLogger<OutboxDispatcher>();
        using var telemetry = new OutboxDispatcherTelemetry(enabled: true);
        var outcomes = new ConcurrentQueue<string>();
        long retryCount = 0;
        using var meterListener = StartMarkAndOutcomeListener(telemetry, outcomes, count => Interlocked.Add(ref retryCount, count));

        var trackedTime = new TrackingFakeTimeProvider(fakeTime);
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
            trackedTime,
            telemetry: telemetry);

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var runTask = dispatcher.RunOnceAsync(cts.Token);
        await DriveFakeTimeUntilAsync(trackedTime, runTask, cts.Token);
        Assert.Equal(1, await runTask);

        Assert.Equal(2, attempts);
        Assert.Single(store.PublishedDeliveryIds);
        Assert.Equal(1, Interlocked.Read(ref retryCount));
        Assert.Equal(["published"], outcomes.ToArray());
        Assert.DoesNotContain(logger.Entries, e => e.EventId.Id is 2001 or 2002 or 3061 or 3062);
    }

    [Theory]
    [InlineData(1, 547)]
    [InlineData(4, 2627)]
    public async Task Dispatcher_Mark_SqlServerNonTransientErrorNumbers_DoesNotRetryAndRecordsCompletionFailed(
        int concurrency,
        int sqlNumber)
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 7, 11, 5, 0, TimeSpan.Zero));
        var store = new RetryStubOutboxStore(fakeTime);
        store.EnqueuePending($"msg-sql-nontransient-{sqlNumber}-{concurrency}");

        var attempts = 0;
        store.OnMarkPublished = (_, _, _) =>
        {
            Interlocked.Increment(ref attempts);
            throw FakeSqlExceptionFactory.Create("Microsoft.Data.SqlClient.SqlException", sqlNumber, $"SQL constraint error {sqlNumber}");
        };
        store.OnMarkPublishedBatch = (_, _) =>
        {
            Interlocked.Increment(ref attempts);
            throw FakeSqlExceptionFactory.Create("Microsoft.Data.SqlClient.SqlException", sqlNumber, $"SQL constraint error {sqlNumber}");
        };

        var logger = new TestLogger<OutboxDispatcher>();
        using var telemetry = new OutboxDispatcherTelemetry(enabled: true);
        var outcomes = new ConcurrentQueue<string>();
        long retryCount = 0;
        using var meterListener = StartMarkAndOutcomeListener(telemetry, outcomes, count => Interlocked.Add(ref retryCount, count));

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
            fakeTime,
            telemetry: telemetry);

        Assert.Equal(1, await dispatcher.RunOnceAsync(CancellationToken.None));

        Assert.Equal(1, attempts);
        Assert.Empty(store.PublishedDeliveryIds);
        Assert.Equal(0, Interlocked.Read(ref retryCount));
        Assert.Equal(["completion_failed"], outcomes.ToArray());
        var expectedEventId = concurrency == 1 ? 2002 : 3061;
        var failureLog = Assert.Single(logger.Entries, e => e.EventId.Id == expectedEventId);
        Assert.Contains("non_transient_error", failureLog.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(1, "53200")]
    [InlineData(4, "53200")]
    [InlineData(1, "53300")]
    [InlineData(4, "53300")]
    public async Task Dispatcher_Mark_PostgresMemoryAndConnectionLimitSqlStates_RetriesWithoutDbExceptionIsTransient(
        int concurrency,
        string sqlState)
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 7, 11, 10, 0, TimeSpan.Zero));
        var store = new RetryStubOutboxStore(fakeTime);
        store.EnqueuePending($"msg-pg-{sqlState}-{concurrency}");

        var attempts = 0;
        store.OnMarkPublished = (id, token, _) =>
        {
            if (Interlocked.Increment(ref attempts) == 1)
            {
                throw new FakePostgresDbException($"postgres error {sqlState}", sqlState, isTransient: false);
            }

            return Task.FromResult(store.CommitSinglePublished(id, token));
        };
        store.OnMarkPublishedBatch = (refs, _) =>
        {
            if (Interlocked.Increment(ref attempts) == 1)
            {
                throw new FakePostgresDbException($"postgres error {sqlState}", sqlState, isTransient: false);
            }

            return Task.FromResult<IReadOnlyList<Guid>>(store.CommitBatchPublished(refs));
        };

        var logger = new TestLogger<OutboxDispatcher>();
        using var telemetry = new OutboxDispatcherTelemetry(enabled: true);
        var outcomes = new ConcurrentQueue<string>();
        long retryCount = 0;
        using var meterListener = StartMarkAndOutcomeListener(telemetry, outcomes, count => Interlocked.Add(ref retryCount, count));

        var trackedTime = new TrackingFakeTimeProvider(fakeTime);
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
            trackedTime,
            telemetry: telemetry);

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        var runTask = dispatcher.RunOnceAsync(cts.Token);
        await DriveFakeTimeUntilAsync(trackedTime, runTask, cts.Token);
        Assert.Equal(1, await runTask);

        Assert.Equal(2, attempts);
        Assert.Single(store.PublishedDeliveryIds);
        Assert.Equal(1, Interlocked.Read(ref retryCount));
        Assert.Equal(["published"], outcomes.ToArray());
        Assert.DoesNotContain(logger.Entries, e => e.EventId.Id is 2001 or 2002 or 3061 or 3062);
    }

    [Theory]
    [InlineData(701)]
    [InlineData(802)]
    public async Task Dispatcher_BatchMark_MultiChunkPartialCommitThenTransientRetry_TreatsNotOwnedAsMarkOutcomeUnknown(int sqlErrorNumber)
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 7, 11, 20, 0, TimeSpan.Zero));
        var store = new RetryStubOutboxStore(fakeTime);
        const int totalCount = 600;
        const int storeChunkSize = 500;
        for (var i = 0; i < totalCount; i++)
        {
            store.EnqueuePending($"msg-multichunk-{sqlErrorNumber}-{i}");
        }

        var markAttempts = 0;
        store.OnMarkPublishedBatch = (refs, _) =>
        {
            var attempt = Interlocked.Increment(ref markAttempts);
            var lost = new List<Guid>();
            for (var offset = 0; offset < refs.Count; offset += storeChunkSize)
            {
                var count = Math.Min(storeChunkSize, refs.Count - offset);
                if (attempt == 1 && offset > 0)
                {
                    throw FakeSqlExceptionFactory.Create(
                        "Microsoft.Data.SqlClient.SqlException",
                        sqlErrorNumber,
                        $"SQL transient failure {sqlErrorNumber} on chunk 2");
                }

                for (var j = 0; j < count; j++)
                {
                    var item = refs[offset + j];
                    if (!store.CommitSinglePublished(item.DeliveryId, item.LeaseToken))
                    {
                        lost.Add(item.DeliveryId);
                    }
                }
            }

            return Task.FromResult<IReadOnlyList<Guid>>(lost);
        };

        var logger = new TestLogger<OutboxDispatcher>();
        using var telemetry = new OutboxDispatcherTelemetry(enabled: true);
        var outcomes = new ConcurrentQueue<string>();
        long retryCount = 0;
        using var meterListener = StartMarkAndOutcomeListener(telemetry, outcomes, count => Interlocked.Add(ref retryCount, count));

        var trackedTime = new TrackingFakeTimeProvider(fakeTime);
        using var dispatcher = new OutboxDispatcher(
            store,
            new StubTransportPublisher(),
            new StubTopology(),
            new StartedBusState(),
            Options.Create(new OutboxDispatcherOptions
            {
                BatchSize = totalCount,
                LeaseDuration = TimeSpan.FromSeconds(30),
                PublishTimeout = TimeSpan.FromSeconds(5),
                MaxPublishConcurrency = 4,
            }),
            logger,
            trackedTime,
            testHooks: new OutboxDispatcherTestHooks
            {
                BatchMarkFlushThreshold = totalCount,
            },
            telemetry: telemetry);

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var runTask = dispatcher.RunOnceAsync(cts.Token);
        await DriveFakeTimeUntilAsync(trackedTime, runTask, cts.Token);
        var processed = await runTask;

        Assert.Equal(totalCount, processed);
        Assert.Equal(2, markAttempts);
        Assert.Equal(totalCount, store.PublishedDeliveryIds.Count);
        Assert.Equal(1, Interlocked.Read(ref retryCount));

        var info3067 = Assert.Single(logger.Entries, e => e.EventId.Id == 3067);
        Assert.Equal(LogLevel.Information, info3067.Level);
        Assert.Contains("500", info3067.Message, StringComparison.Ordinal);
        Assert.DoesNotContain(logger.Entries, e => e.EventId.Id is 3061 or 3062);

        var outcomeArray = outcomes.ToArray();
        Assert.Equal(storeChunkSize, outcomeArray.Count(static o => o == "mark_outcome_unknown"));
        Assert.Equal(totalCount - storeChunkSize, outcomeArray.Count(static o => o == "published"));
        Assert.Equal(0, outcomeArray.Count(static o => o == "lease_lost"));
    }

    [Fact]
    public async Task Dispatcher_BatchMark_SingleChunkTransientFailureThenLostLease_StillReportsLeaseLost()
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 7, 11, 25, 0, TimeSpan.Zero));
        var store = new RetryStubOutboxStore(fakeTime);
        const int totalCount = 10;
        for (var i = 0; i < totalCount; i++)
        {
            store.EnqueuePending($"msg-singlechunk-{i}");
        }

        var markAttempts = 0;
        store.OnMarkPublishedBatch = (refs, _) =>
        {
            if (Interlocked.Increment(ref markAttempts) == 1)
            {
                throw FakeSqlExceptionFactory.Create("Microsoft.Data.SqlClient.SqlException", 701, "SQL 701 on single chunk");
            }

            // Simulate 2 genuinely lost leases on retry while the remaining 8 commit.
            var lost = new List<Guid> { refs[0].DeliveryId, refs[1].DeliveryId };
            for (var i = 2; i < refs.Count; i++)
            {
                Assert.True(store.CommitSinglePublished(refs[i].DeliveryId, refs[i].LeaseToken));
            }

            return Task.FromResult<IReadOnlyList<Guid>>(lost);
        };

        var logger = new TestLogger<OutboxDispatcher>();
        using var telemetry = new OutboxDispatcherTelemetry(enabled: true);
        var outcomes = new ConcurrentQueue<string>();
        long retryCount = 0;
        using var meterListener = StartMarkAndOutcomeListener(telemetry, outcomes, count => Interlocked.Add(ref retryCount, count));

        var trackedTime = new TrackingFakeTimeProvider(fakeTime);
        using var dispatcher = new OutboxDispatcher(
            store,
            new StubTransportPublisher(),
            new StubTopology(),
            new StartedBusState(),
            Options.Create(new OutboxDispatcherOptions
            {
                BatchSize = totalCount,
                LeaseDuration = TimeSpan.FromSeconds(30),
                PublishTimeout = TimeSpan.FromSeconds(5),
                MaxPublishConcurrency = 4,
            }),
            logger,
            trackedTime,
            telemetry: telemetry);

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        var runTask = dispatcher.RunOnceAsync(cts.Token);
        await DriveFakeTimeUntilAsync(trackedTime, runTask, cts.Token);
        var processed = await runTask;

        Assert.Equal(totalCount, processed);
        Assert.Equal(2, markAttempts);
        Assert.Equal(8, store.PublishedDeliveryIds.Count);
        var warn3062 = Assert.Single(logger.Entries, e => e.EventId.Id == 3062);
        Assert.Equal(LogLevel.Warning, warn3062.Level);
        Assert.DoesNotContain(logger.Entries, e => e.EventId.Id is 3066 or 3067);

        var outcomeArray = outcomes.ToArray();
        Assert.Equal(2, outcomeArray.Count(static o => o == "lease_lost"));
        Assert.Equal(8, outcomeArray.Count(static o => o == "published"));
        Assert.Equal(0, outcomeArray.Count(static o => o == "mark_outcome_unknown"));
    }

    [Theory]
    [InlineData("reschedule_throws")]
    [InlineData("max_attempts_deadletter_throws")]
    [InlineData("rejected_deadletter_throws")]
    public async Task Dispatcher_Sequential_CompletionWriteThrows_EmitsCompletionFailedWithErrorTypeAndLeavesItemLeased(string mode)
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 7, 11, 30, 0, TimeSpan.Zero));
        var store = new RetryStubOutboxStore(fakeTime);
        store.EnqueuePending("seq-fail-0", attemptCount: mode == "max_attempts_deadletter_throws" ? 6 : 1);
        store.EnqueuePending("seq-unstarted-1");

        store.OnReschedule = (_, _, _, _, _) => throw new InvalidOperationException("ASTER-SECRET-SENTINEL reschedule error");
        store.OnMarkDeadLettered = (_, _, _, _) => throw new TimeoutException("ASTER-SECRET-SENTINEL deadletter timeout");

        var transport = new StubTransportPublisher
        {
            OnPublishEnvelope = env =>
            {
                if (mode == "rejected_deadletter_throws")
                {
                    throw new MessageRejectedException("rejected");
                }

                return new TransportPublishResult(Confirmed: false, Routed: true, Reason: "nack");
            },
        };

        using var telemetry = new OutboxDispatcherTelemetry(enabled: true);
        var dispatched = new ConcurrentQueue<(string Outcome, string? ErrorType, long Value)>();
        using var listener = StartDispatchedOutcomeListener(telemetry, dispatched);

        var logger = new TestLogger<OutboxDispatcher>();
        using var dispatcher = new OutboxDispatcher(
            store,
            transport,
            new StubTopology(),
            new StartedBusState(),
            Options.Create(new OutboxDispatcherOptions
            {
                BatchSize = 10,
                MaxAttempts = 5,
                LeaseDuration = TimeSpan.FromSeconds(30),
                PublishTimeout = TimeSpan.FromSeconds(5),
                MaxPublishConcurrency = 1,
            }),
            logger,
            fakeTime,
            telemetry: telemetry);

        if (mode == "reschedule_throws")
        {
            await Assert.ThrowsAsync<InvalidOperationException>(() => dispatcher.RunOnceAsync(CancellationToken.None));
        }
        else
        {
            await Assert.ThrowsAsync<TimeoutException>(() => dispatcher.RunOnceAsync(CancellationToken.None));
        }

        // Item 0 stays leased (not released); item 1 (unstarted) is released cleanly in finally.
        Assert.Equal(1, store.ReleaseLeaseCalls);
        var events = dispatched.ToArray();
        var expectedErrorType = mode == "reschedule_throws"
            ? typeof(InvalidOperationException).FullName
            : typeof(TimeoutException).FullName;
        Assert.Equal(2, events.Length);
        var completionFailed = Assert.Single(events, e => e.Outcome == "completion_failed");
        Assert.Equal(expectedErrorType, completionFailed.ErrorType);
        Assert.Equal(1L, completionFailed.Value);
        var released = Assert.Single(events, e => e.Outcome == "released");
        Assert.Equal(1L, released.Value);
        Assert.DoesNotContain(logger.Entries, e => e.Message.Contains("ASTER-SECRET-SENTINEL", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Dispatcher_ConcurrentStep2_MaxAttemptsDeadLetterThrows_EmitsCompletionFailedAndLeavesItemLeased()
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 7, 11, 35, 0, TimeSpan.Zero));
        var store = new RetryStubOutboxStore(fakeTime);
        store.EnqueuePending("conc-step2-0", attemptCount: 6);
        store.EnqueuePending("conc-step2-1");

        store.OnMarkDeadLettered = (_, _, _, _) => throw new TimeoutException("ASTER-SECRET-SENTINEL step2 deadletter timeout");

        using var telemetry = new OutboxDispatcherTelemetry(enabled: true);
        var dispatched = new ConcurrentQueue<(string Outcome, string? ErrorType, long Value)>();
        using var listener = StartDispatchedOutcomeListener(telemetry, dispatched);

        var logger = new TestLogger<OutboxDispatcher>();
        using var dispatcher = new OutboxDispatcher(
            store,
            new StubTransportPublisher(),
            new StubTopology(),
            new StartedBusState(),
            Options.Create(new OutboxDispatcherOptions
            {
                BatchSize = 10,
                MaxAttempts = 5,
                LeaseDuration = TimeSpan.FromSeconds(30),
                PublishTimeout = TimeSpan.FromSeconds(5),
                MaxPublishConcurrency = 4,
            }),
            logger,
            fakeTime,
            telemetry: telemetry);

        await Assert.ThrowsAsync<TimeoutException>(() => dispatcher.RunOnceAsync(CancellationToken.None));

        // Item 0 stayed leased (itemStates[0] == 1); item 1 (itemStates[1] == 0) was released in finally.
        Assert.Equal(1, store.ReleaseLeaseCalls);
        var events = dispatched.ToArray();
        Assert.Equal(2, events.Length);
        var completionFailed = Assert.Single(events, e => e.Outcome == "completion_failed");
        Assert.Equal(typeof(TimeoutException).FullName, completionFailed.ErrorType);
        Assert.Equal(1L, completionFailed.Value);
        var released = Assert.Single(events, e => e.Outcome == "released");
        Assert.Equal(1L, released.Value);
        Assert.DoesNotContain(logger.Entries, e => e.Message.Contains("ASTER-SECRET-SENTINEL", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData("sequential_reschedule", 1, false)]
    [InlineData("sequential_max_attempts_deadletter", 1, false)]
    [InlineData("sequential_rejected_deadletter", 1, false)]
    [InlineData("concurrent_step2_max_attempts_deadletter", 4, false)]
    [InlineData("sequential_reschedule", 1, true)]
    [InlineData("concurrent_step2_max_attempts_deadletter", 4, true)]
    public async Task Dispatcher_SequentialAndStep2_CompletionTimeoutConcurrentWithHostShutdown_EmitsNoOutcomeForFailedItemKeepsLeaseAndPropagatesOce(
        string mode,
        int concurrency,
        bool includeUnstartedSecondItem)
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 7, 11, 40, 0, TimeSpan.Zero));
        var store = new RetryStubOutboxStore(fakeTime);
        var firstAttemptCount = mode.Contains("max_attempts", StringComparison.Ordinal) ? 6 : 1;
        var failedDeliveryId = store.EnqueuePending("shutdown-timeout-0", attemptCount: firstAttemptCount);
        Guid? unstartedDeliveryId = includeUnstartedSecondItem
            ? store.EnqueuePending("shutdown-unstarted-1")
            : null;

        using var shutdownCts = new CancellationTokenSource();
        store.OnReschedule = async (_, _, _, _, ct) =>
        {
            Assert.NotEqual(shutdownCts.Token, ct);
            Assert.True(ct.CanBeCanceled);
            await Task.Yield();
            shutdownCts.Cancel();
            using var completionTimeoutCts = new CancellationTokenSource();
            completionTimeoutCts.Cancel();
            throw new OperationCanceledException("simulated completion timeout", completionTimeoutCts.Token);
        };
        store.OnMarkDeadLettered = async (_, _, _, ct) =>
        {
            Assert.NotEqual(shutdownCts.Token, ct);
            Assert.True(ct.CanBeCanceled);
            await Task.Yield();
            shutdownCts.Cancel();
            using var completionTimeoutCts = new CancellationTokenSource();
            completionTimeoutCts.Cancel();
            throw new OperationCanceledException("simulated completion timeout", completionTimeoutCts.Token);
        };

        var transport = new StubTransportPublisher
        {
            OnPublishEnvelope = _ =>
            {
                if (mode == "sequential_rejected_deadletter")
                {
                    throw new MessageRejectedException("rejected");
                }

                return new TransportPublishResult(Confirmed: false, Routed: true, Reason: "nack");
            },
        };

        using var telemetry = new OutboxDispatcherTelemetry(enabled: true);
        var outcomes = new ConcurrentQueue<string>();
        using var listener = StartMarkAndOutcomeListener(telemetry, outcomes, static _ => { });

        var logger = new TestLogger<OutboxDispatcher>();
        using var dispatcher = new OutboxDispatcher(
            store,
            transport,
            new StubTopology(),
            new StartedBusState(),
            Options.Create(new OutboxDispatcherOptions
            {
                BatchSize = 10,
                MaxAttempts = 5,
                LeaseDuration = TimeSpan.FromSeconds(30),
                PublishTimeout = TimeSpan.FromSeconds(5),
                MaxPublishConcurrency = concurrency,
            }),
            logger,
            fakeTime,
            telemetry: telemetry);

        await Assert.ThrowsAsync<OperationCanceledException>(() => dispatcher.RunOnceAsync(shutdownCts.Token));

        Assert.DoesNotContain(failedDeliveryId, store.ReleasedDeliveryIds);
        if (includeUnstartedSecondItem)
        {
            Assert.Equal(1, store.ReleaseLeaseCalls);
            Assert.Equal([unstartedDeliveryId!.Value], store.ReleasedDeliveryIds.ToArray());
            Assert.Equal(["released"], outcomes.ToArray());
        }
        else
        {
            Assert.Equal(0, store.ReleaseLeaseCalls);
            Assert.Empty(store.ReleasedDeliveryIds);
            Assert.Empty(outcomes);
        }

        Assert.DoesNotContain("completion_failed", outcomes);
    }

    private static MeterListener StartMarkAndOutcomeListener(
        OutboxDispatcherTelemetry telemetry,
        ConcurrentQueue<string> outcomes,
        Action<long> onRetry)
    {
        var listener = new MeterListener
        {
            InstrumentPublished = (instrument, l) =>
            {
                if (ReferenceEquals(instrument.Meter, telemetry.Meter))
                {
                    l.EnableMeasurementEvents(instrument);
                }
            },
        };
        listener.SetMeasurementEventCallback<long>((instrument, measurement, tags, _) =>
        {
            if (instrument.Name == "aster.messaging.outbox.mark_retries")
            {
                onRetry(measurement);
            }
            else if (instrument.Name == "aster.messaging.outbox.dispatched")
            {
                foreach (var tag in tags)
                {
                    if (tag.Key == "outcome" && tag.Value?.ToString() is { } val)
                    {
                        outcomes.Enqueue(val);
                    }
                }
            }
        });
        listener.Start();
        return listener;
    }

    private static MeterListener StartDispatchedOutcomeListener(
        OutboxDispatcherTelemetry telemetry,
        ConcurrentQueue<(string Outcome, string? ErrorType, long Value)> dispatched)
    {
        var listener = new MeterListener
        {
            InstrumentPublished = (instrument, l) =>
            {
                if (ReferenceEquals(instrument.Meter, telemetry.Meter))
                {
                    l.EnableMeasurementEvents(instrument);
                }
            },
        };
        listener.SetMeasurementEventCallback<long>((instrument, measurement, tags, _) =>
        {
            if (instrument.Name == "aster.messaging.outbox.dispatched")
            {
                string? outcome = null;
                string? errorType = null;
                foreach (var tag in tags)
                {
                    if (tag.Key == "outcome")
                    {
                        outcome = tag.Value?.ToString();
                    }
                    else if (tag.Key == "error.type")
                    {
                        errorType = tag.Value?.ToString();
                    }
                }

                if (outcome is not null)
                {
                    dispatched.Enqueue((outcome, errorType, measurement));
                }
            }
        });
        listener.Start();
        return listener;
    }

    private static class FakeSqlExceptionFactory
    {
        private static readonly ConcurrentDictionary<string, Type> DynamicTypes = new(StringComparer.Ordinal);
        private static readonly ModuleBuilder DynamicModule = AssemblyBuilder
            .DefineDynamicAssembly(new AssemblyName("Aster.Tests.DynamicSqlExceptions"), AssemblyBuilderAccess.Run)
            .DefineDynamicModule("Main");

        public static DbException Create(string fullTypeName, int number, string message)
        {
            var type = DynamicTypes.GetOrAdd(fullTypeName, static name => BuildType(name));
            return (DbException)Activator.CreateInstance(type, number, message)!;
        }

        private static Type BuildType(string fullTypeName)
        {
            var typeBuilder = DynamicModule.DefineType(
                fullTypeName,
                TypeAttributes.Public | TypeAttributes.Sealed | TypeAttributes.Class,
                typeof(DbException));

            var numberField = typeBuilder.DefineField("_number", typeof(int), FieldAttributes.Private | FieldAttributes.InitOnly);

            var ctor = typeBuilder.DefineConstructor(
                MethodAttributes.Public,
                CallingConventions.Standard,
                [typeof(int), typeof(string)]);
            var baseCtor = typeof(DbException).GetConstructor(
                BindingFlags.Instance | BindingFlags.NonPublic | BindingFlags.Public,
                null,
                [typeof(string)],
                null)!;
            var ctorIl = ctor.GetILGenerator();
            ctorIl.Emit(OpCodes.Ldarg_0);
            ctorIl.Emit(OpCodes.Ldarg_2);
            ctorIl.Emit(OpCodes.Call, baseCtor);
            ctorIl.Emit(OpCodes.Ldarg_0);
            ctorIl.Emit(OpCodes.Ldarg_1);
            ctorIl.Emit(OpCodes.Stfld, numberField);
            ctorIl.Emit(OpCodes.Ret);

            var prop = typeBuilder.DefineProperty("Number", PropertyAttributes.None, typeof(int), null);
            var getter = typeBuilder.DefineMethod(
                "get_Number",
                MethodAttributes.Public | MethodAttributes.SpecialName | MethodAttributes.HideBySig,
                typeof(int),
                Type.EmptyTypes);
            var getterIl = getter.GetILGenerator();
            getterIl.Emit(OpCodes.Ldarg_0);
            getterIl.Emit(OpCodes.Ldfld, numberField);
            getterIl.Emit(OpCodes.Ret);
            prop.SetGetMethod(getter);

            return typeBuilder.CreateType()!;
        }
    }

    private static Task DriveFakeTimeUntilAsync(
        TrackingFakeTimeProvider trackedTime,
        Task targetTask,
        CancellationToken cancellationToken) =>
        trackedTime.DriveUntilAsync(targetTask, cancellationToken);

    private sealed class TrackingFakeTimeProvider(FakeTimeProvider inner) : TimeProvider
    {
        private static readonly TimeSpan MaxAutoAdvanceDueTime = TimeSpan.FromSeconds(2);
        private readonly object _gate = new();
        private readonly HashSet<TrackedTimer> _activeTimers = [];
        private TaskCompletionSource _timerArmed = CreateSignal();

        public override DateTimeOffset GetUtcNow() => inner.GetUtcNow();
        public override long GetTimestamp() => inner.GetTimestamp();
        public override long TimestampFrequency => inner.TimestampFrequency;
        public override TimeZoneInfo LocalTimeZone => inner.LocalTimeZone;

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var tracked = new TrackedTimer(this, dueTime, period);
            var innerTimer = inner.CreateTimer(s =>
            {
                tracked.OnFired();
                callback(s);
            }, state, dueTime, period);

            bool shouldSignal;
            lock (_gate)
            {
                tracked.AttachLocked(innerTimer);
                if (!tracked.IsFiredOrDisposed && dueTime != Timeout.InfiniteTimeSpan)
                {
                    _activeTimers.Add(tracked);
                    shouldSignal = dueTime > TimeSpan.Zero && dueTime <= MaxAutoAdvanceDueTime;
                }
                else
                {
                    shouldSignal = false;
                }
            }

            if (shouldSignal)
            {
                SignalArmed();
            }

            return tracked;
        }

        public async Task DriveUntilAsync(Task targetTask, CancellationToken cancellationToken)
        {
            while (!targetTask.IsCompleted)
            {
                Task waitSignal;
                TimeSpan? nextDue = null;
                lock (_gate)
                {
                    foreach (var timer in _activeTimers)
                    {
                        if (timer.DueTime > TimeSpan.Zero && timer.DueTime <= MaxAutoAdvanceDueTime)
                        {
                            nextDue = nextDue is null || timer.DueTime < nextDue ? timer.DueTime : nextDue;
                        }
                    }

                    waitSignal = nextDue is null ? _timerArmed.Task : Task.CompletedTask;
                }

                if (nextDue is { } delta)
                {
                    inner.Advance(delta);
                    continue;
                }

                await Task.WhenAny(targetTask, waitSignal).WaitAsync(cancellationToken).ConfigureAwait(false);
            }
        }

        private static TaskCompletionSource CreateSignal() =>
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        private void SignalArmed()
        {
            TaskCompletionSource? toSignal = null;
            lock (_gate)
            {
                if (_activeTimers.Any(static t => t.DueTime > TimeSpan.Zero && t.DueTime <= MaxAutoAdvanceDueTime))
                {
                    toSignal = _timerArmed;
                    _timerArmed = CreateSignal();
                }
            }

            toSignal?.TrySetResult();
        }

        private sealed class TrackedTimer(TrackingFakeTimeProvider owner, TimeSpan dueTime, TimeSpan period) : ITimer
        {
            private ITimer? _innerTimer;
            private bool _disposed;
            private bool _fired;

            public TimeSpan DueTime { get; private set; } = dueTime;
            public TimeSpan Period { get; private set; } = period;
            public bool IsFiredOrDisposed => _fired || _disposed;

            public void AttachLocked(ITimer innerTimer)
            {
                _innerTimer = innerTimer;
                if (_disposed)
                {
                    innerTimer.Dispose();
                }
            }

            public void OnFired()
            {
                lock (owner._gate)
                {
                    if (Period == Timeout.InfiniteTimeSpan || Period <= TimeSpan.Zero)
                    {
                        _fired = true;
                        owner._activeTimers.Remove(this);
                        DueTime = Timeout.InfiniteTimeSpan;
                    }
                    else
                    {
                        DueTime = Period;
                    }
                }
            }

            public bool Change(TimeSpan newDueTime, TimeSpan newPeriod)
            {
                ITimer? innerTimer;
                lock (owner._gate)
                {
                    if (_disposed)
                    {
                        return false;
                    }

                    _fired = false;
                    DueTime = newDueTime;
                    Period = newPeriod;
                    if (newDueTime == Timeout.InfiniteTimeSpan)
                    {
                        owner._activeTimers.Remove(this);
                    }
                    else
                    {
                        owner._activeTimers.Add(this);
                    }

                    innerTimer = _innerTimer;
                }

                var changed = innerTimer?.Change(newDueTime, newPeriod) ?? false;
                if (newDueTime > TimeSpan.Zero && newDueTime <= MaxAutoAdvanceDueTime)
                {
                    owner.SignalArmed();
                }

                return changed;
            }

            public void Dispose()
            {
                ITimer? innerTimer;
                lock (owner._gate)
                {
                    if (_disposed)
                    {
                        return;
                    }

                    _disposed = true;
                    owner._activeTimers.Remove(this);
                    innerTimer = _innerTimer;
                }

                innerTimer?.Dispose();
            }

            public ValueTask DisposeAsync()
            {
                ITimer? innerTimer;
                lock (owner._gate)
                {
                    if (_disposed)
                    {
                        return ValueTask.CompletedTask;
                    }

                    _disposed = true;
                    owner._activeTimers.Remove(this);
                    innerTimer = _innerTimer;
                }

                return innerTimer is not null ? innerTimer.DisposeAsync() : ValueTask.CompletedTask;
            }
        }
    }

    private sealed class FakeTransientDbException(string message, bool isTransient = true, Exception? inner = null)
        : DbException(message, inner)
    {
        public override bool IsTransient { get; } = isTransient;
    }

    private sealed class FakePostgresDbException(string message, string sqlState, bool isTransient = false)
        : DbException(message)
    {
        public override string? SqlState { get; } = sqlState;
        public override bool IsTransient { get; } = isTransient;
    }

    private sealed class RetryStubOutboxStore(FakeTimeProvider time) : IOutboxStore, IOutboxBatchStore
    {
        private readonly ConcurrentQueue<ClaimedOutboxDelivery> _pending = new();
        private readonly ConcurrentDictionary<Guid, Guid> _activeLeases = new();

        public ConcurrentBag<Guid> PublishedDeliveryIds { get; } = [];
        public ConcurrentBag<Guid> ReleasedDeliveryIds { get; } = [];
        public int RescheduleCalls => _rescheduleCalls;
        public int ReleaseLeaseCalls => _releaseLeaseCalls;
        public int DeadLetterCalls => _deadLetterCalls;

        private int _rescheduleCalls;
        private int _releaseLeaseCalls;
        private int _deadLetterCalls;

        public Func<Guid, Guid, CancellationToken, Task<bool>>? OnMarkPublished { get; set; }
        public Func<IReadOnlyList<OutboxLeaseRef>, CancellationToken, Task<IReadOnlyList<Guid>>>? OnMarkPublishedBatch { get; set; }
        public Func<Guid, Guid, TimeSpan, string, CancellationToken, Task<bool>>? OnReschedule { get; set; }
        public Func<Guid, Guid, string, CancellationToken, Task<bool>>? OnMarkDeadLettered { get; set; }

        public Guid EnqueuePending(string messageId, string secretBody = "payload", int attemptCount = 1)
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
                attemptCount,
                "inmem",
                $"{OutboxDestinations.PublishPrefix}unit.retry.event/v1",
                null,
                env));
            return deliveryId;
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
            return OnReschedule is not null
                ? OnReschedule(deliveryId, leaseToken, delay, error, cancellationToken)
                : Task.FromResult(true);
        }

        public Task<bool> MarkDeadLettered(Guid deliveryId, Guid leaseToken, string error, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _deadLetterCalls);
            return OnMarkDeadLettered is not null
                ? OnMarkDeadLettered(deliveryId, leaseToken, error, cancellationToken)
                : Task.FromResult(true);
        }

        public Task<bool> ReleaseLease(Guid deliveryId, Guid leaseToken, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _releaseLeaseCalls);
            ReleasedDeliveryIds.Add(deliveryId);
            return Task.FromResult(true);
        }
    }

    private sealed class StubTransportPublisher : ITransportEnvelopePublisher, ITransportEnvelopeBatchPublisher
    {
        public ConcurrentQueue<string> PublishedMessageIds { get; } = new();
        public Action? OnPublish { get; set; }
        public Func<MessageEnvelope, TransportPublishResult>? OnPublishEnvelope { get; set; }

        public bool SupportsNativeBatch(string transportName) => true;

        public Task<TransportPublishResult> Publish(string transportName, MessageEnvelope envelope, CancellationToken cancellationToken = default)
        {
            OnPublish?.Invoke();
            if (OnPublishEnvelope is not null)
            {
                return Task.FromResult(OnPublishEnvelope(envelope));
            }

            PublishedMessageIds.Enqueue(envelope.MessageId);
            return Task.FromResult(new TransportPublishResult(true, true));
        }

        public Task<TransportPublishResult> Send(string transportName, string destination, MessageEnvelope envelope, CancellationToken cancellationToken = default)
        {
            OnPublish?.Invoke();
            if (OnPublishEnvelope is not null)
            {
                return Task.FromResult(OnPublishEnvelope(envelope));
            }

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
