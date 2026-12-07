using System.Diagnostics;

namespace Aster.LoadHarness.Reporting;

/// <summary>
/// Thread-safe, smooth rate-paced producer driver for multi-hour soak runs.
/// Emits contiguous zero-based sequence slices across worker tasks at a target message rate.
/// </summary>
public static class SoakRatePacer
{
    public static async Task<long> RunAsync(
        double targetRatePerSecond,
        int workerCount,
        int maxBatchPerTick,
        Func<long, int, CancellationToken, Task> publishBatchAsync,
        TimeSpan duration,
        CancellationToken cancellationToken,
        long initialSequence = 0,
        Func<bool>? shouldBackpressure = null,
        Action<long>? onPublishedBatch = null,
        int maxInFlightPerWorker = 1)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(targetRatePerSecond);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(workerCount);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxBatchPerTick);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(maxInFlightPerWorker);
        ArgumentNullException.ThrowIfNull(publishBatchAsync);

        if (duration <= TimeSpan.Zero)
        {
            return 0;
        }

        using var phaseCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        phaseCts.CancelAfter(duration);

        var gate = new object();
        double credits = Math.Min(maxBatchPerTick, Math.Max(1.0, targetRatePerSecond * 0.02));
        var maxCredits = Math.Max(maxBatchPerTick * (double)workerCount * maxInFlightPerWorker, targetRatePerSecond * 0.25);
        var lastRefillTs = Stopwatch.GetTimestamp();
        var nextSequence = initialSequence;
        var phaseToken = phaseCts.Token;

        int TryAcquireSlice()
        {
            lock (gate)
            {
                var now = Stopwatch.GetTimestamp();
                var dt = Stopwatch.GetElapsedTime(lastRefillTs, now).TotalSeconds;
                lastRefillTs = now;
                if (dt > 0)
                {
                    credits = Math.Min(maxCredits, credits + (targetRatePerSecond * dt));
                }

                var whole = (int)Math.Floor(credits);
                if (whole <= 0)
                {
                    return 0;
                }

                var take = Math.Min(whole, maxBatchPerTick);
                credits -= take;
                return take;
            }
        }

        static async Task ExecuteSliceAsync(
            Func<long, int, CancellationToken, Task> publishFn,
            long startSeq,
            int count,
            Action<long>? onPublished,
            CancellationToken ct)
        {
            await publishFn(startSeq, count, ct).ConfigureAwait(false);
            onPublished?.Invoke(count);
        }

        var workers = new Task[workerCount];
        for (var w = 0; w < workerCount; w++)
        {
            workers[w] = Task.Run(async () =>
            {
                if (maxInFlightPerWorker == 1)
                {
                    while (!phaseToken.IsCancellationRequested)
                    {
                        if (shouldBackpressure is not null && shouldBackpressure())
                        {
                            try
                            {
                                await Task.Delay(25, phaseToken).ConfigureAwait(false);
                            }
                            catch (OperationCanceledException)
                            {
                                break;
                            }

                            continue;
                        }

                        var count = TryAcquireSlice();
                        if (count <= 0)
                        {
                            try
                            {
                                await Task.Delay(5, phaseToken).ConfigureAwait(false);
                            }
                            catch (OperationCanceledException)
                            {
                                break;
                            }

                            continue;
                        }

                        var startSeq = Interlocked.Add(ref nextSequence, count) - count;
                        // Pass outer cancellationToken (not phaseToken) so an acquired slice finishes cleanly when phase duration ends.
                        await ExecuteSliceAsync(publishBatchAsync, startSeq, count, onPublishedBatch, cancellationToken).ConfigureAwait(false);
                    }

                    return;
                }

                var inFlight = new List<Task>(maxInFlightPerWorker);
                try
                {
                    while (!phaseToken.IsCancellationRequested)
                    {
                        for (var i = inFlight.Count - 1; i >= 0; i--)
                        {
                            if (inFlight[i].IsCompleted)
                            {
                                var done = inFlight[i];
                                inFlight.RemoveAt(i);
                                await done.ConfigureAwait(false);
                            }
                        }

                        if (inFlight.Count >= maxInFlightPerWorker)
                        {
                            var completed = await Task.WhenAny(inFlight).ConfigureAwait(false);
                            inFlight.Remove(completed);
                            await completed.ConfigureAwait(false);
                            continue;
                        }

                        if (shouldBackpressure is not null && shouldBackpressure())
                        {
                            try
                            {
                                await Task.Delay(25, phaseToken).ConfigureAwait(false);
                            }
                            catch (OperationCanceledException)
                            {
                                break;
                            }

                            continue;
                        }

                        var count = TryAcquireSlice();
                        if (count <= 0)
                        {
                            try
                            {
                                await Task.Delay(5, phaseToken).ConfigureAwait(false);
                            }
                            catch (OperationCanceledException)
                            {
                                break;
                            }

                            continue;
                        }

                        var startSeq = Interlocked.Add(ref nextSequence, count) - count;
                        inFlight.Add(ExecuteSliceAsync(publishBatchAsync, startSeq, count, onPublishedBatch, cancellationToken));
                    }
                }
                finally
                {
                    if (inFlight.Count > 0)
                    {
                        await Task.WhenAll(inFlight).ConfigureAwait(false);
                    }
                }
            }, CancellationToken.None);
        }

        await Task.WhenAll(workers).ConfigureAwait(false);
        cancellationToken.ThrowIfCancellationRequested();
        return Volatile.Read(ref nextSequence) - initialSequence;
    }
}
