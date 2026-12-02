using System.Diagnostics;

namespace Aster.LoadHarness.Reporting;

/// <summary>
/// Thread-safe correctness and latency tracker for a single load run (ADR-025 §3–4).
/// Counts unique message deliveries, duplicate deliveries, missing messages, and records
/// latency samples in microseconds to preserve sub-millisecond percentile accuracy.
/// </summary>
public sealed class LoadCorrectnessTracker
{
    private readonly int[] _seenCounts;
    private readonly long _expectedUnique;
    private readonly long _expectedTotalDeliveries;
    private readonly LatencyHistogram _histogram = new();
    private readonly object _histGate = new();
    private readonly TaskCompletionSource _allUniqueReceivedTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _allDeliveriesCompletedTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);

    private long _uniqueReceived;
    private long _duplicateDeliveries;
    private long _totalDeliveries;
    private long _unexpectedDeliveries;

    public LoadCorrectnessTracker(long expectedUnique, long? expectedTotalDeliveries = null)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(expectedUnique);
        _expectedUnique = expectedUnique;
        _expectedTotalDeliveries = expectedTotalDeliveries ?? expectedUnique;
        _seenCounts = expectedUnique > 0 ? new int[expectedUnique] : [];

        if (_expectedUnique == 0)
        {
            _allUniqueReceivedTcs.TrySetResult();
        }

        if (_expectedTotalDeliveries == 0)
        {
            _allDeliveriesCompletedTcs.TrySetResult();
        }
    }

    public long ExpectedUnique => _expectedUnique;

    public long UniqueReceived => Volatile.Read(ref _uniqueReceived);

    public long DuplicateDeliveries => Volatile.Read(ref _duplicateDeliveries);

    public long TotalDeliveries => Volatile.Read(ref _totalDeliveries);

    public long UnexpectedDeliveries => Volatile.Read(ref _unexpectedDeliveries);

    public Task AllUniqueReceivedTask => _allUniqueReceivedTcs.Task;

    public Task AllDeliveriesCompletedTask => _allDeliveriesCompletedTcs.Task;

    /// <summary>
    /// Records an end-to-end message delivery and adds its latency sample from <paramref name="sentTimestamp"/>.
    /// </summary>
    public void RecordDelivery(long sequence, long sentTimestamp)
    {
        RecordLatencySample(sentTimestamp);
        RecordArrivalOnly(sequence);
    }

    /// <summary>
    /// Records uniqueness/duplicate tracking for a sequence without adding a latency sample.
    /// </summary>
    public void RecordArrivalOnly(long sequence)
    {
        if (sequence < 0 || sequence >= _seenCounts.Length)
        {
            Interlocked.Increment(ref _unexpectedDeliveries);
            return;
        }

        var count = Interlocked.Increment(ref _seenCounts[sequence]);
        if (count == 1)
        {
            var unique = Interlocked.Increment(ref _uniqueReceived);
            if (unique >= _expectedUnique)
            {
                _allUniqueReceivedTcs.TrySetResult();
            }
        }
        else
        {
            Interlocked.Increment(ref _duplicateDeliveries);
        }

        var total = Interlocked.Increment(ref _totalDeliveries);
        if (total >= _expectedTotalDeliveries)
        {
            _allDeliveriesCompletedTcs.TrySetResult();
        }
    }

    /// <summary>
    /// Records a standalone latency observation (in microseconds) without altering delivery counts.
    /// </summary>
    public void RecordLatencySample(long sentTimestamp)
    {
        var elapsed = Stopwatch.GetElapsedTime(sentTimestamp);
        var micros = Math.Max(0L, (long)Math.Round(elapsed.TotalMicroseconds));
        lock (_histGate)
        {
            _histogram.Record(micros);
        }
    }

    /// <summary>
    /// Records a completed outer-pipeline delivery where uniqueness is tracked separately (for example inbox deduplication).
    /// </summary>
    public void RecordTotalDeliveryCompletion(long sentTimestamp)
    {
        RecordLatencySample(sentTimestamp);
        var total = Interlocked.Increment(ref _totalDeliveries);
        if (total >= _expectedTotalDeliveries)
        {
            _allDeliveriesCompletedTcs.TrySetResult();
        }
    }

    /// <summary>
    /// Computes percentile latencies in milliseconds (converted from recorded microseconds).
    /// </summary>
    public (double P50Ms, double P90Ms, double P99Ms, double MaxMs) GetLatencySummaryMs()
    {
        lock (_histGate)
        {
            return (
                _histogram.GetPercentile(0.50) / 1000.0,
                _histogram.GetPercentile(0.90) / 1000.0,
                _histogram.GetPercentile(0.99) / 1000.0,
                _histogram.Max / 1000.0);
        }
    }

    /// <summary>
    /// Evaluates run correctness per ADR-025 §4: any missing expected message marks the run failed.
    /// </summary>
    public static LoadRunResult EvaluateResult(
        string scenario,
        int runIndex,
        long expectedMessages,
        long uniqueReceivedMessages,
        long duplicateMessages,
        LoadRunContext.MeasurementDelta metrics,
        (double P50Ms, double P90Ms, double P99Ms, double MaxMs) latencyMs,
        string? containerImage,
        bool extraConditionPassed = true,
        string? extraFailureReason = null,
        bool noConsumer = false)
    {
        var missing = Math.Max(0L, expectedMessages - uniqueReceivedMessages);
        var passed = extraConditionPassed && missing == 0;
        var failureReason = extraFailureReason;
        if (missing > 0)
        {
            var missingText = $"Missing {missing} of {expectedMessages} expected messages.";
            failureReason = string.IsNullOrWhiteSpace(failureReason)
                ? missingText
                : $"{failureReason}; {missingText}";
        }

        return new LoadRunResult
        {
            Scenario = scenario,
            RunIndex = runIndex,
            Passed = passed,
            NoConsumer = noConsumer,
            Status = passed && noConsumer ? "PASSED_NO_CONSUMER" : null,
            FailureReason = passed ? null : failureReason,
            ExpectedMessages = expectedMessages,
            UniqueReceivedMessages = uniqueReceivedMessages,
            DuplicateMessages = duplicateMessages,
            ElapsedSeconds = metrics.ElapsedSeconds,
            MessagesPerSecond = passed ? metrics.MessagesPerSecond : 0.0,
            LatencyP50Ms = latencyMs.P50Ms,
            LatencyP90Ms = latencyMs.P90Ms,
            LatencyP99Ms = latencyMs.P99Ms,
            LatencyMaxMs = latencyMs.MaxMs,
            ClientCpuPercent = metrics.ClientCpuPercent,
            AllocBytesPerMessage = metrics.AllocBytesPerMessage,
            Gen0Collections = metrics.Gen0,
            Gen1Collections = metrics.Gen1,
            Gen2Collections = metrics.Gen2,
            ContainerImage = containerImage,
        };
    }
}
