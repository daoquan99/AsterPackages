using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text.Json;
using Aster.LoadHarness.Reporting;
using Aster.Messaging;

namespace Aster.LoadHarness.Scenarios.Comparison;

// =============================================================================
// C1 Payloads: Plain record (MassTransit/Wolverine) + Aster-attributed mirror
// =============================================================================

/// <summary>
/// Plain C1 message record with no framework attributes (ADR-030 R30-1).
/// </summary>
public sealed record ComparisonMessage(
    string RunId,
    long Seq,
    long SentTimestamp,
    string Padding);

/// <summary>
/// ASTER-attributed C1 mirror contract producing identical JSON body bytes to <see cref="ComparisonMessage"/>.
/// </summary>
[AsterMessage("compare.c1.message", 1)]
public sealed record ComparisonAsterMessage(
    string RunId,
    long Seq,
    long SentTimestamp,
    string Padding);

// =============================================================================
// C2 3-Step Workflow Payloads (ADR-030 R30-8)
// =============================================================================

public static class ComparisonWorkflowConstants
{
    public const string ExpectedOrderId = "ord-c2";
    public const int ExpectedQuantity = 7;
}

public sealed record ComparisonOrderPlaced(
    string RunId,
    long Seq,
    long SentTimestamp,
    string OrderId,
    int Quantity,
    string Padding);

[AsterMessage("compare.c2.order-placed", 1)]
public sealed record ComparisonAsterOrderPlaced(
    string RunId,
    long Seq,
    long SentTimestamp,
    string OrderId,
    int Quantity,
    string Padding);

public sealed record ComparisonStockReservation(bool Ok, int Qty);

public sealed record ComparisonAsterReserveStock(long Seq, string OrderId, int Quantity)
    : Aster.Mediator.IRequest<ComparisonStockReservation>;

public sealed record ComparisonMassTransitReserveStock(long Seq, string OrderId, int Quantity);

public sealed record ComparisonWolverineReserveStock(long Seq, string OrderId, int Quantity);

public sealed record ComparisonStockReserved(
    string RunId,
    long Seq,
    long SentTimestamp,
    string OrderId,
    int Qty,
    string Padding);

[AsterMessage("compare.c2.stock-reserved", 1)]
public sealed record ComparisonAsterStockReserved(
    string RunId,
    long Seq,
    long SentTimestamp,
    string OrderId,
    int Qty,
    string Padding);

// =============================================================================
// Payload Sizing Parity Helper (ADR-030 R30-1)
// =============================================================================

public static class ComparisonPayloadHelper
{
    private static readonly JsonSerializerOptions WebJsonOptions = new(JsonSerializerDefaults.Web);

    public static string CreateC1Padding(int targetPayloadBytes, string sampleRunId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sampleRunId);
        return CalibratePadding(
            targetPayloadBytes,
            pad => JsonSerializer.SerializeToUtf8Bytes(
                new ComparisonMessage(sampleRunId, 0L, 1_000_000_000_000L, pad),
                WebJsonOptions).Length);
    }

    public static string CreateC2Padding(int targetPayloadBytes, string sampleRunId)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(sampleRunId);
        return CalibratePadding(
            targetPayloadBytes,
            pad => JsonSerializer.SerializeToUtf8Bytes(
                new ComparisonOrderPlaced(
                    sampleRunId,
                    0L,
                    1_000_000_000_000L,
                    ComparisonWorkflowConstants.ExpectedOrderId,
                    ComparisonWorkflowConstants.ExpectedQuantity,
                    pad),
                WebJsonOptions).Length);
    }

    public static int MeasureC1SerializedBytes(string sampleRunId, string padding) =>
        JsonSerializer.SerializeToUtf8Bytes(
            new ComparisonMessage(sampleRunId, 0L, 1_000_000_000_000L, padding),
            WebJsonOptions).Length;

    public static int MeasureC1AsterSerializedBytes(string sampleRunId, string padding) =>
        JsonSerializer.SerializeToUtf8Bytes(
            new ComparisonAsterMessage(sampleRunId, 0L, 1_000_000_000_000L, padding),
            WebJsonOptions).Length;

    public static int MeasureC2SerializedBytes(string sampleRunId, string padding) =>
        JsonSerializer.SerializeToUtf8Bytes(
            new ComparisonOrderPlaced(
                sampleRunId,
                0L,
                1_000_000_000_000L,
                ComparisonWorkflowConstants.ExpectedOrderId,
                ComparisonWorkflowConstants.ExpectedQuantity,
                padding),
            WebJsonOptions).Length;

    public static int MeasureC2AsterSerializedBytes(string sampleRunId, string padding) =>
        JsonSerializer.SerializeToUtf8Bytes(
            new ComparisonAsterOrderPlaced(
                sampleRunId,
                0L,
                1_000_000_000_000L,
                ComparisonWorkflowConstants.ExpectedOrderId,
                ComparisonWorkflowConstants.ExpectedQuantity,
                padding),
            WebJsonOptions).Length;

    private static string CalibratePadding(int targetPayloadBytes, Func<string, int> measureBytes)
    {
        if (targetPayloadBytes <= 0)
        {
            return string.Empty;
        }

        var emptyLen = measureBytes(string.Empty);
        var padLen = Math.Max(0, targetPayloadBytes - emptyLen);
        var candidate = padLen == 0 ? string.Empty : new string('a', padLen);
        var actual = measureBytes(candidate);
        if (actual == targetPayloadBytes)
        {
            return candidate;
        }

        var adjusted = Math.Max(0, padLen + (targetPayloadBytes - actual));
        return adjusted == 0 ? string.Empty : new string('a', adjusted);
    }
}

// =============================================================================
// Correctness, Concurrency, and C2 Workflow Step-Order Trackers
// =============================================================================

public sealed class ConcurrencyProbe
{
    private int _inFlight;
    private int _maxInFlight;
    private int _secondaryInFlight;
    private int _maxSecondaryInFlight;

    public int MaxInFlight => Volatile.Read(ref _maxInFlight);
    public int MaxSecondaryInFlight => Volatile.Read(ref _maxSecondaryInFlight);

    public void Enter() => EnterCounter(ref _inFlight, ref _maxInFlight);

    public void Exit() => Interlocked.Decrement(ref _inFlight);

    public void EnterSecondary() => EnterCounter(ref _secondaryInFlight, ref _maxSecondaryInFlight);

    public void ExitSecondary() => Interlocked.Decrement(ref _secondaryInFlight);

    public void Reset()
    {
        Volatile.Write(ref _inFlight, 0);
        Volatile.Write(ref _maxInFlight, 0);
        Volatile.Write(ref _secondaryInFlight, 0);
        Volatile.Write(ref _maxSecondaryInFlight, 0);
    }

    private static void EnterCounter(ref int currentField, ref int maxField)
    {
        var current = Interlocked.Increment(ref currentField);
        while (true)
        {
            var observedMax = Volatile.Read(ref maxField);
            if (current <= observedMax)
            {
                return;
            }

            if (Interlocked.CompareExchange(ref maxField, current, observedMax) == observedMax)
            {
                return;
            }
        }
    }
}

public sealed class ComparisonWorkflowTracker
{
    private readonly int[] _stages;
    private readonly LoadCorrectnessTracker _correctnessTracker;
    private long _step1Count;
    private long _step2Count;
    private long _step3Count;
    private long _orderViolations;
    private long _invalidPayloads;

    public ComparisonWorkflowTracker(long expectedCount, LoadCorrectnessTracker correctnessTracker)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(expectedCount);
        ArgumentNullException.ThrowIfNull(correctnessTracker);
        _stages = expectedCount > 0 ? new int[expectedCount] : [];
        _correctnessTracker = correctnessTracker;
    }

    public long Step1Count => Volatile.Read(ref _step1Count);
    public long Step2Count => Volatile.Read(ref _step2Count);
    public long Step3Count => Volatile.Read(ref _step3Count);
    public long OrderViolations => Volatile.Read(ref _orderViolations);
    public long InvalidPayloads => Volatile.Read(ref _invalidPayloads);

    public void RecordInvalidPayload() => Interlocked.Increment(ref _invalidPayloads);

    public void RecordStep1(long seq)
    {
        if (seq < 0 || seq >= _stages.Length)
        {
            Interlocked.Increment(ref _orderViolations);
            return;
        }

        // Initial stage must be 0; duplicate deliveries of the same seq may observe >= 1.
        Interlocked.CompareExchange(ref _stages[seq], 1, 0);
        Interlocked.Increment(ref _step1Count);
    }

    public void RecordStep2(long seq)
    {
        if (seq < 0 || seq >= _stages.Length)
        {
            Interlocked.Increment(ref _orderViolations);
            return;
        }

        var prev = Interlocked.CompareExchange(ref _stages[seq], 2, 1);
        if (prev < 1)
        {
            Interlocked.Increment(ref _orderViolations);
        }

        Interlocked.Increment(ref _step2Count);
    }

    public void RecordStep3AndComplete(long seq, long sentTimestamp)
    {
        if (seq < 0 || seq >= _stages.Length)
        {
            Interlocked.Increment(ref _orderViolations);
            _correctnessTracker.RecordDelivery(seq, sentTimestamp);
            return;
        }

        var prev = Interlocked.CompareExchange(ref _stages[seq], 3, 2);
        if (prev < 2)
        {
            Interlocked.Increment(ref _orderViolations);
        }

        Interlocked.Increment(ref _step3Count);
        _correctnessTracker.RecordDelivery(seq, sentTimestamp);
    }

    public bool VerifyAllSteps(long expectedCount, out string? failureReason)
    {
        if (InvalidPayloads > 0)
        {
            failureReason = $"C2 workflow observed {InvalidPayloads} invalid payload(s).";
            return false;
        }

        if (OrderViolations > 0)
        {
            failureReason = $"C2 workflow observed {OrderViolations} step-ordering violation(s).";
            return false;
        }

        if (Step1Count < expectedCount || Step2Count < expectedCount || Step3Count < expectedCount)
        {
            failureReason = $"C2 workflow step counts incomplete (step1={Step1Count}, step2={Step2Count}, step3={Step3Count}, expected={expectedCount}).";
            return false;
        }

        failureReason = null;
        return true;
    }
}

public sealed class ComparisonTrackerRegistry
{
    private readonly ConcurrentDictionary<string, Entry> _entries = new(StringComparer.Ordinal);

    private sealed record Entry(LoadCorrectnessTracker Tracker, ComparisonWorkflowTracker? Workflow);

    public void Register(string runId, LoadCorrectnessTracker tracker, ComparisonWorkflowTracker? workflow = null)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(runId);
        ArgumentNullException.ThrowIfNull(tracker);
        _entries[runId] = new Entry(tracker, workflow);
    }

    public void Unregister(string runId) => _entries.TryRemove(runId, out _);

    public void RecordC1Delivery(string runId, long seq, long sentTimestamp)
    {
        if (_entries.TryGetValue(runId, out var entry))
        {
            entry.Tracker.RecordDelivery(seq, sentTimestamp);
        }
    }

    public void RecordC2Step1(string runId, long seq, string orderId, int quantity)
    {
        if (_entries.TryGetValue(runId, out var entry) && entry.Workflow is { } wf)
        {
            if (!string.Equals(orderId, ComparisonWorkflowConstants.ExpectedOrderId, StringComparison.Ordinal)
                || quantity != ComparisonWorkflowConstants.ExpectedQuantity)
            {
                wf.RecordInvalidPayload();
            }

            wf.RecordStep1(seq);
        }
    }

    public void RecordC2Step2(string runId, long seq, string orderId, int quantity)
    {
        if (_entries.TryGetValue(runId, out var entry) && entry.Workflow is { } wf)
        {
            if (!string.Equals(orderId, ComparisonWorkflowConstants.ExpectedOrderId, StringComparison.Ordinal)
                || quantity != ComparisonWorkflowConstants.ExpectedQuantity)
            {
                wf.RecordInvalidPayload();
            }

            wf.RecordStep2(seq);
        }
    }

    public void RecordC2Step3(string runId, long seq, long sentTimestamp, string orderId, int qty, bool reservationOk)
    {
        if (_entries.TryGetValue(runId, out var entry) && entry.Workflow is { } wf)
        {
            if (!reservationOk
                || !string.Equals(orderId, ComparisonWorkflowConstants.ExpectedOrderId, StringComparison.Ordinal)
                || qty != ComparisonWorkflowConstants.ExpectedQuantity)
            {
                wf.RecordInvalidPayload();
            }

            wf.RecordStep3AndComplete(seq, sentTimestamp);
        }
    }
}
