using System.Collections.Concurrent;
using System.Diagnostics;

namespace Aster.LoadHarness.Reporting;

/// <summary>
/// Bounded-memory, thread-safe sequence tracker for multi-hour soak and chaos runs.
/// Partitions sequence space into 65,536-bit blocks (8 KiB each) and retires contiguous completed
/// blocks behind a trailing safety window so memory stays O(1) across billions of messages.
/// </summary>
public sealed class SoakSequenceTracker
{
    public static readonly TimeSpan DefaultLatencyWindowDuration = TimeSpan.FromMinutes(10);

    internal const int BlockShift = 16;
    internal const int BlockSize = 1 << BlockShift; // 65,536
    private const int BlockMask = BlockSize - 1;
    private const int WordsPerBlock = BlockSize >> 6; // 1,024 ulongs = 8 KiB
    private const int RetainTrailingCompletedBlocks = 2;

    private readonly TimeProvider _timeProvider;
    private readonly TimeSpan _latencyWindowDuration;
    private readonly ConcurrentDictionary<long, BlockState> _blocks = new();
    private readonly LatencyHistogram _histogram = new();
    private readonly LatencyHistogram _intervalHistogram = new();
    private readonly LatencyHistogram _currentWindowHistogram = new();
    private readonly List<SoakLatencyWindow> _completedWindows = [];
    private readonly object _histGate = new();
    private readonly object _retireLock = new();
    private readonly TaskCompletionSource _allReceivedTcs = new(TaskCreationOptions.RunContinuationsAsynchronously);

    private long _windowStartTimestamp;
    private int _currentWindowIndex;
    private bool _hasWindowSamples;
    private long _retiredBelowBlock;
    private long _nextContiguousCompleteBlock;
    private long _uniqueReceived;
    private long _duplicateDeliveries;
    private long _totalDeliveries;
    private long _unexpectedDeliveries;
    private long _expectedTotal = -1;

    public SoakSequenceTracker()
        : this(TimeProvider.System, DefaultLatencyWindowDuration)
    {
    }

    internal SoakSequenceTracker(TimeProvider timeProvider, TimeSpan? latencyWindowDuration = null)
    {
        ArgumentNullException.ThrowIfNull(timeProvider);
        var windowDuration = latencyWindowDuration ?? DefaultLatencyWindowDuration;
        if (windowDuration < TimeSpan.FromSeconds(1))
        {
            throw new ArgumentOutOfRangeException(
                nameof(latencyWindowDuration),
                latencyWindowDuration,
                "Latency window duration must be at least 1 second.");
        }

        _timeProvider = timeProvider;
        _latencyWindowDuration = windowDuration;
        _windowStartTimestamp = _timeProvider.GetTimestamp();
    }

    public long UniqueReceived => Volatile.Read(ref _uniqueReceived);

    public long DuplicateDeliveries => Volatile.Read(ref _duplicateDeliveries);

    public long TotalDeliveries => Volatile.Read(ref _totalDeliveries);

    public long UnexpectedDeliveries => Volatile.Read(ref _unexpectedDeliveries);

    public int ActiveBlockCount => _blocks.Count;

    public void RecordDelivery(long sequence, long sentTimestamp)
    {
        RecordLatencySample(sentTimestamp);
        RecordArrivalOnly(sequence);
    }

    public void RecordArrivalOnly(long sequence)
    {
        if (sequence < 0)
        {
            Interlocked.Increment(ref _unexpectedDeliveries);
            return;
        }

        Interlocked.Increment(ref _totalDeliveries);

        var blockIndex = sequence >> BlockShift;
        if (blockIndex < Volatile.Read(ref _retiredBelowBlock))
        {
            Interlocked.Increment(ref _duplicateDeliveries);
            return;
        }

        var localIndex = (int)(sequence & BlockMask);
        var wordIndex = localIndex >> 6;
        var bitMask = 1UL << (localIndex & 63);

        var block = _blocks.GetOrAdd(blockIndex, static _ => new BlockState());
        var completedBlock = false;

        lock (block.SyncRoot)
        {
            if (blockIndex < Volatile.Read(ref _retiredBelowBlock))
            {
                Interlocked.Increment(ref _duplicateDeliveries);
                return;
            }

            if ((block.Bitmap[wordIndex] & bitMask) != 0)
            {
                Interlocked.Increment(ref _duplicateDeliveries);
                return;
            }

            block.Bitmap[wordIndex] |= bitMask;
            block.UniqueHits++;
            completedBlock = block.UniqueHits == BlockSize;
        }

        var unique = Interlocked.Increment(ref _uniqueReceived);
        var expected = Volatile.Read(ref _expectedTotal);
        if (expected >= 0 && unique >= expected)
        {
            _allReceivedTcs.TrySetResult();
        }

        if (completedBlock)
        {
            TryRetireCompletedBlocks();
        }
    }

    public void BeginLatencyWindows()
    {
        lock (_histGate)
        {
            _windowStartTimestamp = _timeProvider.GetTimestamp();
            _currentWindowIndex = 0;
            _hasWindowSamples = false;
            _completedWindows.Clear();
            _currentWindowHistogram.Reset();
            _intervalHistogram.Reset();
        }
    }

    public void RecordLatencySample(long sentTimestamp)
    {
        if (sentTimestamp <= 0)
        {
            return;
        }

        var nowTs = _timeProvider.GetTimestamp();
        var elapsed = _timeProvider.GetElapsedTime(sentTimestamp, nowTs);
        var micros = Math.Max(0L, (long)Math.Round(elapsed.TotalMicroseconds));
        lock (_histGate)
        {
            _histogram.Record(micros);
            _intervalHistogram.Record(micros);

            var sinceStart = _timeProvider.GetElapsedTime(_windowStartTimestamp, nowTs);
            var targetWindowLong = sinceStart <= TimeSpan.Zero
                ? 0L
                : sinceStart.Ticks / _latencyWindowDuration.Ticks;
            var targetWindow = (int)Math.Min(targetWindowLong, int.MaxValue);

            if (targetWindow > _currentWindowIndex)
            {
                FlushActiveWindowLocked(targetWindow);
            }

            _currentWindowHistogram.Record(micros);
            _hasWindowSamples = true;
        }
    }

    public void NotifyProducerCompleted(long totalPublished)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(totalPublished);
        Volatile.Write(ref _expectedTotal, totalPublished);
        if (UniqueReceived >= totalPublished)
        {
            _allReceivedTcs.TrySetResult();
        }
    }

    public async Task WaitForAllPublishedReceivedAsync(long expectedTotal, TimeSpan timeout, CancellationToken cancellationToken)
    {
        NotifyProducerCompleted(expectedTotal);
        if (UniqueReceived >= expectedTotal)
        {
            return;
        }

        using var timeoutCts = new CancellationTokenSource(timeout);
        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCts.Token);
        try
        {
            await _allReceivedTcs.Task.WaitAsync(linkedCts.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (timeoutCts.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException(
                $"Timed out after {timeout.TotalSeconds:F1}s waiting for soak/chaos drain ({UniqueReceived}/{expectedTotal} unique received, missing {GetMissingCount(expectedTotal)}).");
        }
    }

    public long GetMissingCount(long totalExpected) =>
        Math.Max(0L, totalExpected - UniqueReceived);

    public IReadOnlyList<long> GetSampleMissingSequences(long totalExpected, int maxSamples = 10)
    {
        if (totalExpected <= 0 || maxSamples <= 0)
        {
            return [];
        }

        var missing = new List<long>(Math.Min(maxSamples, 32));
        var startBlock = Volatile.Read(ref _retiredBelowBlock);
        var endBlock = (totalExpected - 1) >> BlockShift;

        for (var blockIndex = startBlock; blockIndex <= endBlock && missing.Count < maxSamples; blockIndex++)
        {
            var blockStartSeq = blockIndex << BlockShift;
            var blockLimit = (int)Math.Min(BlockSize, totalExpected - blockStartSeq);
            if (!_blocks.TryGetValue(blockIndex, out var block))
            {
                for (var i = 0; i < blockLimit && missing.Count < maxSamples; i++)
                {
                    missing.Add(blockStartSeq + i);
                }

                continue;
            }

            lock (block.SyncRoot)
            {
                if (block.UniqueHits >= blockLimit && blockIndex < endBlock)
                {
                    continue;
                }

                for (var i = 0; i < blockLimit && missing.Count < maxSamples; i++)
                {
                    var word = i >> 6;
                    var bit = 1UL << (i & 63);
                    if ((block.Bitmap[word] & bit) == 0)
                    {
                        missing.Add(blockStartSeq + i);
                    }
                }
            }
        }

        return missing;
    }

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

    public (double P50Ms, double P99Ms, double MaxMs, long SampleCount)? ConsumeIntervalLatencySummaryMs()
    {
        lock (_histGate)
        {
            if (_intervalHistogram.Count == 0)
            {
                return null;
            }

            var summary = (
                _intervalHistogram.GetPercentile(0.50) / 1000.0,
                _intervalHistogram.GetPercentile(0.99) / 1000.0,
                _intervalHistogram.Max / 1000.0,
                _intervalHistogram.Count);
            _intervalHistogram.Reset();
            return summary;
        }
    }

    public IReadOnlyList<SoakLatencyWindow> GetLatencyWindowsMs()
    {
        var nowTs = _timeProvider.GetTimestamp();
        lock (_histGate)
        {
            if (!_hasWindowSamples && _completedWindows.Count == 0)
            {
                return [];
            }

            var windowSeconds = _latencyWindowDuration.TotalSeconds;
            var result = new List<SoakLatencyWindow>(_completedWindows.Count + 1);
            result.AddRange(_completedWindows);

            if (_currentWindowHistogram.Count > 0 || result.Count > 0)
            {
                var startSec = _currentWindowIndex * windowSeconds;
                var elapsedSec = Math.Max(startSec, _timeProvider.GetElapsedTime(_windowStartTimestamp, nowTs).TotalSeconds);
                var endSec = Math.Min((_currentWindowIndex + 1) * windowSeconds, elapsedSec);
                result.Add(CreateWindowSnapshot(_currentWindowIndex, startSec, endSec, _currentWindowHistogram));
            }

            return result;
        }
    }

    private void FlushActiveWindowLocked(int targetWindow)
    {
        var windowSeconds = _latencyWindowDuration.TotalSeconds;
        for (var idx = _currentWindowIndex; idx < targetWindow; idx++)
        {
            if (idx == _currentWindowIndex)
            {
                _completedWindows.Add(CreateWindowSnapshot(
                    idx,
                    idx * windowSeconds,
                    (idx + 1) * windowSeconds,
                    _currentWindowHistogram));
                _currentWindowHistogram.Reset();
            }
            else
            {
                _completedWindows.Add(new SoakLatencyWindow(
                    idx,
                    idx * windowSeconds,
                    (idx + 1) * windowSeconds,
                    0,
                    0.0,
                    0.0,
                    0.0,
                    0.0));
            }
        }

        _currentWindowIndex = targetWindow;
    }

    private static SoakLatencyWindow CreateWindowSnapshot(
        int windowIndex,
        double startSeconds,
        double endSeconds,
        LatencyHistogram histogram)
    {
        if (histogram.Count == 0)
        {
            return new SoakLatencyWindow(windowIndex, startSeconds, endSeconds, 0, 0.0, 0.0, 0.0, 0.0);
        }

        return new SoakLatencyWindow(
            windowIndex,
            startSeconds,
            endSeconds,
            histogram.Count,
            histogram.GetPercentile(0.50) / 1000.0,
            histogram.GetPercentile(0.90) / 1000.0,
            histogram.GetPercentile(0.99) / 1000.0,
            histogram.Max / 1000.0);
    }

    private void TryRetireCompletedBlocks()
    {
        if (!Monitor.TryEnter(_retireLock))
        {
            return;
        }

        try
        {
            while (_blocks.TryGetValue(_nextContiguousCompleteBlock, out var b))
            {
                int hits;
                lock (b.SyncRoot)
                {
                    hits = b.UniqueHits;
                }

                if (hits < BlockSize)
                {
                    break;
                }

                _nextContiguousCompleteBlock++;
            }

            var targetRetiredBelow = Math.Max(0L, _nextContiguousCompleteBlock - RetainTrailingCompletedBlocks);
            var currentRetired = Volatile.Read(ref _retiredBelowBlock);
            if (targetRetiredBelow > currentRetired)
            {
                Volatile.Write(ref _retiredBelowBlock, targetRetiredBelow);
                for (var bIdx = currentRetired; bIdx < targetRetiredBelow; bIdx++)
                {
                    if (_blocks.TryRemove(bIdx, out var removed))
                    {
                        lock (removed.SyncRoot)
                        {
                            // Ensure any concurrent reader observing the block sees _retiredBelowBlock before release.
                        }
                    }
                }
            }
        }
        finally
        {
            Monitor.Exit(_retireLock);
        }
    }

    private sealed class BlockState
    {
        public readonly object SyncRoot = new();
        public readonly ulong[] Bitmap = new ulong[WordsPerBlock];
        public int UniqueHits;
    }
}
