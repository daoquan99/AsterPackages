using System.Numerics;

namespace Aster.LoadHarness;

/// <summary>
/// Zero-allocation log-bucketed latency histogram with power-of-2 exponent groups and 256 sub-buckets per octave
/// (worst-case relative quantization error &lt; 0.4%, well within the 1% percentile accuracy budget in ADR-025).
/// </summary>
public sealed class LatencyHistogram
{
    private const int ExactLimit = 512;
    private const int SubBucketBits = 8;
    private const int SubBucketCount = 1 << SubBucketBits; // 256
    private const int MaxShift = 54; // Covers up to 2^62 - 1
    private const int TotalBuckets = ExactLimit + (MaxShift * SubBucketCount);

    private readonly long[] _buckets = new long[TotalBuckets];
    private long _count;
    private long _min = long.MaxValue;
    private long _max;
    private double _sum;

    public long Count => _count;

    public long Min => _count == 0 ? 0 : _min;

    public long Max => _count == 0 ? 0 : _max;

    public double Mean => _count == 0 ? 0.0 : _sum / _count;

    public void Record(long value)
    {
        if (value < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(value), value, "Histogram value cannot be negative.");
        }

        var idx = GetBucketIndex(value);
        _buckets[idx]++;
        _count++;
        if (value < _min)
        {
            _min = value;
        }

        if (value > _max)
        {
            _max = value;
        }

        _sum += value;
    }

    public long GetPercentile(double percentile)
    {
        if (double.IsNaN(percentile) || percentile < 0.0 || percentile > 1.0)
        {
            throw new ArgumentOutOfRangeException(nameof(percentile), percentile, "Percentile must be between 0.0 and 1.0.");
        }

        if (_count == 0)
        {
            return 0;
        }

        if (percentile == 0.0)
        {
            return _min;
        }

        if (percentile == 1.0)
        {
            return _max;
        }

        var targetRank = (long)Math.Ceiling(percentile * _count);
        if (targetRank < 1)
        {
            targetRank = 1;
        }

        long cumulative = 0;
        for (var i = 0; i < _buckets.Length; i++)
        {
            var bucketCount = _buckets[i];
            if (bucketCount == 0)
            {
                continue;
            }

            cumulative += bucketCount;
            if (cumulative >= targetRank)
            {
                var estimate = GetBucketMidpoint(i);
                return Math.Clamp(estimate, _min, _max);
            }
        }

        return _max;
    }

    public void Reset()
    {
        Array.Clear(_buckets);
        _count = 0;
        _min = long.MaxValue;
        _max = 0;
        _sum = 0;
    }

    private static int GetBucketIndex(long value)
    {
        if (value < ExactLimit)
        {
            return (int)value;
        }

        var msb = BitOperations.Log2((ulong)value); // >= 9
        var shift = msb - SubBucketBits; // >= 1
        if (shift > MaxShift)
        {
            return TotalBuckets - 1;
        }

        var sub = (int)((value >> shift) & (SubBucketCount - 1));
        return ExactLimit + ((shift - 1) * SubBucketCount) + sub;
    }

    private static long GetBucketMidpoint(int index)
    {
        if (index < ExactLimit)
        {
            return index;
        }

        var offset = index - ExactLimit;
        var shift = (offset / SubBucketCount) + 1;
        var sub = offset % SubBucketCount;
        var lower = ((long)(SubBucketCount + sub)) << shift;
        return lower + (1L << (shift - 1));
    }
}
