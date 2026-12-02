using System.Globalization;
using StackExchange.Redis;

namespace Aster.Messaging.Transport.Redis;

internal readonly record struct RedisStreamId(long Milliseconds, long Sequence) : IComparable<RedisStreamId>
{
    public static RedisStreamId Zero => new(0, 0);

    public int CompareTo(RedisStreamId other)
    {
        var ms = Milliseconds.CompareTo(other.Milliseconds);
        return ms != 0 ? ms : Sequence.CompareTo(other.Sequence);
    }

    public static bool operator <(RedisStreamId left, RedisStreamId right) => left.CompareTo(right) < 0;

    public static bool operator >(RedisStreamId left, RedisStreamId right) => left.CompareTo(right) > 0;

    public static bool operator <=(RedisStreamId left, RedisStreamId right) => left.CompareTo(right) <= 0;

    public static bool operator >=(RedisStreamId left, RedisStreamId right) => left.CompareTo(right) >= 0;

    public override string ToString() =>
        string.Create(CultureInfo.InvariantCulture, $"{Milliseconds}-{Sequence}");

    public static bool TryParse(string? value, out RedisStreamId id)
    {
        id = default;
        if (string.IsNullOrEmpty(value))
        {
            return false;
        }

        var dash = value.IndexOf('-');
        if (dash <= 0 || dash >= value.Length - 1)
        {
            return false;
        }

        var msSpan = value.AsSpan(0, dash);
        var seqSpan = value.AsSpan(dash + 1);
        if (!long.TryParse(msSpan, NumberStyles.None, CultureInfo.InvariantCulture, out var ms)
            || !long.TryParse(seqSpan, NumberStyles.None, CultureInfo.InvariantCulture, out var seq))
        {
            return false;
        }

        id = new RedisStreamId(ms, seq);
        return true;
    }

    public static RedisStreamId Parse(string value) =>
        TryParse(value, out var id)
            ? id
            : throw new FormatException($"Invalid Redis stream ID '{value}'.");
}

internal readonly record struct RedisTrimTarget(bool ShouldEmptyStream, RedisStreamId? MinId);

internal static class RedisStreamMath
{
    /// <summary>
    /// Atomically verifies that consumer ARGV[2] has zero pending entries in group ARGV[1]
    /// on stream KEYS[1] before deleting the consumer. Returns 1 if deleted, 0 otherwise.
    /// </summary>
    public const string DelConsumerLuaScript =
        "local p = redis.call('XPENDING', KEYS[1], ARGV[1], '-', '+', 1, ARGV[2])\n"
        + "if #p == 0 then\n"
        + "    redis.call('XGROUP', 'DELCONSUMER', KEYS[1], ARGV[1], ARGV[2])\n"
        + "    return 1\n"
        + "end\n"
        + "return 0";

    /// <summary>
    /// Atomically verifies that stream KEYS[1] exists and has zero consumer groups
    /// before executing XTRIM MAXLEN 0. Prevents TOCTOU loss if a group and XADD arrive concurrently.
    /// </summary>
    public const string TrimIfNoGroupsLuaScript =
        "if redis.call('EXISTS', KEYS[1]) == 0 then\n"
        + "    return 0\n"
        + "end\n"
        + "local groups = redis.call('XINFO', 'GROUPS', KEYS[1])\n"
        + "if #groups == 0 then\n"
        + "    return redis.call('XTRIM', KEYS[1], 'MAXLEN', 0)\n"
        + "end\n"
        + "return 0";

    public static RedisTrimTarget ComputeTrimTarget(
        IReadOnlyList<RedisStreamGroupMetadata> groups,
        IReadOnlyDictionary<string, RedisPendingSummary> pendingByGroup)
    {
        if (groups.Count == 0)
        {
            return new RedisTrimTarget(ShouldEmptyStream: true, MinId: null);
        }

        RedisStreamId? minAcrossGroups = null;

        for (var i = 0; i < groups.Count; i++)
        {
            var group = groups[i];
            RedisStreamId groupWatermark;

            if (group.PendingCount > 0
                && pendingByGroup.TryGetValue(group.Name, out var pending)
                && pending.PendingCount > 0
                && !pending.LowestPendingId.IsNullOrEmpty
                && RedisStreamId.TryParse(pending.LowestPendingId.ToString(), out var lowestPending))
            {
                groupWatermark = lowestPending;
            }
            else if (!group.LastDeliveredId.IsNullOrEmpty
                     && RedisStreamId.TryParse(group.LastDeliveredId.ToString(), out var lastDelivered))
            {
                groupWatermark = lastDelivered;
            }
            else
            {
                groupWatermark = RedisStreamId.Zero;
            }

            if (groupWatermark == RedisStreamId.Zero)
            {
                return new RedisTrimTarget(ShouldEmptyStream: false, MinId: RedisStreamId.Zero);
            }

            minAcrossGroups = minAcrossGroups is null || groupWatermark < minAcrossGroups.Value
                ? groupWatermark
                : minAcrossGroups;
        }

        return new RedisTrimTarget(ShouldEmptyStream: false, MinId: minAcrossGroups ?? RedisStreamId.Zero);
    }
}
