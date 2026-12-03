namespace Aster.LoadHarness;

internal static class OutboxEnqueueBatchHelper
{
    public static long CountBatches(long totalMessages, int batchSize)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(batchSize, 1);
        if (totalMessages <= 0)
        {
            return 0;
        }

        var (quotient, remainder) = Math.DivRem(totalMessages, batchSize);
        return remainder > 0 ? quotient + 1 : quotient;
    }

    public static (long StartSeq, int Count) GetBatchSlice(long batchIndex, long totalMessages, int batchSize)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(batchIndex);
        ArgumentOutOfRangeException.ThrowIfLessThan(batchSize, 1);

        var startSeq = batchIndex * batchSize;
        var remaining = totalMessages - startSeq;
        if (remaining <= 0)
        {
            return (startSeq, 0);
        }

        return (startSeq, (int)Math.Min(batchSize, remaining));
    }
}
