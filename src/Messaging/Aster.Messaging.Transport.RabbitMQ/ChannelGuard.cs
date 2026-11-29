namespace Aster.Messaging.Transport.RabbitMQ;

/// <summary>
/// Tracks concurrent usage of a single RabbitMQ publisher channel to guarantee single-writer isolation.
/// </summary>
internal sealed class ChannelGuard
{
    private int _currentInUse;
    private int _maxObservedInUse;
    private long _totalUses;

    public int CurrentInUse => Volatile.Read(ref _currentInUse);

    public int MaxObservedInUse => Volatile.Read(ref _maxObservedInUse);

    public long TotalUses => Volatile.Read(ref _totalUses);

    public Scope Enter()
    {
        Interlocked.Increment(ref _totalUses);
        var current = Interlocked.Increment(ref _currentInUse);
        UpdateMax(ref _maxObservedInUse, current);
        if (current > 1)
        {
            Interlocked.Decrement(ref _currentInUse);
            throw new InvalidOperationException("Concurrent use of the same RabbitMQ publisher channel was detected.");
        }

        return new Scope(this);
    }

    private void Exit() => Interlocked.Decrement(ref _currentInUse);

    private static void UpdateMax(ref int location, int value)
    {
        int current;
        while ((current = Volatile.Read(ref location)) < value)
        {
            if (Interlocked.CompareExchange(ref location, value, current) == current)
            {
                break;
            }
        }
    }

    internal readonly struct Scope(ChannelGuard owner) : IDisposable
    {
        public void Dispose() => owner.Exit();
    }
}
