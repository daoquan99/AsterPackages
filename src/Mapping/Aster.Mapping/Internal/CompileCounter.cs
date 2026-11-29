namespace Aster.Mapping.Internal;

internal sealed class CompileCounter
{
    private int _count;

    public int Count => Volatile.Read(ref _count);

    public int Increment() => Interlocked.Increment(ref _count);
}
