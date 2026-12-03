using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;

namespace Aster.Mapping.Internal;

/// <summary>
/// A compile-time generated map registered through <see cref="MappingConfiguration.AddGeneratedMap{TSource, TDestination}"/>.
/// </summary>
internal abstract class GeneratedMapEntry
{
    protected GeneratedMapEntry(Type sourceType, Type destinationType, string fingerprint)
    {
        SourceType = sourceType;
        DestinationType = destinationType;
        Fingerprint = fingerprint;
    }

    public Type SourceType { get; }

    public Type DestinationType { get; }

    public MapKey Key => new(SourceType, DestinationType);

    public string Fingerprint { get; }

    /// <summary>Creates the <c>Func&lt;TSource, int, TDestination&gt;</c> used by the runtime mapper and nested slots.</summary>
    public abstract Delegate CreateDelegate(int maxDepth);

    /// <summary>Creates the <c>Func&lt;object, int, TDestination&gt;</c> used by <see cref="IMapper.Map{TDestination}(object)"/>.</summary>
    public abstract Delegate CreateObjectDelegate(Delegate createDelegate);

    /// <summary>Gets or lazily creates the <c>Func&lt;object, int, TDestination&gt;</c> used by <see cref="IMapper.Map{TDestination}(object)"/>.</summary>
    public abstract Delegate GetOrCreateObjectDelegate(int maxDepth);

    /// <summary>Creates the <c>Func&lt;TSource, TDestination, int, TDestination&gt;</c> used for map-into-existing.</summary>
    public abstract Delegate CreateIntoDelegate(int maxDepth);
}

internal sealed class GeneratedMapEntry<TSource, TDestination> : GeneratedMapEntry
{
    private readonly GeneratedMapFunc<TSource, TDestination> _map;
    private readonly GeneratedMapIntoFunc<TSource, TDestination>? _mapInto;
    private CachedObjectDelegate? _objectDelegate;

    public GeneratedMapEntry(
        GeneratedMapFunc<TSource, TDestination> map,
        GeneratedMapIntoFunc<TSource, TDestination>? mapInto,
        string fingerprint)
        : base(typeof(TSource), typeof(TDestination), fingerprint)
    {
        _map = map;
        _mapInto = mapInto;
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public TDestination InvokeMap(TSource source, int maxDepth) => _map(source, 0, maxDepth);

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public TDestination InvokeMapInto(TSource source, TDestination destination, int maxDepth)
    {
        if (_mapInto is null)
        {
            ThrowMapIntoNotSupported();
        }

        return _mapInto(source, destination, 0, maxDepth);
    }

    public override Delegate CreateDelegate(int maxDepth)
    {
        var map = _map;
        return new Func<TSource, int, TDestination>((source, depth) => map(source, depth, maxDepth));
    }

    public override Delegate CreateObjectDelegate(Delegate createDelegate)
    {
        var typed = (Func<TSource, int, TDestination>)createDelegate;
        return new Func<object, int, TDestination>((source, depth) => typed((TSource)source, depth));
    }

    public override Delegate GetOrCreateObjectDelegate(int maxDepth)
    {
        var cached = Volatile.Read(ref _objectDelegate);
        if (cached is not null && cached.MaxDepth == maxDepth)
        {
            return cached.Delegate;
        }

        var map = _map;
        var del = new Func<object, int, TDestination>((source, depth) => map((TSource)source, depth, maxDepth));
        var holder = new CachedObjectDelegate(maxDepth, del);
        var existing = Interlocked.CompareExchange(ref _objectDelegate, holder, cached);
        if (ReferenceEquals(existing, cached))
        {
            return del;
        }

        return existing is not null && existing.MaxDepth == maxDepth ? existing.Delegate : del;
    }

    public override Delegate CreateIntoDelegate(int maxDepth)
    {
        var mapInto = _mapInto;
        if (mapInto is null)
        {
            return new Func<TSource, TDestination, int, TDestination>(static (_, _, _) =>
            {
                ThrowMapIntoNotSupported();
                return default!;
            });
        }

        return new Func<TSource, TDestination, int, TDestination>(
            (source, destination, depth) => mapInto(source, destination, depth, maxDepth));
    }

    [DoesNotReturn]
    private static void ThrowMapIntoNotSupported() =>
        throw new MappingException(
            $"Generated mapping from '{TypeNameFormatter.Format(typeof(TSource))}' to '{TypeNameFormatter.Format(typeof(TDestination))}' does not support mapping into an existing destination instance.");

    private sealed class CachedObjectDelegate(int maxDepth, Func<object, int, TDestination> del)
    {
        public readonly int MaxDepth = maxDepth;
        public readonly Func<object, int, TDestination> Delegate = del;
    }
}
