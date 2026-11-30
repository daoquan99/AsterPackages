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

    /// <summary>Creates the <c>Func&lt;TSource, TDestination, int, TDestination&gt;</c> used for map-into-existing.</summary>
    public abstract Delegate CreateIntoDelegate(int maxDepth);
}

internal sealed class GeneratedMapEntry<TSource, TDestination> : GeneratedMapEntry
{
    private readonly GeneratedMapFunc<TSource, TDestination> _map;
    private readonly GeneratedMapIntoFunc<TSource, TDestination>? _mapInto;

    public GeneratedMapEntry(
        GeneratedMapFunc<TSource, TDestination> map,
        GeneratedMapIntoFunc<TSource, TDestination>? mapInto,
        string fingerprint)
        : base(typeof(TSource), typeof(TDestination), fingerprint)
    {
        _map = map;
        _mapInto = mapInto;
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

    public override Delegate CreateIntoDelegate(int maxDepth)
    {
        var mapInto = _mapInto;
        if (mapInto is null)
        {
            var message =
                $"Generated mapping from '{TypeNameFormatter.Format(typeof(TSource))}' to '{TypeNameFormatter.Format(typeof(TDestination))}' does not support mapping into an existing destination instance.";
            return new Func<TSource, TDestination, int, TDestination>((_, _, _) => throw new MappingException(message));
        }

        return new Func<TSource, TDestination, int, TDestination>(
            (source, destination, depth) => mapInto(source, destination, depth, maxDepth));
    }
}
