using System.Collections.Frozen;
using Aster.Mapping.Internal;

namespace Aster.Mapping;

internal sealed class CompiledMapper : IMapper
{
    private readonly FrozenDictionary<MapKey, Delegate> _createMaps;
    private readonly FrozenDictionary<MapKey, Delegate> _objectCreateMaps;
    private readonly FrozenDictionary<MapKey, Delegate> _intoExistingMaps;

    public CompiledMapper(
        FrozenDictionary<MapKey, Delegate> createMaps,
        FrozenDictionary<MapKey, Delegate> objectCreateMaps,
        FrozenDictionary<MapKey, Delegate> intoExistingMaps,
        CompileCounter compileCounter)
    {
        _createMaps = createMaps;
        _objectCreateMaps = objectCreateMaps;
        _intoExistingMaps = intoExistingMaps;
        CompileCounter = compileCounter;
    }

    internal CompileCounter CompileCounter { get; }

    internal int CompileCount => CompileCounter.Count;

    /// <summary>Number of nested-map sites inlined at build time (diagnostics for tests; tech-design-p6-p9 §5.2).</summary>
    internal int InlinedNestedMapCount { get; init; }

    /// <summary>Number of nested-map sites that call the slot delegate (recursive, budget or depth fallback).</summary>
    internal int SlotNestedMapCount { get; init; }

    public TDestination Map<TSource, TDestination>(TSource source)
    {
        ArgumentNullException.ThrowIfNull(source);

        if (_createMaps.TryGetValue(new MapKey(typeof(TSource), typeof(TDestination)), out var del))
        {
            return ((Func<TSource, int, TDestination>)del)(source, 0);
        }

        throw CreateMissingMapException(typeof(TSource), typeof(TDestination));
    }

    public TDestination Map<TDestination>(object source)
    {
        ArgumentNullException.ThrowIfNull(source);

        var sourceType = source.GetType();
        if (_objectCreateMaps.TryGetValue(new MapKey(sourceType, typeof(TDestination)), out var del))
        {
            return ((Func<object, int, TDestination>)del)(source, 0);
        }

        throw CreateMissingMapException(sourceType, typeof(TDestination));
    }

    public TDestination Map<TSource, TDestination>(TSource source, TDestination destination)
    {
        ArgumentNullException.ThrowIfNull(source);
        ArgumentNullException.ThrowIfNull(destination);

        if (_intoExistingMaps.TryGetValue(new MapKey(typeof(TSource), typeof(TDestination)), out var del))
        {
            return ((Func<TSource, TDestination, int, TDestination>)del)(source, destination, 0);
        }

        throw CreateMissingMapException(typeof(TSource), typeof(TDestination));
    }

    private static MappingException CreateMissingMapException(Type sourceType, Type destinationType) =>
        new($"No mapping configured from '{TypeNameFormatter.Format(sourceType)}' to '{TypeNameFormatter.Format(destinationType)}'.");
}
