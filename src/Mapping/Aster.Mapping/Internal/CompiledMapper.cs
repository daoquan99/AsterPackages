using System.Collections.Frozen;
using System.Runtime.CompilerServices;
using Aster.Mapping.Internal;

namespace Aster.Mapping;

internal sealed class CompiledMapper : IMapper
{
    private readonly FrozenDictionary<MapKey, Delegate>? _createMaps;
    private readonly FrozenDictionary<MapKey, Delegate>? _objectCreateMaps;
    private readonly FrozenDictionary<MapKey, Delegate>? _intoExistingMaps;
    private readonly GeneratedMapEntry? _singleGeneratedMap;
    private readonly Dictionary<MapKey, GeneratedMapEntry>? _generatedMaps;
    private readonly int _maxDepth;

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

    public CompiledMapper(
        List<GeneratedMapEntry> generatedMaps,
        int maxDepth,
        CompileCounter compileCounter)
    {
        _maxDepth = maxDepth;
        CompileCounter = compileCounter;

        if (generatedMaps.Count == 1)
        {
            _singleGeneratedMap = generatedMaps[0];
        }
        else if (generatedMaps.Count > 1)
        {
            var map = new Dictionary<MapKey, GeneratedMapEntry>(generatedMaps.Count, MapKeyComparer.Instance);
            for (var i = 0; i < generatedMaps.Count; i++)
            {
                var entry = generatedMaps[i];
                map.Add(entry.Key, entry);
            }

            _generatedMaps = map;
        }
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

        if (_createMaps is not null)
        {
            if (_createMaps.TryGetValue(new MapKey(typeof(TSource), typeof(TDestination)), out var del))
            {
                return ((Func<TSource, int, TDestination>)del)(source, 0);
            }

            throw CreateMissingMapException(typeof(TSource), typeof(TDestination));
        }

        if (_singleGeneratedMap is not null)
        {
            if (ReferenceEquals(_singleGeneratedMap.SourceType, typeof(TSource))
                && ReferenceEquals(_singleGeneratedMap.DestinationType, typeof(TDestination)))
            {
                return ((GeneratedMapEntry<TSource, TDestination>)_singleGeneratedMap).InvokeMap(source, _maxDepth);
            }

            throw CreateMissingMapException(typeof(TSource), typeof(TDestination));
        }

        if (_generatedMaps is not null
            && _generatedMaps.TryGetValue(new MapKey(typeof(TSource), typeof(TDestination)), out var entry))
        {
            return ((GeneratedMapEntry<TSource, TDestination>)entry).InvokeMap(source, _maxDepth);
        }

        throw CreateMissingMapException(typeof(TSource), typeof(TDestination));
    }

    public TDestination Map<TDestination>(object source)
    {
        ArgumentNullException.ThrowIfNull(source);

        var sourceType = source.GetType();
        if (_objectCreateMaps is not null)
        {
            if (_objectCreateMaps.TryGetValue(new MapKey(sourceType, typeof(TDestination)), out var del))
            {
                return ((Func<object, int, TDestination>)del)(source, 0);
            }

            throw CreateMissingMapException(sourceType, typeof(TDestination));
        }

        if (_singleGeneratedMap is not null)
        {
            if (ReferenceEquals(_singleGeneratedMap.SourceType, sourceType)
                && ReferenceEquals(_singleGeneratedMap.DestinationType, typeof(TDestination)))
            {
                return ((Func<object, int, TDestination>)_singleGeneratedMap.GetOrCreateObjectDelegate(_maxDepth))(source, 0);
            }

            throw CreateMissingMapException(sourceType, typeof(TDestination));
        }

        if (_generatedMaps is not null
            && _generatedMaps.TryGetValue(new MapKey(sourceType, typeof(TDestination)), out var entry))
        {
            return ((Func<object, int, TDestination>)entry.GetOrCreateObjectDelegate(_maxDepth))(source, 0);
        }

        throw CreateMissingMapException(sourceType, typeof(TDestination));
    }

    public TDestination Map<TSource, TDestination>(TSource source, TDestination destination)
    {
        ArgumentNullException.ThrowIfNull(source);
        ArgumentNullException.ThrowIfNull(destination);

        if (_intoExistingMaps is not null)
        {
            if (_intoExistingMaps.TryGetValue(new MapKey(typeof(TSource), typeof(TDestination)), out var del))
            {
                return ((Func<TSource, TDestination, int, TDestination>)del)(source, destination, 0);
            }

            throw CreateMissingMapException(typeof(TSource), typeof(TDestination));
        }

        if (_singleGeneratedMap is not null)
        {
            if (ReferenceEquals(_singleGeneratedMap.SourceType, typeof(TSource))
                && ReferenceEquals(_singleGeneratedMap.DestinationType, typeof(TDestination)))
            {
                return ((GeneratedMapEntry<TSource, TDestination>)_singleGeneratedMap).InvokeMapInto(source, destination, _maxDepth);
            }

            throw CreateMissingMapException(typeof(TSource), typeof(TDestination));
        }

        if (_generatedMaps is not null
            && _generatedMaps.TryGetValue(new MapKey(typeof(TSource), typeof(TDestination)), out var entry))
        {
            return ((GeneratedMapEntry<TSource, TDestination>)entry).InvokeMapInto(source, destination, _maxDepth);
        }

        throw CreateMissingMapException(typeof(TSource), typeof(TDestination));
    }

    private static MappingException CreateMissingMapException(Type sourceType, Type destinationType) =>
        new($"No mapping configured from '{TypeNameFormatter.Format(sourceType)}' to '{TypeNameFormatter.Format(destinationType)}'.");

    private sealed class MapKeyComparer : IEqualityComparer<MapKey>
    {
        public static readonly MapKeyComparer Instance = new();

        public bool Equals(MapKey x, MapKey y) =>
            ReferenceEquals(x.SourceType, y.SourceType)
            && ReferenceEquals(x.DestinationType, y.DestinationType);

        public int GetHashCode(MapKey obj) =>
            HashCode.Combine(
                RuntimeHelpers.GetHashCode(obj.SourceType),
                RuntimeHelpers.GetHashCode(obj.DestinationType));
    }
}
