using System.ComponentModel;
using Aster.Mapping.Internal;

namespace Aster.Mapping;

/// <summary>
/// Configures object mappings and custom type converters, then validates and compiles an immutable <see cref="IMapper"/>.
/// </summary>
/// <remarks>
/// When a source enum declares multiple member names with the same underlying numeric value,
/// enum-to-enum and enum-to-string mappings resolve using the first declared member name.
/// Same-type collection types outside the seven supported destination collection shapes
/// (for example <see cref="System.Collections.Immutable.ImmutableArray{T}"/> or
/// <see cref="System.Collections.ObjectModel.ReadOnlyCollection{T}"/>) require an explicit converter.
/// </remarks>
public sealed class MappingConfiguration
{
    private const int MaxAllowedDepth = 1024;

    private readonly List<MapDefinition> _maps = [];
    private readonly HashSet<MapKey> _registeredMapKeys = [];
    private readonly Dictionary<MapKey, ConverterEntry> _converters = [];
    private readonly List<string> _configErrors = [];
    private int _maxDepth = 64;
    private bool _built;

    internal bool InlineNestedMaps { get; set; } = true;

    /// <summary>
    /// Gets or sets the maximum allowed nesting depth for nested object and collection mappings.
    /// Defaults to 64. Must be between 1 and 1024 inclusive.
    /// </summary>
    /// <remarks>
    /// Cycle protection relies on this depth limit and stack-space checks rather than reference tracking;
    /// cyclic graphs throw <see cref="MappingException"/> instead of overflowing the stack.
    /// Because shared references are not memoized, mapping a shared-reference DAG can take up to
    /// O(2^depth) operations in the worst case.
    /// </remarks>
    /// <exception cref="ArgumentOutOfRangeException">Thrown when assigned a value less than 1 or greater than 1024.</exception>
    /// <exception cref="InvalidOperationException">Thrown when modified after <see cref="BuildMapper"/> has been called.</exception>
    public int MaxDepth
    {
        get => _maxDepth;
        set
        {
            ThrowIfBuilt();
            if (value is < 1 or > MaxAllowedDepth)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(value),
                    value,
                    $"MaxDepth must be between 1 and {MaxAllowedDepth}.");
            }

            _maxDepth = value;
        }
    }

    /// <summary>
    /// Registers a mapping from <typeparamref name="TSource"/> to <typeparamref name="TDestination"/>.
    /// </summary>
    /// <typeparam name="TSource">The source type.</typeparam>
    /// <typeparam name="TDestination">The destination type.</typeparam>
    /// <returns>An expression used to configure member rules or reverse mapping.</returns>
    /// <exception cref="InvalidOperationException">Thrown when called after <see cref="BuildMapper"/>.</exception>
    public IMappingExpression<TSource, TDestination> CreateMap<TSource, TDestination>()
    {
        ThrowIfBuilt();
        return RegisterMap<TSource, TDestination>(reverseOf: null);
    }

    /// <summary>
    /// Registers a custom <see cref="ITypeConverter{TSource, TDestination}"/> for converting
    /// <typeparamref name="TSource"/> to <typeparamref name="TDestination"/>.
    /// </summary>
    /// <typeparam name="TSource">The source type.</typeparam>
    /// <typeparam name="TDestination">The destination type.</typeparam>
    /// <param name="converter">The converter instance.</param>
    /// <returns>This <see cref="MappingConfiguration"/> instance for chaining.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="converter"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException">Thrown when called after <see cref="BuildMapper"/>.</exception>
    public MappingConfiguration AddConverter<TSource, TDestination>(ITypeConverter<TSource, TDestination> converter)
    {
        ThrowIfBuilt();
        ArgumentNullException.ThrowIfNull(converter);

        Func<TSource, TDestination> func = converter.Convert;
        RegisterConverter(typeof(TSource), typeof(TDestination), func);
        return this;
    }

    /// <summary>
    /// Registers a custom conversion delegate for converting
    /// <typeparamref name="TSource"/> to <typeparamref name="TDestination"/>.
    /// </summary>
    /// <typeparam name="TSource">The source type.</typeparam>
    /// <typeparam name="TDestination">The destination type.</typeparam>
    /// <param name="convert">The conversion delegate.</param>
    /// <returns>This <see cref="MappingConfiguration"/> instance for chaining.</returns>
    /// <exception cref="ArgumentNullException">Thrown when <paramref name="convert"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException">Thrown when called after <see cref="BuildMapper"/>.</exception>
    public MappingConfiguration AddConverter<TSource, TDestination>(Func<TSource, TDestination> convert)
    {
        ThrowIfBuilt();
        ArgumentNullException.ThrowIfNull(convert);

        RegisterConverter(typeof(TSource), typeof(TDestination), convert);
        return this;
    }

    /// <summary>
    /// Registers a compile-time generated mapping pair and its structural type fingerprint.
    /// Intended for generated code only.
    /// </summary>
    /// <typeparam name="TSource">The source type.</typeparam>
    /// <typeparam name="TDestination">The destination type.</typeparam>
    /// <param name="map">The generated create-new mapping delegate.</param>
    /// <param name="mapInto">Optional generated map-into-existing-destination delegate.</param>
    /// <param name="fingerprint">The compile-time structural fingerprint verified during <see cref="BuildMapper"/>.</param>
    /// <returns>This <see cref="MappingConfiguration"/> instance for chaining.</returns>
    [EditorBrowsable(EditorBrowsableState.Never)]
    public MappingConfiguration AddGeneratedMap<TSource, TDestination>(
        GeneratedMapFunc<TSource, TDestination> map,
        GeneratedMapIntoFunc<TSource, TDestination>? mapInto,
        string fingerprint) =>
        throw new NotImplementedException("Planned: w1-mapping");

    /// <summary>
    /// Validates all configured mappings and compiles immutable mapping delegates into an <see cref="IMapper"/>.
    /// Can only be called once per <see cref="MappingConfiguration"/> instance.
    /// </summary>
    /// <returns>A compiled, immutable, thread-safe <see cref="IMapper"/>.</returns>
    /// <exception cref="InvalidOperationException">Thrown when <see cref="BuildMapper"/> is called more than once.</exception>
    /// <exception cref="MappingConfigurationException">Thrown when one or more configuration errors are detected.</exception>
    public IMapper BuildMapper()
    {
        if (_built)
        {
            throw new InvalidOperationException("BuildMapper() has already been called on this MappingConfiguration instance.");
        }

        _built = true;

        var planner = new MappingPlanner(_maps, _converters, _configErrors);
        var plans = planner.ValidateAndPlan(out var errors);
        if (errors.Count > 0)
        {
            throw new MappingConfigurationException(errors);
        }

        var compileCounter = new CompileCounter();
        var compiler = new MappingCompiler(_maxDepth, compileCounter);
        return compiler.Compile(plans, _converters);
    }

    internal void ThrowIfBuilt()
    {
        if (_built)
        {
            throw new InvalidOperationException("MappingConfiguration cannot be modified after BuildMapper() has been called.");
        }
    }

    internal IMappingExpression<TDestination, TSource> RegisterReverseMap<TDestination, TSource>(MapDefinition forwardDefinition) =>
        RegisterMap<TDestination, TSource>(reverseOf: forwardDefinition);

    private MappingExpression<TSource, TDestination> RegisterMap<TSource, TDestination>(MapDefinition? reverseOf)
    {
        var key = new MapKey(typeof(TSource), typeof(TDestination));
        var definition = new MapDefinition(typeof(TSource), typeof(TDestination), reverseOf);
        if (!_registeredMapKeys.Add(key))
        {
            _configErrors.Add(
                $"Duplicate mapping registered for {TypeNameFormatter.Format(typeof(TSource))} -> {TypeNameFormatter.Format(typeof(TDestination))}.");
            return new MappingExpression<TSource, TDestination>(this, definition);
        }

        _maps.Add(definition);
        return new MappingExpression<TSource, TDestination>(this, definition);
    }

    private void RegisterConverter(Type sourceType, Type destinationType, Delegate func)
    {
        var key = new MapKey(sourceType, destinationType);
        if (!_converters.TryAdd(key, new ConverterEntry(sourceType, destinationType, func)))
        {
            _configErrors.Add(
                $"Duplicate converter registered for {TypeNameFormatter.Format(sourceType)} -> {TypeNameFormatter.Format(destinationType)}.");
        }
    }
}
