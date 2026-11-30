using System.Collections.Generic;
using Microsoft.CodeAnalysis;

namespace Aster.Mapping.SourceGenerator;

// Transient planning objects (live only inside one transform call; never stored in the incremental pipeline).

internal enum GenConversionKind
{
    Identity,
    NestedMap,
    NullableWrap,
    NullableUnwrap,
    NullableToNullable,
    NullableToRef,
    RefToNullable,
    Numeric,
    EnumToEnum,
    EnumToString,
    StringToEnum,
    Collection,
}

internal sealed class GenConversion
{
    public GenConversion(GenConversionKind kind, ITypeSymbol source, ITypeSymbol destination)
    {
        Kind = kind;
        Source = source;
        Destination = destination;
    }

    public GenConversionKind Kind { get; }

    public ITypeSymbol Source { get; }

    public ITypeSymbol Destination { get; }

    public GenConversion? Inner { get; set; }

    public int NestedMethodIndex { get; set; }

    public bool CollectionToArray { get; set; }

    public ITypeSymbol? SourceElement { get; set; }

    public ITypeSymbol? DestinationElement { get; set; }
}

internal enum GenRuleKind
{
    MapFrom,
    Ignore,
}

internal sealed class GenRule
{
    public GenRule(GenRuleKind kind, ShapeProperty destination, ShapeProperty? source)
    {
        Kind = kind;
        Destination = destination;
        Source = source;
    }

    public GenRuleKind Kind { get; }

    public ShapeProperty Destination { get; }

    public ShapeProperty? Source { get; }
}

/// <summary>Where a constructor argument or member value comes from.</summary>
internal sealed class GenValueSource
{
    private GenValueSource(ShapeProperty? property, bool useDefault)
    {
        Property = property;
        UseDefault = useDefault;
    }

    public ShapeProperty? Property { get; }

    public bool UseDefault { get; }

    public static GenValueSource FromProperty(ShapeProperty property) => new(property, false);

    public static GenValueSource Default() => new(null, true);
}

internal sealed class GenCtorArg
{
    public GenCtorArg(IParameterSymbol parameter, GenValueSource value, GenConversion? conversion)
    {
        Parameter = parameter;
        Value = value;
        Conversion = conversion;
    }

    public IParameterSymbol Parameter { get; }

    public GenValueSource Value { get; }

    public GenConversion? Conversion { get; }
}

internal sealed class GenBinding
{
    public GenBinding(ShapeProperty destination, ShapeProperty source, GenConversion conversion)
    {
        Destination = destination;
        Source = source;
        Conversion = conversion;
    }

    public ShapeProperty Destination { get; }

    public ShapeProperty Source { get; }

    public GenConversion Conversion { get; }
}

internal sealed class GenMapPlan
{
    public GenMapPlan(
        ITypeSymbol source,
        ITypeSymbol destination,
        IMethodSymbol? constructor,
        bool useDefaultStruct,
        List<GenCtorArg> ctorArgs,
        List<GenBinding> createBindings,
        List<GenBinding> existingBindings,
        bool hasCtorOnlyMembers)
    {
        Source = source;
        Destination = destination;
        Constructor = constructor;
        UseDefaultStruct = useDefaultStruct;
        CtorArgs = ctorArgs;
        CreateBindings = createBindings;
        ExistingBindings = existingBindings;
        HasCtorOnlyMembers = hasCtorOnlyMembers;
    }

    public ITypeSymbol Source { get; }

    public ITypeSymbol Destination { get; }

    public IMethodSymbol? Constructor { get; }

    public bool UseDefaultStruct { get; }

    public List<GenCtorArg> CtorArgs { get; }

    public List<GenBinding> CreateBindings { get; }

    public List<GenBinding> ExistingBindings { get; }

    public bool HasCtorOnlyMembers { get; }
}

/// <summary>A planning error mapped to an ASTER2xxx id.</summary>
internal sealed class GenError
{
    public GenError(DiagnosticDescriptor descriptor, params string[] args)
    {
        Descriptor = descriptor;
        Args = args;
    }

    public DiagnosticDescriptor Descriptor { get; }

    public string[] Args { get; }
}
