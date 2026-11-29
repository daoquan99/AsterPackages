using System.Linq.Expressions;
using System.Reflection;

namespace Aster.Mapping.Internal;

internal enum CollectionTargetKind
{
    Array,
    List,
}

internal enum ConversionKind
{
    Converter,
    Identity,
    NestedMap,
    NullableWrap,
    NullableUnwrap,
    NullableToNullable,
    NullableToRef,
    RefToNullable,
    NumericConvert,
    EnumToEnum,
    EnumToString,
    StringToEnum,
    Collection,
}

internal sealed class ConversionPlan
{
    private ConversionPlan(
        ConversionKind kind,
        Type sourceType,
        Type destinationType,
        ConverterEntry? converter = null,
        ConversionPlan? inner = null,
        CollectionTargetKind collectionTarget = CollectionTargetKind.List,
        Type? sourceElementType = null,
        Type? destinationElementType = null)
    {
        Kind = kind;
        SourceType = sourceType;
        DestinationType = destinationType;
        Converter = converter;
        Inner = inner;
        CollectionTarget = collectionTarget;
        SourceElementType = sourceElementType;
        DestinationElementType = destinationElementType;
    }

    public ConversionKind Kind { get; }

    public Type SourceType { get; }

    public Type DestinationType { get; }

    public ConverterEntry? Converter { get; }

    public ConversionPlan? Inner { get; }

    public CollectionTargetKind CollectionTarget { get; }

    public Type? SourceElementType { get; }

    public Type? DestinationElementType { get; }

    public bool UsesNestedMapOrCollection =>
        Kind is ConversionKind.NestedMap or ConversionKind.Collection
        || (Inner?.UsesNestedMapOrCollection ?? false);

    public static ConversionPlan ForConverter(Type src, Type dst, ConverterEntry converter) =>
        new(ConversionKind.Converter, src, dst, converter: converter);

    public static ConversionPlan ForIdentity(Type type) =>
        new(ConversionKind.Identity, type, type);

    public static ConversionPlan ForNestedMap(Type src, Type dst) =>
        new(ConversionKind.NestedMap, src, dst);

    public static ConversionPlan ForNullable(ConversionKind kind, Type src, Type dst, ConversionPlan inner) =>
        new(kind, src, dst, inner: inner);

    public static ConversionPlan ForNumeric(Type src, Type dst) =>
        new(ConversionKind.NumericConvert, src, dst);

    public static ConversionPlan ForEnumToEnum(Type src, Type dst) =>
        new(ConversionKind.EnumToEnum, src, dst);

    public static ConversionPlan ForEnumToString(Type src, Type dst) =>
        new(ConversionKind.EnumToString, src, dst);

    public static ConversionPlan ForStringToEnum(Type src, Type dst) =>
        new(ConversionKind.StringToEnum, src, dst);

    public static ConversionPlan ForCollection(
        Type src,
        Type dst,
        CollectionTargetKind targetKind,
        Type srcElem,
        Type dstElem,
        ConversionPlan elemPlan) =>
        new(
            ConversionKind.Collection,
            src,
            dst,
            inner: elemPlan,
            collectionTarget: targetKind,
            sourceElementType: srcElem,
            destinationElementType: dstElem);
}

internal sealed class ValueSourcePlan
{
    private ValueSourcePlan(PropertyInfo? sourceProperty, LambdaExpression? customExpression, object? defaultValue, bool useDefaultValue)
    {
        SourceProperty = sourceProperty;
        CustomExpression = customExpression;
        DefaultValue = defaultValue;
        UseDefaultValue = useDefaultValue;
    }

    public PropertyInfo? SourceProperty { get; }

    public LambdaExpression? CustomExpression { get; }

    public object? DefaultValue { get; }

    public bool UseDefaultValue { get; }

    public static ValueSourcePlan FromProperty(PropertyInfo property) => new(property, null, null, false);

    public static ValueSourcePlan FromExpression(LambdaExpression expression) => new(null, expression, null, false);

    public static ValueSourcePlan FromDefaultValue(object? defaultValue) => new(null, null, defaultValue, true);
}

internal sealed class CtorArgPlan
{
    public CtorArgPlan(ParameterInfo parameter, ValueSourcePlan valueSource, ConversionPlan? conversion)
    {
        Parameter = parameter;
        ValueSource = valueSource;
        Conversion = conversion;
    }

    public ParameterInfo Parameter { get; }

    public ValueSourcePlan ValueSource { get; }

    public ConversionPlan? Conversion { get; }
}

internal sealed class PropertyBindingPlan
{
    public PropertyBindingPlan(PropertyInfo destinationProperty, ValueSourcePlan valueSource, ConversionPlan conversion)
    {
        DestinationProperty = destinationProperty;
        ValueSource = valueSource;
        Conversion = conversion;
    }

    public PropertyInfo DestinationProperty { get; }

    public ValueSourcePlan ValueSource { get; }

    public ConversionPlan Conversion { get; }
}

internal sealed class MapPlan
{
    public MapPlan(
        Type sourceType,
        Type destinationType,
        ConstructorInfo? constructor,
        bool useDefaultStructConstructor,
        IReadOnlyList<CtorArgPlan> ctorArgs,
        IReadOnlyList<PropertyBindingPlan> createPropertyBindings,
        IReadOnlyList<PropertyBindingPlan> existingPropertyBindings,
        bool hasCtorOnlyMembers)
    {
        SourceType = sourceType;
        DestinationType = destinationType;
        Constructor = constructor;
        UseDefaultStructConstructor = useDefaultStructConstructor;
        CtorArgs = ctorArgs;
        CreatePropertyBindings = createPropertyBindings;
        ExistingPropertyBindings = existingPropertyBindings;
        HasCtorOnlyMembers = hasCtorOnlyMembers;
    }

    public Type SourceType { get; }

    public Type DestinationType { get; }

    public MapKey Key => new(SourceType, DestinationType);

    public ConstructorInfo? Constructor { get; }

    public bool UseDefaultStructConstructor { get; }

    public IReadOnlyList<CtorArgPlan> CtorArgs { get; }

    public IReadOnlyList<PropertyBindingPlan> CreatePropertyBindings { get; }

    public IReadOnlyList<PropertyBindingPlan> ExistingPropertyBindings { get; }

    public bool HasCtorOnlyMembers { get; }
}
