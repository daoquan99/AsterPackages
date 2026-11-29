using System.Collections.Frozen;
using System.Linq.Expressions;
using System.Reflection;

namespace Aster.Mapping.Internal;

internal sealed class CompiledMapSlot<TSource, TDestination>
{
    public Func<TSource, int, TDestination> Delegate = null!;
}

internal sealed class MappingCompiler
{
    private static readonly MethodInfo CheckDepthAndStackMethod =
        typeof(MappingRuntimeHelpers).GetMethod(nameof(MappingRuntimeHelpers.CheckDepthAndStack), BindingFlags.Public | BindingFlags.Static)!;

    private static readonly MethodInfo ThrowNullToNonNullableMethod =
        typeof(MappingRuntimeHelpers).GetMethod(nameof(MappingRuntimeHelpers.ThrowNullToNonNullable), BindingFlags.Public | BindingFlags.Static)!;

    private static readonly MethodInfo ThrowCtorOnlyIntoExistingMethod =
        typeof(MappingRuntimeHelpers).GetMethod(nameof(MappingRuntimeHelpers.ThrowCtorOnlyIntoExisting), BindingFlags.Public | BindingFlags.Static)!;

    private static readonly MethodInfo MapStringToEnumMethod =
        typeof(MappingRuntimeHelpers).GetMethod(nameof(MappingRuntimeHelpers.MapStringToEnum), BindingFlags.Public | BindingFlags.Static)!;

    private static readonly MethodInfo MapEnumToStringMethod =
        typeof(MappingRuntimeHelpers).GetMethod(nameof(MappingRuntimeHelpers.MapEnumToString), BindingFlags.Public | BindingFlags.Static)!;

    private static readonly MethodInfo MapEnumByNameMethod =
        typeof(MappingRuntimeHelpers).GetMethod(nameof(MappingRuntimeHelpers.MapEnumByName), BindingFlags.Public | BindingFlags.Static)!;

    private static readonly MethodInfo MapToArrayMethod =
        typeof(MappingRuntimeHelpers).GetMethod(nameof(MappingRuntimeHelpers.MapToArray), BindingFlags.Public | BindingFlags.Static)!;

    private static readonly MethodInfo MapToListMethod =
        typeof(MappingRuntimeHelpers).GetMethod(nameof(MappingRuntimeHelpers.MapToList), BindingFlags.Public | BindingFlags.Static)!;

    private static readonly MethodInfo BuildStringEnumLookupMethod =
        typeof(MappingCompiler).GetMethod(nameof(BuildStringToEnumLookup), BindingFlags.NonPublic | BindingFlags.Static)!;

    private static readonly MethodInfo BuildEnumToStringLookupMethod =
        typeof(MappingCompiler).GetMethod(nameof(BuildEnumToStringLookup), BindingFlags.NonPublic | BindingFlags.Static)!;

    private static readonly MethodInfo BuildEnumByNameLookupMethod =
        typeof(MappingCompiler).GetMethod(nameof(BuildEnumByNameLookup), BindingFlags.NonPublic | BindingFlags.Static)!;

    private readonly int _maxDepth;
    private readonly CompileCounter _compileCounter;
    private readonly Dictionary<MapKey, object> _slots = [];

    public MappingCompiler(int maxDepth, CompileCounter compileCounter)
    {
        _maxDepth = maxDepth;
        _compileCounter = compileCounter;
    }

    public CompiledMapper Compile(
        IReadOnlyList<MapPlan> plans,
        IReadOnlyDictionary<MapKey, ConverterEntry> converters)
    {
        // Pre-allocate slots for all configured maps so recursive and mutually recursive maps can bind directly.
        foreach (var plan in plans)
        {
            var slotType = typeof(CompiledMapSlot<,>).MakeGenericType(plan.SourceType, plan.DestinationType);
            _slots[plan.Key] = Activator.CreateInstance(slotType)!;
        }

        var createMaps = new Dictionary<MapKey, Delegate>();
        var objectCreateMaps = new Dictionary<MapKey, Delegate>();
        var intoExistingMaps = new Dictionary<MapKey, Delegate>();

        // Compile configured maps.
        foreach (var plan in plans)
        {
            var createDelegate = CompileCreateDelegate(plan);
            var slot = _slots[plan.Key];
            slot.GetType().GetField(nameof(CompiledMapSlot<object, object>.Delegate))!.SetValue(slot, createDelegate);

            createMaps[plan.Key] = createDelegate;
            objectCreateMaps[plan.Key] = CompileObjectWrapper(plan.SourceType, plan.DestinationType, createDelegate);
            intoExistingMaps[plan.Key] = CompileIntoExistingDelegate(plan);
        }

        // Compile top-level converters (converters take priority over CreateMap for top-level Map<S,D> / Map<D>).
        foreach (var (key, converter) in converters)
        {
            var convCreateDelegate = CompileConverterCreateDelegate(converter);
            createMaps[key] = convCreateDelegate;
            objectCreateMaps[key] = CompileObjectWrapper(converter.SourceType, converter.DestinationType, convCreateDelegate);
        }

        return new CompiledMapper(
            createMaps.ToFrozenDictionary(),
            objectCreateMaps.ToFrozenDictionary(),
            intoExistingMaps.ToFrozenDictionary(),
            _compileCounter);
    }

    private Delegate CompileCreateDelegate(MapPlan plan)
    {
        var srcParam = Expression.Parameter(plan.SourceType, "source");
        var depthParam = Expression.Parameter(typeof(int), "depth");

        var bodyExpressions = new List<Expression>
        {
            BuildDepthCheck(depthParam, plan.SourceType, plan.DestinationType),
        };

        Expression newExpr;
        if (plan.UseDefaultStructConstructor)
        {
            newExpr = Expression.Default(plan.DestinationType);
        }
        else if (plan.CtorArgs.Count == 0)
        {
            newExpr = Expression.New(plan.Constructor!);
        }
        else
        {
            var argExprs = new Expression[plan.CtorArgs.Count];
            for (var i = 0; i < plan.CtorArgs.Count; i++)
            {
                var argPlan = plan.CtorArgs[i];
                if (argPlan.ValueSource.UseDefaultValue)
                {
                    argExprs[i] = BuildDefaultValueExpression(argPlan.ValueSource.DefaultValue, argPlan.Parameter.ParameterType);
                }
                else
                {
                    var rawExpr = BuildValueSourceExpression(srcParam, argPlan.ValueSource);
                    argExprs[i] = BuildConversionExpression(rawExpr, argPlan.Conversion!, depthParam);
                }
            }

            newExpr = Expression.New(plan.Constructor!, argExprs);
        }

        if (plan.CreatePropertyBindings.Count == 0)
        {
            bodyExpressions.Add(newExpr);
        }
        else
        {
            var bindings = new MemberBinding[plan.CreatePropertyBindings.Count];
            for (var i = 0; i < plan.CreatePropertyBindings.Count; i++)
            {
                var bindingPlan = plan.CreatePropertyBindings[i];
                var rawExpr = BuildValueSourceExpression(srcParam, bindingPlan.ValueSource);
                var convertedExpr = BuildConversionExpression(rawExpr, bindingPlan.Conversion, depthParam);
                bindings[i] = Expression.Bind(bindingPlan.DestinationProperty, convertedExpr);
            }

            bodyExpressions.Add(Expression.MemberInit((NewExpression)EnsureNewExpression(newExpr, plan.DestinationType), bindings));
        }

        var body = Expression.Block(plan.DestinationType, bodyExpressions);
        var funcType = typeof(Func<,,>).MakeGenericType(plan.SourceType, typeof(int), plan.DestinationType);
        var lambda = Expression.Lambda(funcType, body, srcParam, depthParam);
        _compileCounter.Increment();
        return lambda.Compile();
    }

    private Delegate CompileIntoExistingDelegate(MapPlan plan)
    {
        var srcParam = Expression.Parameter(plan.SourceType, "source");
        var dstParam = Expression.Parameter(plan.DestinationType, "destination");
        var depthParam = Expression.Parameter(typeof(int), "depth");

        Expression body;
        if (plan.HasCtorOnlyMembers)
        {
            var throwMethod = ThrowCtorOnlyIntoExistingMethod.MakeGenericMethod(plan.DestinationType);
            body = Expression.Call(
                throwMethod,
                Expression.Constant(TypeNameFormatter.Format(plan.SourceType)),
                Expression.Constant(TypeNameFormatter.Format(plan.DestinationType)));
        }
        else
        {
            var statements = new List<Expression>(plan.ExistingPropertyBindings.Count + 2)
            {
                BuildDepthCheck(depthParam, plan.SourceType, plan.DestinationType),
            };

            foreach (var bindingPlan in plan.ExistingPropertyBindings)
            {
                var rawExpr = BuildValueSourceExpression(srcParam, bindingPlan.ValueSource);
                var convertedExpr = BuildConversionExpression(rawExpr, bindingPlan.Conversion, depthParam);
                statements.Add(Expression.Assign(Expression.Property(dstParam, bindingPlan.DestinationProperty), convertedExpr));
            }

            statements.Add(dstParam);
            body = Expression.Block(plan.DestinationType, statements);
        }

        var funcType = typeof(Func<,,,>).MakeGenericType(plan.SourceType, plan.DestinationType, typeof(int), plan.DestinationType);
        var lambda = Expression.Lambda(funcType, body, srcParam, dstParam, depthParam);
        _compileCounter.Increment();
        return lambda.Compile();
    }

    private Delegate CompileConverterCreateDelegate(ConverterEntry converter)
    {
        var srcParam = Expression.Parameter(converter.SourceType, "source");
        var depthParam = Expression.Parameter(typeof(int), "depth");
        var invokeExpr = Expression.Invoke(Expression.Constant(converter.InvokeDelegate), srcParam);
        var funcType = typeof(Func<,,>).MakeGenericType(converter.SourceType, typeof(int), converter.DestinationType);
        var lambda = Expression.Lambda(funcType, invokeExpr, srcParam, depthParam);
        _compileCounter.Increment();
        return lambda.Compile();
    }

    private Delegate CompileObjectWrapper(Type sourceType, Type destinationType, Delegate typedDelegate)
    {
        var objParam = Expression.Parameter(typeof(object), "source");
        var depthParam = Expression.Parameter(typeof(int), "depth");
        var castSource = sourceType.IsValueType
            ? Expression.Unbox(objParam, sourceType)
            : Expression.Convert(objParam, sourceType);

        var invoke = Expression.Invoke(Expression.Constant(typedDelegate), castSource, depthParam);
        var funcType = typeof(Func<,,>).MakeGenericType(typeof(object), typeof(int), destinationType);
        var lambda = Expression.Lambda(funcType, invoke, objParam, depthParam);
        _compileCounter.Increment();
        return lambda.Compile();
    }

    private ConditionalExpression BuildDepthCheck(ParameterExpression depthParam, Type sourceType, Type destinationType) =>
        Expression.IfThen(
            Expression.GreaterThan(depthParam, Expression.Constant(0)),
            Expression.Call(
                CheckDepthAndStackMethod,
                depthParam,
                Expression.Constant(_maxDepth),
                Expression.Constant(TypeNameFormatter.Format(sourceType)),
                Expression.Constant(TypeNameFormatter.Format(destinationType))));

    private static Expression BuildDefaultValueExpression(object? defaultValue, Type parameterType)
    {
        if (defaultValue is null || defaultValue == DBNull.Value)
        {
            return Expression.Default(parameterType);
        }

        var underlying = Nullable.GetUnderlyingType(parameterType);
        var targetType = underlying ?? parameterType;

        object convertedValue;
        if (targetType.IsEnum)
        {
            convertedValue = defaultValue.GetType() == targetType
                ? defaultValue
                : Enum.ToObject(targetType, defaultValue);
        }
        else if (targetType.IsInstanceOfType(defaultValue))
        {
            convertedValue = defaultValue;
        }
        else
        {
            convertedValue = Convert.ChangeType(defaultValue, targetType, System.Globalization.CultureInfo.InvariantCulture);
        }

        return underlying is not null
            ? Expression.Convert(Expression.Constant(convertedValue, targetType), parameterType)
            : Expression.Constant(convertedValue, parameterType);
    }

    private static Expression EnsureNewExpression(Expression expr, Type destinationType)
    {
        if (expr is NewExpression)
        {
            return expr;
        }

        return Expression.New(destinationType);
    }

    private static Expression BuildValueSourceExpression(ParameterExpression srcParam, ValueSourcePlan valueSource)
    {
        if (valueSource.SourceProperty is not null)
        {
            return Expression.Property(srcParam, valueSource.SourceProperty);
        }

        var expr = valueSource.CustomExpression!;
        return new ParameterReplacer(expr.Parameters[0], srcParam).Visit(expr.Body);
    }

    private Expression BuildConversionExpression(
        Expression sourceExpr,
        ConversionPlan plan,
        ParameterExpression depthParam)
    {
        switch (plan.Kind)
        {
            case ConversionKind.Identity:
                return sourceExpr;

            case ConversionKind.Converter:
                return Expression.Invoke(Expression.Constant(plan.Converter!.InvokeDelegate), sourceExpr);

            case ConversionKind.NumericConvert:
                return Expression.Convert(sourceExpr, plan.DestinationType);

            case ConversionKind.EnumToString:
            {
                var lookup = BuildEnumToStringLookupMethod.MakeGenericMethod(plan.SourceType).Invoke(null, null)!;
                var helper = MapEnumToStringMethod.MakeGenericMethod(plan.SourceType);
                return Expression.Call(
                    helper,
                    sourceExpr,
                    Expression.Constant(lookup),
                    Expression.Constant(TypeNameFormatter.Format(plan.SourceType)));
            }

            case ConversionKind.StringToEnum:
            {
                var lookup = BuildStringEnumLookupMethod.MakeGenericMethod(plan.DestinationType).Invoke(null, null)!;
                var helper = MapStringToEnumMethod.MakeGenericMethod(plan.DestinationType);
                return Expression.Call(
                    helper,
                    sourceExpr,
                    Expression.Constant(lookup),
                    Expression.Constant(TypeNameFormatter.Format(plan.DestinationType)));
            }

            case ConversionKind.EnumToEnum:
            {
                var lookup = BuildEnumByNameLookupMethod
                    .MakeGenericMethod(plan.SourceType, plan.DestinationType)
                    .Invoke(null, null)!;
                var helper = MapEnumByNameMethod.MakeGenericMethod(plan.SourceType, plan.DestinationType);
                return Expression.Call(
                    helper,
                    sourceExpr,
                    Expression.Constant(lookup),
                    Expression.Constant(TypeNameFormatter.Format(plan.SourceType)));
            }

            case ConversionKind.NestedMap:
                return BuildNestedMapExpression(sourceExpr, plan.SourceType, plan.DestinationType, depthParam);

            case ConversionKind.NullableWrap:
            {
                var innerConverted = BuildConversionExpression(sourceExpr, plan.Inner!, depthParam);
                return Expression.Convert(innerConverted, plan.DestinationType);
            }

            case ConversionKind.NullableUnwrap:
            {
                var tempVar = Expression.Variable(plan.SourceType, "nullableSrc");
                var hasValue = Expression.Property(tempVar, nameof(Nullable<int>.HasValue));
                var valueExpr = Expression.Property(tempVar, nameof(Nullable<int>.Value));
                var innerConverted = BuildConversionExpression(valueExpr, plan.Inner!, depthParam);
                var throwExpr = Expression.Call(
                    ThrowNullToNonNullableMethod.MakeGenericMethod(plan.DestinationType),
                    Expression.Constant(TypeNameFormatter.Format(plan.DestinationType)));

                return Expression.Block(
                    plan.DestinationType,
                    [tempVar],
                    Expression.Assign(tempVar, sourceExpr),
                    Expression.Condition(hasValue, innerConverted, throwExpr));
            }

            case ConversionKind.NullableToNullable:
            {
                var tempVar = Expression.Variable(plan.SourceType, "nullableSrc");
                var hasValue = Expression.Property(tempVar, nameof(Nullable<int>.HasValue));
                var valueExpr = Expression.Property(tempVar, nameof(Nullable<int>.Value));
                var innerConverted = BuildConversionExpression(valueExpr, plan.Inner!, depthParam);

                return Expression.Block(
                    plan.DestinationType,
                    [tempVar],
                    Expression.Assign(tempVar, sourceExpr),
                    Expression.Condition(
                        hasValue,
                        Expression.Convert(innerConverted, plan.DestinationType),
                        Expression.Default(plan.DestinationType)));
            }

            case ConversionKind.NullableToRef:
            {
                var tempVar = Expression.Variable(plan.SourceType, "nullableSrc");
                var hasValue = Expression.Property(tempVar, nameof(Nullable<int>.HasValue));
                var valueExpr = Expression.Property(tempVar, nameof(Nullable<int>.Value));
                var innerConverted = BuildConversionExpression(valueExpr, plan.Inner!, depthParam);

                return Expression.Block(
                    plan.DestinationType,
                    [tempVar],
                    Expression.Assign(tempVar, sourceExpr),
                    Expression.Condition(hasValue, innerConverted, Expression.Default(plan.DestinationType)));
            }

            case ConversionKind.RefToNullable:
            {
                var tempVar = Expression.Variable(plan.SourceType, "refSrc");
                var isNull = Expression.ReferenceEqual(tempVar, Expression.Constant(null, plan.SourceType));
                var innerConverted = BuildConversionExpression(tempVar, plan.Inner!, depthParam);

                return Expression.Block(
                    plan.DestinationType,
                    [tempVar],
                    Expression.Assign(tempVar, sourceExpr),
                    Expression.Condition(
                        isNull,
                        Expression.Default(plan.DestinationType),
                        Expression.Convert(innerConverted, plan.DestinationType)));
            }

            case ConversionKind.Collection:
                return BuildCollectionExpression(sourceExpr, plan, depthParam);

            default:
                throw new InvalidOperationException($"Unsupported conversion kind '{plan.Kind}'.");
        }
    }

    private Expression BuildNestedMapExpression(
        Expression sourceExpr,
        Type sourceType,
        Type destinationType,
        ParameterExpression depthParam)
    {
        var slot = _slots[new MapKey(sourceType, destinationType)];
        var slotField = slot.GetType().GetField(nameof(CompiledMapSlot<object, object>.Delegate))!;
        var nextDepth = Expression.Add(depthParam, Expression.Constant(1));

        if (sourceType.IsValueType && Nullable.GetUnderlyingType(sourceType) is null)
        {
            return Expression.Invoke(Expression.Field(Expression.Constant(slot), slotField), sourceExpr, nextDepth);
        }

        var tempVar = Expression.Variable(sourceType, "nestedSrc");
        var isNull = Expression.ReferenceEqual(tempVar, Expression.Constant(null, sourceType));
        var mapCall = Expression.Invoke(Expression.Field(Expression.Constant(slot), slotField), tempVar, nextDepth);

        Expression nullResult;
        if (destinationType.IsValueType && Nullable.GetUnderlyingType(destinationType) is null)
        {
            nullResult = Expression.Call(
                ThrowNullToNonNullableMethod.MakeGenericMethod(destinationType),
                Expression.Constant(TypeNameFormatter.Format(destinationType)));
        }
        else
        {
            nullResult = Expression.Default(destinationType);
        }

        return Expression.Block(
            destinationType,
            [tempVar],
            Expression.Assign(tempVar, sourceExpr),
            Expression.Condition(isNull, nullResult, mapCall));
    }

    private Expression BuildCollectionExpression(
        Expression sourceExpr,
        ConversionPlan plan,
        ParameterExpression depthParam)
    {
        var srcElemType = plan.SourceElementType!;
        var dstElemType = plan.DestinationElementType!;
        var elemPlan = plan.Inner!;

        var elemParam = Expression.Parameter(srcElemType, "elem");
        var elemDepthParam = Expression.Parameter(typeof(int), "elemDepth");
        var elemBody = BuildConversionExpression(elemParam, elemPlan, elemDepthParam);

        var elemFuncType = typeof(Func<,,>).MakeGenericType(srcElemType, typeof(int), dstElemType);
        var elemLambda = Expression.Lambda(elemFuncType, elemBody, elemParam, elemDepthParam);
        _compileCounter.Increment();
        var elemDelegate = elemLambda.Compile();

        // Increment depth on nested collections that do not already increment via a nested map call.
        var incrementDepth = elemPlan.Kind == ConversionKind.Collection;

        var enumerableType = typeof(IEnumerable<>).MakeGenericType(srcElemType);
        var sourceAsEnumerable = sourceExpr.Type == enumerableType
            ? sourceExpr
            : Expression.Convert(sourceExpr, enumerableType);

        var helperMethod = (plan.CollectionTarget == CollectionTargetKind.Array ? MapToArrayMethod : MapToListMethod)
            .MakeGenericMethod(srcElemType, dstElemType);

        var call = Expression.Call(
            helperMethod,
            sourceAsEnumerable,
            Expression.Constant(elemDelegate),
            depthParam,
            Expression.Constant(_maxDepth),
            Expression.Constant(incrementDepth),
            Expression.Constant(TypeNameFormatter.Format(plan.SourceType)),
            Expression.Constant(TypeNameFormatter.Format(plan.DestinationType)));

        return call.Type == plan.DestinationType ? call : Expression.Convert(call, plan.DestinationType);
    }

    private static FrozenDictionary<string, TEnum> BuildStringToEnumLookup<TEnum>()
        where TEnum : struct, Enum
    {
        var names = Enum.GetNames<TEnum>();
        var dict = new Dictionary<string, TEnum>(names.Length, StringComparer.Ordinal);
        foreach (var name in names)
        {
            dict[name] = Enum.Parse<TEnum>(name, ignoreCase: false);
        }

        return dict.ToFrozenDictionary(StringComparer.Ordinal);
    }

    private static FrozenDictionary<TEnum, string> BuildEnumToStringLookup<TEnum>()
        where TEnum : struct, Enum
    {
        var fields = typeof(TEnum).GetFields(BindingFlags.Public | BindingFlags.Static);
        var dict = new Dictionary<TEnum, string>(fields.Length);
        foreach (var field in fields)
        {
            var value = (TEnum)field.GetRawConstantValue()!;
            dict.TryAdd(value, field.Name);
        }

        return dict.ToFrozenDictionary();
    }

    private static FrozenDictionary<TSourceEnum, TDestEnum> BuildEnumByNameLookup<TSourceEnum, TDestEnum>()
        where TSourceEnum : struct, Enum
        where TDestEnum : struct, Enum
    {
        var fields = typeof(TSourceEnum).GetFields(BindingFlags.Public | BindingFlags.Static);
        var dict = new Dictionary<TSourceEnum, TDestEnum>(fields.Length);
        foreach (var field in fields)
        {
            var srcVal = (TSourceEnum)field.GetRawConstantValue()!;
            var dstVal = Enum.Parse<TDestEnum>(field.Name, ignoreCase: false);
            dict.TryAdd(srcVal, dstVal);
        }

        return dict.ToFrozenDictionary();
    }

    private sealed class ParameterReplacer(ParameterExpression oldParameter, Expression replacement) : ExpressionVisitor
    {
        protected override Expression VisitParameter(ParameterExpression node) =>
            node == oldParameter ? replacement : base.VisitParameter(node);
    }
}
