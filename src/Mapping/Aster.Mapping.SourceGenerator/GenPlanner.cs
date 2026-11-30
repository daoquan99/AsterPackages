using System.Collections.Generic;
using System.Linq;
using Microsoft.CodeAnalysis;

namespace Aster.Mapping.SourceGenerator;

/// <summary>
/// Symbol-based port of the runtime <c>MappingPlanner</c> (tech-design.md §3.2–3.4, §8.2; tech-design-p6-p9 §5.4).
/// Any rule change here must be mirrored in the runtime planner; the parity and differential tests enforce it.
/// </summary>
internal sealed class GenPlanner
{
    private static readonly HashSet<(SpecialType Source, SpecialType Destination)> NumericAllowed = new()
    {
        (SpecialType.System_SByte, SpecialType.System_Int16),
        (SpecialType.System_SByte, SpecialType.System_Int32),
        (SpecialType.System_SByte, SpecialType.System_Int64),
        (SpecialType.System_SByte, SpecialType.System_Single),
        (SpecialType.System_SByte, SpecialType.System_Double),
        (SpecialType.System_SByte, SpecialType.System_Decimal),
        (SpecialType.System_Byte, SpecialType.System_Int16),
        (SpecialType.System_Byte, SpecialType.System_UInt16),
        (SpecialType.System_Byte, SpecialType.System_Int32),
        (SpecialType.System_Byte, SpecialType.System_UInt32),
        (SpecialType.System_Byte, SpecialType.System_Int64),
        (SpecialType.System_Byte, SpecialType.System_UInt64),
        (SpecialType.System_Byte, SpecialType.System_Single),
        (SpecialType.System_Byte, SpecialType.System_Double),
        (SpecialType.System_Byte, SpecialType.System_Decimal),
        (SpecialType.System_Int16, SpecialType.System_Int32),
        (SpecialType.System_Int16, SpecialType.System_Int64),
        (SpecialType.System_Int16, SpecialType.System_Single),
        (SpecialType.System_Int16, SpecialType.System_Double),
        (SpecialType.System_Int16, SpecialType.System_Decimal),
        (SpecialType.System_UInt16, SpecialType.System_Int32),
        (SpecialType.System_UInt16, SpecialType.System_UInt32),
        (SpecialType.System_UInt16, SpecialType.System_Int64),
        (SpecialType.System_UInt16, SpecialType.System_UInt64),
        (SpecialType.System_UInt16, SpecialType.System_Single),
        (SpecialType.System_UInt16, SpecialType.System_Double),
        (SpecialType.System_UInt16, SpecialType.System_Decimal),
        (SpecialType.System_Int32, SpecialType.System_Int64),
        (SpecialType.System_Int32, SpecialType.System_Double),
        (SpecialType.System_Int32, SpecialType.System_Decimal),
        (SpecialType.System_UInt32, SpecialType.System_Int64),
        (SpecialType.System_UInt32, SpecialType.System_UInt64),
        (SpecialType.System_UInt32, SpecialType.System_Double),
        (SpecialType.System_UInt32, SpecialType.System_Decimal),
        (SpecialType.System_Int64, SpecialType.System_Decimal),
        (SpecialType.System_UInt64, SpecialType.System_Decimal),
        (SpecialType.System_Char, SpecialType.System_UInt16),
        (SpecialType.System_Char, SpecialType.System_Int32),
        (SpecialType.System_Char, SpecialType.System_UInt32),
        (SpecialType.System_Char, SpecialType.System_Int64),
        (SpecialType.System_Char, SpecialType.System_UInt64),
        (SpecialType.System_Char, SpecialType.System_Single),
        (SpecialType.System_Char, SpecialType.System_Double),
        (SpecialType.System_Char, SpecialType.System_Decimal),
        (SpecialType.System_Single, SpecialType.System_Double),
    };

    private readonly INamedTypeSymbol? _listDefinition;
    private readonly Dictionary<TypePair, int> _createMaps;

    public GenPlanner(Compilation compilation, Dictionary<TypePair, int> createMaps)
    {
        _listDefinition = compilation.GetTypeByMetadataName("System.Collections.Generic.List`1");
        _createMaps = createMaps;
    }

    public static string Prefix(ITypeSymbol source, ITypeSymbol destination) =>
        TypeShapes.Format(source) + " -> " + TypeShapes.Format(destination);

    public GenMapPlan? PlanMap(ITypeSymbol source, ITypeSymbol destination, Dictionary<string, GenRule> rules, List<GenError> errors)
    {
        var prefix = Prefix(source, destination);
        var sourceReadable = TypeShapes.GetReadableProperties(source);
        var destWritable = TypeShapes.GetWritableProperties(destination);

        foreach (var pair in rules)
        {
            if (pair.Value.Kind == GenRuleKind.Ignore && pair.Value.Destination.Required)
            {
                errors.Add(new GenError(MappingDiagnostics.ConstructorProblem, prefix, $"cannot ignore required member '{pair.Key}'."));
            }
        }

        if (destination.IsAbstract || destination.TypeKind == TypeKind.Interface)
        {
            errors.Add(new GenError(
                MappingDiagnostics.ConstructorProblem,
                prefix,
                $"destination type '{TypeShapes.Format(destination)}' cannot be instantiated."));
            return null;
        }

        var ctorResult = SelectConstructor(destination, sourceReadable, destWritable, rules, prefix, errors);

        var createBindings = new List<GenBinding>();
        var existingBindings = new List<GenBinding>(ctorResult.ExistingBindings);
        var hasCtorOrInitOnly = ctorResult.HasCtorOnlyMembers;

        foreach (var destProp in destWritable)
        {
            if (ctorResult.AssignedProperties.Contains(destProp.Name))
            {
                continue;
            }

            ShapeProperty? sourceProp;
            if (rules.TryGetValue(destProp.Name, out var rule))
            {
                ctorResult.UsedRuleKeys.Add(destProp.Name);
                if (rule.Kind == GenRuleKind.Ignore)
                {
                    continue;
                }

                sourceProp = rule.Source!;
            }
            else
            {
                var match = MatchSourceProperty(destProp.Name, sourceReadable);
                if (match.Ambiguous is not null)
                {
                    errors.Add(new GenError(MappingDiagnostics.AmbiguousMember, prefix, "destination member", destProp.Name, string.Join(", ", match.Ambiguous)));
                    continue;
                }

                if (match.Property is null)
                {
                    errors.Add(new GenError(MappingDiagnostics.UnmappedMember, prefix, destProp.Name));
                    continue;
                }

                sourceProp = match.Property;
            }

            var conversion = TryPlanConversion(sourceProp.Type, destProp.Type, prefix, destProp.Name, errors);
            if (conversion is null)
            {
                continue;
            }

            var binding = new GenBinding(destProp, sourceProp, conversion);
            createBindings.Add(binding);
            if (destProp.InitOnly)
            {
                hasCtorOrInitOnly = true;
            }
            else
            {
                existingBindings.Add(binding);
            }
        }

        foreach (var pair in rules)
        {
            if (!ctorResult.UsedRuleKeys.Contains(pair.Key) && pair.Value.Kind == GenRuleKind.MapFrom)
            {
                errors.Add(new GenError(
                    MappingDiagnostics.UnknownMember,
                    prefix,
                    $"destination member '{pair.Key}' is not writable and does not match any parameter of the selected constructor."));
            }
        }

        if (!ctorResult.Succeeded)
        {
            return null;
        }

        return new GenMapPlan(
            source,
            destination,
            ctorResult.Constructor,
            ctorResult.UseDefaultStruct,
            ctorResult.Args,
            createBindings,
            existingBindings,
            hasCtorOrInitOnly);
    }

    private CtorSelection SelectConstructor(
        ITypeSymbol destination,
        List<ShapeProperty> sourceReadable,
        List<ShapeProperty> destWritable,
        Dictionary<string, GenRule> rules,
        string prefix,
        List<GenError> errors)
    {
        var ctors = TypeShapes.GetPublicConstructors(destination);
        var parameterless = ctors.FirstOrDefault(c => c.Parameters.Length == 0);
        if (parameterless is not null)
        {
            return CtorSelection.Success(parameterless, useDefaultStruct: false);
        }

        if (destination.IsValueType && ctors.Count == 0)
        {
            return CtorSelection.Success(null, useDefaultStruct: true);
        }

        var ordered = ctors.OrderByDescending(c => c.Parameters.Length).ToList();
        var satisfiable = new List<CandidateCtor>();
        var ignoredRequired = new List<CandidateCtor>();
        var ambiguous = new List<CandidateCtor>();
        foreach (var ctor in ordered)
        {
            var candidate = EvaluateConstructor(ctor, sourceReadable, rules);
            if (candidate.IsSatisfiable)
            {
                satisfiable.Add(candidate);
            }
            else if (candidate.Missing.Count == 0 && candidate.IgnoredRequired.Count > 0)
            {
                ignoredRequired.Add(candidate);
            }
            else if (candidate.Missing.Count == 0 && candidate.Ambiguous.Count > 0)
            {
                ambiguous.Add(candidate);
            }
        }

        if (satisfiable.Count == 0)
        {
            if (ignoredRequired.Count > 0)
            {
                foreach (var (paramName, ruleKey) in ignoredRequired[0].IgnoredRequired)
                {
                    var detail = ruleKey is not null && !string.Equals(paramName, ruleKey, StringComparison.Ordinal)
                        ? $"'{paramName}' (member '{ruleKey}')"
                        : $"'{paramName}'";
                    errors.Add(new GenError(MappingDiagnostics.ConstructorProblem, prefix, $"cannot ignore required constructor parameter {detail}."));
                }
            }
            else if (ambiguous.Count > 0)
            {
                foreach (var (paramName, candidates) in ambiguous[0].Ambiguous)
                {
                    errors.Add(new GenError(MappingDiagnostics.AmbiguousMember, prefix, "constructor parameter", paramName, string.Join(", ", candidates)));
                }
            }
            else
            {
                errors.Add(new GenError(MappingDiagnostics.ConstructorProblem, prefix, "no suitable public constructor found."));
            }

            return CtorSelection.Failure();
        }

        var maxCount = satisfiable[0].Constructor.Parameters.Length;
        var top = satisfiable.Where(c => c.Constructor.Parameters.Length == maxCount).ToList();
        if (top.Count > 1)
        {
            errors.Add(new GenError(
                MappingDiagnostics.ConstructorProblem,
                prefix,
                $"multiple public constructors with {TypeShapes.Invariant(maxCount)} parameters are equally satisfiable (ambiguous)."));
            return CtorSelection.Failure();
        }

        var chosen = top[0];
        var result = CtorSelection.Success(chosen.Constructor, useDefaultStruct: false);
        foreach (var resolved in chosen.Resolved)
        {
            if (resolved.RuleKey is not null)
            {
                result.UsedRuleKeys.Add(resolved.RuleKey);
            }

            var paramName = resolved.Parameter.Name;
            var writableMatch = FindMatchingWritableProperty(paramName, resolved.RuleKey, destWritable);
            if (writableMatch is not null)
            {
                result.AssignedProperties.Add(writableMatch.Name);
            }

            if (resolved.Value.UseDefault)
            {
                result.Args.Add(new GenCtorArg(resolved.Parameter, resolved.Value, null));
                continue;
            }

            var sourceType = resolved.Value.Property!.Type;
            var conversion = TryPlanConversion(sourceType, resolved.Parameter.Type, prefix, paramName, errors);
            if (conversion is null)
            {
                continue;
            }

            result.Args.Add(new GenCtorArg(resolved.Parameter, resolved.Value, conversion));
            if (writableMatch is not null && !writableMatch.InitOnly)
            {
                var existing = TryPlanConversion(sourceType, writableMatch.Type, prefix, writableMatch.Name, errors);
                if (existing is not null)
                {
                    result.ExistingBindings.Add(new GenBinding(writableMatch, resolved.Value.Property, existing));
                }
            }
            else
            {
                result.HasCtorOnlyMembers = true;
            }
        }

        return result;
    }

    private static CandidateCtor EvaluateConstructor(
        IMethodSymbol ctor,
        List<ShapeProperty> sourceReadable,
        Dictionary<string, GenRule> rules)
    {
        var candidate = new CandidateCtor(ctor);
        foreach (var param in ctor.Parameters)
        {
            var paramName = param.Name;
            var ruleMatch = MatchRule(paramName, rules);
            if (ruleMatch.Ambiguous is not null)
            {
                candidate.Ambiguous.Add((paramName, ruleMatch.Ambiguous));
                continue;
            }

            if (ruleMatch.Rule is not null)
            {
                if (ruleMatch.Rule.Kind == GenRuleKind.Ignore)
                {
                    if (param.HasExplicitDefaultValue)
                    {
                        candidate.Resolved.Add(new ResolvedParam(param, GenValueSource.Default(), ruleMatch.Key));
                    }
                    else
                    {
                        candidate.IgnoredRequired.Add((paramName, ruleMatch.Key));
                    }

                    continue;
                }

                candidate.Resolved.Add(new ResolvedParam(param, GenValueSource.FromProperty(ruleMatch.Rule.Source!), ruleMatch.Key));
                continue;
            }

            var sourceMatch = MatchSourceProperty(paramName, sourceReadable);
            if (sourceMatch.Ambiguous is not null)
            {
                candidate.Ambiguous.Add((paramName, sourceMatch.Ambiguous));
                continue;
            }

            if (sourceMatch.Property is not null)
            {
                candidate.Resolved.Add(new ResolvedParam(param, GenValueSource.FromProperty(sourceMatch.Property), null));
                continue;
            }

            if (param.HasExplicitDefaultValue)
            {
                candidate.Resolved.Add(new ResolvedParam(param, GenValueSource.Default(), null));
                continue;
            }

            candidate.Missing.Add(paramName);
        }

        return candidate;
    }

    public GenConversion? TryPlanConversion(ITypeSymbol source, ITypeSymbol destination, string prefix, string member, List<GenError> errors)
    {
        var pair = new TypePair(source, destination);

        // 1. Converters are not supported by the generator (use the runtime path).
        // 2. Identity S == D (non-collection, and no explicit map (S, S)).
        if (SymbolEqualityComparer.Default.Equals(source, destination) && !IsCollectionType(source) && !_createMaps.ContainsKey(pair))
        {
            return new GenConversion(GenConversionKind.Identity, source, destination);
        }

        // 3. Configured map (S, D) = create partial method in the same class.
        if (_createMaps.TryGetValue(pair, out var methodIndex))
        {
            return new GenConversion(GenConversionKind.NestedMap, source, destination) { NestedMethodIndex = methodIndex };
        }

        // 4. Nullable value type lifting.
        var sourceIsNullable = TypeShapes.IsNullableValueType(source, out var underlyingSource);
        var destIsNullable = TypeShapes.IsNullableValueType(destination, out var underlyingDest);
        if (sourceIsNullable || destIsNullable)
        {
            return TryPlanNullable(source, destination, sourceIsNullable ? underlyingSource : null, destIsNullable ? underlyingDest : null, prefix, member, errors);
        }

        // 5. Lossless numeric widening.
        if (NumericAllowed.Contains((source.SpecialType, destination.SpecialType)))
        {
            return new GenConversion(GenConversionKind.Numeric, source, destination);
        }

        var sourceIsEnum = source.TypeKind == TypeKind.Enum;
        var destIsEnum = destination.TypeKind == TypeKind.Enum;

        // 6. Enum -> Enum (by exact name, non-Flags).
        if (sourceIsEnum && destIsEnum)
        {
            if (TypeShapes.HasFlagsAttribute(source) || TypeShapes.HasFlagsAttribute(destination))
            {
                errors.Add(new GenError(
                    MappingDiagnostics.EnumProblem,
                    prefix,
                    $"member '{member}' cannot map [Flags] enum '{TypeShapes.Format(source)}' to '{TypeShapes.Format(destination)}' without an explicit converter."));
                return null;
            }

            var targetNames = new HashSet<string>(TypeShapes.GetEnumFields(destination).Select(f => f.Name), StringComparer.Ordinal);
            var missing = TypeShapes.GetEnumFields(source).Select(f => f.Name).Where(n => !targetNames.Contains(n)).ToArray();
            if (missing.Length > 0)
            {
                errors.Add(new GenError(
                    MappingDiagnostics.EnumProblem,
                    prefix,
                    $"member '{member}' cannot map enum '{TypeShapes.Format(source)}' to '{TypeShapes.Format(destination)}'; missing target enum name(s): {string.Join(", ", missing)}."));
                return null;
            }

            return new GenConversion(GenConversionKind.EnumToEnum, source, destination);
        }

        // 7. Enum -> string (non-Flags).
        if (sourceIsEnum && destination.SpecialType == SpecialType.System_String)
        {
            if (TypeShapes.HasFlagsAttribute(source))
            {
                errors.Add(new GenError(
                    MappingDiagnostics.EnumProblem,
                    prefix,
                    $"member '{member}' cannot map [Flags] enum '{TypeShapes.Format(source)}' to '{TypeShapes.Format(destination)}' without an explicit converter."));
                return null;
            }

            return new GenConversion(GenConversionKind.EnumToString, source, destination);
        }

        // 8. string -> Enum (exact ordinal name).
        if (source.SpecialType == SpecialType.System_String && destIsEnum)
        {
            return new GenConversion(GenConversionKind.StringToEnum, source, destination);
        }

        // 9. Collections (string is not a collection).
        if (source.SpecialType != SpecialType.System_String && destination.SpecialType != SpecialType.System_String
            && TryGetSupportedDestinationCollection(destination, out var destElement, out var toArray))
        {
            if (TryGetSourceElementType(source, out var sourceElement, out var ambiguousSource))
            {
                var element = TryPlanConversion(sourceElement, destElement, prefix, member, errors);
                if (element is null)
                {
                    return null;
                }

                return new GenConversion(GenConversionKind.Collection, source, destination)
                {
                    Inner = element,
                    CollectionToArray = toArray,
                    SourceElement = sourceElement,
                    DestinationElement = destElement,
                };
            }

            if (ambiguousSource)
            {
                errors.Add(new GenError(
                    MappingDiagnostics.NoConversion,
                    prefix,
                    member,
                    TypeShapes.Format(source) + " (implements multiple IEnumerable<T> interfaces)",
                    TypeShapes.Format(destination)));
                return null;
            }
        }

        // 10. No rule.
        if (IsComplex(source) && IsComplex(destination))
        {
            errors.Add(new GenError(
                MappingDiagnostics.MissingNestedMap,
                prefix,
                member,
                source.ToDisplayString(SymbolDisplayFormat.MinimallyQualifiedFormat),
                destination.ToDisplayString(SymbolDisplayFormat.MinimallyQualifiedFormat)));
        }
        else
        {
            errors.Add(new GenError(MappingDiagnostics.NoConversion, prefix, member, TypeShapes.Format(source), TypeShapes.Format(destination)));
        }

        return null;
    }

    private GenConversion? TryPlanNullable(
        ITypeSymbol source,
        ITypeSymbol destination,
        ITypeSymbol? underlyingSource,
        ITypeSymbol? underlyingDest,
        string prefix,
        string member,
        List<GenError> errors)
    {
        if (underlyingSource is not null && underlyingDest is not null)
        {
            var inner = TryPlanConversion(underlyingSource, underlyingDest, prefix, member, errors);
            return inner is null ? null : new GenConversion(GenConversionKind.NullableToNullable, source, destination) { Inner = inner };
        }

        if (underlyingSource is not null)
        {
            var inner = TryPlanConversion(underlyingSource, destination, prefix, member, errors);
            var kind = destination.IsValueType ? GenConversionKind.NullableUnwrap : GenConversionKind.NullableToRef;
            return inner is null ? null : new GenConversion(kind, source, destination) { Inner = inner };
        }

        var wrapInner = TryPlanConversion(source, underlyingDest!, prefix, member, errors);
        var wrapKind = source.IsValueType ? GenConversionKind.NullableWrap : GenConversionKind.RefToNullable;
        return wrapInner is null ? null : new GenConversion(wrapKind, source, destination) { Inner = wrapInner };
    }

    private static bool IsComplex(ITypeSymbol type)
    {
        if (TypeShapes.IsNullableValueType(type, out var underlying))
        {
            type = underlying;
        }

        return type.TypeKind is TypeKind.Class or TypeKind.Struct or TypeKind.Interface
            && type.SpecialType == SpecialType.None
            && !IsCollectionType(type);
    }

    private static bool IsEnumerableOfT(ITypeSymbol type) =>
        type is INamedTypeSymbol { IsGenericType: true } named
        && named.OriginalDefinition.SpecialType == SpecialType.System_Collections_Generic_IEnumerable_T;

    private static bool IsCollectionType(ITypeSymbol type)
    {
        if (type.SpecialType == SpecialType.System_String)
        {
            return false;
        }

        if (type is IArrayTypeSymbol || IsEnumerableOfT(type))
        {
            return true;
        }

        return type.AllInterfaces.Any(IsEnumerableOfT);
    }

    private bool TryGetSupportedDestinationCollection(ITypeSymbol destination, out ITypeSymbol element, out bool toArray)
    {
        if (destination is IArrayTypeSymbol { Rank: 1 } array)
        {
            element = array.ElementType;
            toArray = true;
            return true;
        }

        if (destination is INamedTypeSymbol { IsGenericType: true, TypeArguments.Length: 1 } named)
        {
            var definition = named.OriginalDefinition;
            if (SymbolEqualityComparer.Default.Equals(definition, _listDefinition)
                || definition.SpecialType is SpecialType.System_Collections_Generic_IList_T
                    or SpecialType.System_Collections_Generic_ICollection_T
                    or SpecialType.System_Collections_Generic_IEnumerable_T
                    or SpecialType.System_Collections_Generic_IReadOnlyList_T
                    or SpecialType.System_Collections_Generic_IReadOnlyCollection_T)
            {
                element = named.TypeArguments[0];
                toArray = false;
                return true;
            }
        }

        element = null!;
        toArray = false;
        return false;
    }

    private static bool TryGetSourceElementType(ITypeSymbol source, out ITypeSymbol element, out bool ambiguous)
    {
        ambiguous = false;
        if (source is IArrayTypeSymbol { Rank: 1 } array)
        {
            element = array.ElementType;
            return true;
        }

        if (IsEnumerableOfT(source))
        {
            element = ((INamedTypeSymbol)source).TypeArguments[0];
            return true;
        }

        var interfaces = source.AllInterfaces.Where(IsEnumerableOfT).ToList();
        if (interfaces.Count == 1)
        {
            element = interfaces[0].TypeArguments[0];
            return true;
        }

        ambiguous = interfaces.Count > 1;
        element = null!;
        return false;
    }

    private static ShapeProperty? FindMatchingWritableProperty(string paramName, string? ruleKey, List<ShapeProperty> destWritable)
    {
        if (ruleKey is not null)
        {
            var byRule = destWritable.FirstOrDefault(p => string.Equals(p.Name, ruleKey, StringComparison.Ordinal));
            if (byRule is not null)
            {
                return byRule;
            }
        }

        var exact = destWritable.FirstOrDefault(p => string.Equals(p.Name, paramName, StringComparison.Ordinal));
        if (exact is not null)
        {
            return exact;
        }

        var ci = destWritable.Where(p => AsciiNames.EqualsIgnoreAsciiCase(p.Name, paramName)).ToList();
        return ci.Count == 1 ? ci[0] : null;
    }

    private static (ShapeProperty? Property, List<string>? Ambiguous) MatchSourceProperty(string target, List<ShapeProperty> sourceProps)
    {
        foreach (var prop in sourceProps)
        {
            if (string.Equals(prop.Name, target, StringComparison.Ordinal))
            {
                return (prop, null);
            }
        }

        var matches = sourceProps.Where(p => AsciiNames.EqualsIgnoreAsciiCase(p.Name, target)).ToList();
        if (matches.Count == 0)
        {
            return (null, null);
        }

        return matches.Count == 1 ? (matches[0], null) : (null, matches.Select(m => m.Name).ToList());
    }

    private static (string? Key, GenRule? Rule, List<string>? Ambiguous) MatchRule(string target, Dictionary<string, GenRule> rules)
    {
        if (rules.TryGetValue(target, out var exact))
        {
            return (target, exact, null);
        }

        var matches = rules.Where(r => AsciiNames.EqualsIgnoreAsciiCase(r.Key, target)).ToList();
        if (matches.Count == 0)
        {
            return (null, null, null);
        }

        return matches.Count == 1 ? (matches[0].Key, matches[0].Value, null) : (null, null, matches.Select(m => m.Key).ToList());
    }

    private sealed class ResolvedParam
    {
        public ResolvedParam(IParameterSymbol parameter, GenValueSource value, string? ruleKey)
        {
            Parameter = parameter;
            Value = value;
            RuleKey = ruleKey;
        }

        public IParameterSymbol Parameter { get; }

        public GenValueSource Value { get; }

        public string? RuleKey { get; }
    }

    private sealed class CandidateCtor
    {
        public CandidateCtor(IMethodSymbol constructor)
        {
            Constructor = constructor;
        }

        public IMethodSymbol Constructor { get; }

        public List<ResolvedParam> Resolved { get; } = new();

        public List<string> Missing { get; } = new();

        public List<(string ParamName, string? RuleKey)> IgnoredRequired { get; } = new();

        public List<(string ParamName, List<string> Candidates)> Ambiguous { get; } = new();

        public bool IsSatisfiable => Missing.Count == 0 && IgnoredRequired.Count == 0 && Ambiguous.Count == 0;
    }

    private sealed class CtorSelection
    {
        private CtorSelection(IMethodSymbol? constructor, bool useDefaultStruct, bool succeeded)
        {
            Constructor = constructor;
            UseDefaultStruct = useDefaultStruct;
            Succeeded = succeeded;
        }

        public IMethodSymbol? Constructor { get; }

        public bool UseDefaultStruct { get; }

        public bool Succeeded { get; }

        public List<GenCtorArg> Args { get; } = new();

        public HashSet<string> AssignedProperties { get; } = new(StringComparer.Ordinal);

        public HashSet<string> UsedRuleKeys { get; } = new(StringComparer.Ordinal);

        public List<GenBinding> ExistingBindings { get; } = new();

        public bool HasCtorOnlyMembers { get; set; }

        public static CtorSelection Success(IMethodSymbol? constructor, bool useDefaultStruct) => new(constructor, useDefaultStruct, true);

        public static CtorSelection Failure() => new(null, false, false);
    }
}

/// <summary>(source, destination) key compared with <see cref="SymbolEqualityComparer.Default"/> (ignores nullable annotations).</summary>
internal readonly struct TypePair : IEquatable<TypePair>
{
    public TypePair(ITypeSymbol source, ITypeSymbol destination)
    {
        Source = source;
        Destination = destination;
    }

    public ITypeSymbol Source { get; }

    public ITypeSymbol Destination { get; }

    public bool Equals(TypePair other) =>
        SymbolEqualityComparer.Default.Equals(Source, other.Source) && SymbolEqualityComparer.Default.Equals(Destination, other.Destination);

    public override bool Equals(object? obj) => obj is TypePair other && Equals(other);

    public override int GetHashCode()
    {
        unchecked
        {
            return (SymbolEqualityComparer.Default.GetHashCode(Source) * 397) ^ SymbolEqualityComparer.Default.GetHashCode(Destination);
        }
    }
}

/// <summary>ASCII-only case-insensitive comparison, identical to the runtime <c>AsciiNameComparer</c> (tech-design-p6-p9 §R1.8).</summary>
internal static class AsciiNames
{
    public static bool EqualsIgnoreAsciiCase(string left, string right)
    {
        if (left.Length != right.Length)
        {
            return false;
        }

        for (var i = 0; i < left.Length; i++)
        {
            var a = left[i];
            var b = right[i];
            if (a == b)
            {
                continue;
            }

            if (!IsAsciiLetter(a) || !IsAsciiLetter(b) || (a | 0x20) != (b | 0x20))
            {
                return false;
            }
        }

        return true;
    }

    private static bool IsAsciiLetter(char c) => (uint)((c | 0x20) - 'a') <= 'z' - 'a';
}
