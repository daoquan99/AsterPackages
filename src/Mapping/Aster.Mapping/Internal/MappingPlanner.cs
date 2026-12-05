using System.Linq.Expressions;
using System.Reflection;
using System.Runtime.CompilerServices;

namespace Aster.Mapping.Internal;

internal sealed class MappingPlanner
{
    private readonly IReadOnlyList<MapDefinition> _maps;
    private readonly HashSet<MapKey> _mapKeys;
    private readonly IReadOnlyDictionary<MapKey, ConverterEntry> _converters;
    private readonly IReadOnlyList<string> _initialErrors;

    public MappingPlanner(
        IReadOnlyList<MapDefinition> maps,
        IReadOnlyDictionary<MapKey, ConverterEntry> converters,
        IReadOnlyList<string> initialErrors,
        IEnumerable<MapKey>? generatedMapKeys = null)
    {
        _maps = maps;
        _mapKeys = maps.Select(m => m.Key).ToHashSet();
        if (generatedMapKeys is not null)
        {
            // Generated maps (AddGeneratedMap) count as configured maps when planning nested members (tech-design-p6-p9 §5.4).
            _mapKeys.UnionWith(generatedMapKeys);
        }
        _converters = converters;
        _initialErrors = initialErrors;
    }

    public List<MapPlan> ValidateAndPlan(out List<string> errors)
    {
        errors = [.. _initialErrors];
        var plans = new List<MapPlan>(_maps.Count);

        foreach (var definition in _maps)
        {
            errors.AddRange(definition.ConfigErrors);
            var plan = PlanMap(definition, errors);
            if (plan is not null)
            {
                plans.Add(plan);
            }
        }

        return plans;
    }

    private MapPlan? PlanMap(MapDefinition definition, List<string> errors)
    {
        var prefix = $"{TypeNameFormatter.Format(definition.SourceType)} -> {TypeNameFormatter.Format(definition.DestinationType)}";
        var sourceReadableProps = GetReadablePublicProperties(definition.SourceType);
        var destWritableProps = GetWritablePublicProperties(definition.DestinationType);

        var effectiveRules = BuildEffectiveRules(definition, prefix, errors);

        // Validate Ignore on required members upfront, before constructor matching can skip properties.
        foreach (var (ruleName, rule) in effectiveRules)
        {
            if (rule.Kind == MemberRuleKind.Ignore && IsRequired(rule.DestinationProperty))
            {
                errors.Add($"{prefix}: cannot ignore required member '{ruleName}'.");
            }
        }

        if (definition.DestinationType.IsAbstract || definition.DestinationType.IsInterface)
        {
            errors.Add($"{prefix}: destination type '{TypeNameFormatter.Format(definition.DestinationType)}' cannot be instantiated.");
            return null;
        }

        var (ctor, useDefaultStructCtor, ctorArgs, ctorAssignedProps, usedRuleKeys, hasCtorOnlyMembers, existingCtorBindings, ctorSucceeded) =
            SelectConstructorAndArgs(definition, sourceReadableProps, destWritableProps, effectiveRules, prefix, errors);

        var createBindings = new List<PropertyBindingPlan>();
        var existingBindings = new List<PropertyBindingPlan>(existingCtorBindings);
        var hasCtorOrInitOnlyMembers = hasCtorOnlyMembers;

        foreach (var destProp in destWritableProps)
        {
            if (ctorAssignedProps.Contains(destProp))
            {
                continue;
            }

            if (effectiveRules.TryGetValue(destProp.Name, out var rule))
            {
                usedRuleKeys.Add(destProp.Name);
                if (rule.Kind == MemberRuleKind.Ignore)
                {
                    continue;
                }

                var expr = rule.SourceExpression!;
                if (TryPlanConversion(expr.ReturnType, destProp.PropertyType, prefix, destProp.Name, errors, out var conv))
                {
                    var binding = new PropertyBindingPlan(destProp, ValueSourcePlan.FromExpression(expr), conv);
                    createBindings.Add(binding);
                    if (IsInitOnly(destProp))
                    {
                        hasCtorOrInitOnlyMembers = true;
                    }
                    else
                    {
                        existingBindings.Add(binding);
                    }
                }

                continue;
            }

            var matchResult = MatchSourceProperty(destProp.Name, sourceReadableProps);
            if (matchResult.IsAmbiguous)
            {
                errors.Add(
                    $"{prefix}: destination member '{destProp.Name}' is ambiguous; multiple source members match case-insensitively ({string.Join(", ", matchResult.AmbiguousNames)}).");
                continue;
            }

            if (matchResult.Property is null)
            {
                errors.Add($"{prefix}: destination member '{destProp.Name}' is not mapped");
                continue;
            }

            if (TryPlanConversion(matchResult.Property.PropertyType, destProp.PropertyType, prefix, destProp.Name, errors, out var propConv))
            {
                var binding = new PropertyBindingPlan(destProp, ValueSourcePlan.FromProperty(matchResult.Property), propConv);
                createBindings.Add(binding);
                if (IsInitOnly(destProp))
                {
                    hasCtorOrInitOnlyMembers = true;
                }
                else
                {
                    existingBindings.Add(binding);
                }
            }
        }

        // Check for any explicit ForMember targeting a non-writable property not matched by ctor.
        foreach (var (ruleName, rule) in effectiveRules)
        {
            if (usedRuleKeys.Contains(ruleName))
            {
                continue;
            }

            if (rule.Kind == MemberRuleKind.MapFrom)
            {
                errors.Add(
                    $"{prefix}: destination member '{ruleName}' is not writable and does not match any parameter of the selected constructor.");
            }
        }

        if (!ctorSucceeded)
        {
            return null;
        }

        return new MapPlan(
            definition.SourceType,
            definition.DestinationType,
            ctor,
            useDefaultStructCtor,
            ctorArgs,
            createBindings,
            existingBindings,
            hasCtorOrInitOnlyMembers);
    }

    private static Dictionary<string, MemberRule> BuildEffectiveRules(
        MapDefinition definition,
        string prefix,
        List<string> errors)
    {
        var result = new Dictionary<string, MemberRule>(definition.Rules, StringComparer.Ordinal);
        if (definition.ReverseOf is null)
        {
            return result;
        }

        var forward = definition.ReverseOf;
        var reversedTargets = new Dictionary<string, PropertyInfo>(StringComparer.Ordinal);
        var destProps = CollectPublicProperties(definition.DestinationType)
            .GroupBy(p => p.Name, StringComparer.Ordinal)
            .ToDictionary(g => g.Key, g => SelectMostDerived(g), StringComparer.Ordinal);

        foreach (var (_, forwardRule) in forward.Rules)
        {
            if (forwardRule.Kind != MemberRuleKind.MapFrom)
            {
                // Ignored members on forward map do not infer anything for reverse map.
                continue;
            }

            var sourceExpr = forwardRule.SourceExpression!;
            if (!TryExtractDirectSourceProperty(sourceExpr, out var forwardSourceProp))
            {
                errors.Add(
                    $"{prefix}: reverse map is ambiguous because forward map contains a complex MapFrom expression for member '{forwardRule.DestinationProperty.Name}'.");
                continue;
            }

            var forwardDestProp = forwardRule.DestinationProperty;
            if (forwardDestProp.GetMethod is not { IsPublic: true })
            {
                errors.Add(
                    $"{prefix}: reverse map is ambiguous because property '{forwardDestProp.Name}' on '{TypeNameFormatter.Format(definition.SourceType)}' is not readable.");
                continue;
            }

            if (!reversedTargets.TryAdd(forwardSourceProp.Name, forwardDestProp))
            {
                errors.Add(
                    $"{prefix}: reverse map is ambiguous because multiple forward members map from '{forwardSourceProp.Name}'.");
                continue;
            }

            // If reverse map explicitly configured this member, explicit rule takes precedence.
            if (result.ContainsKey(forwardSourceProp.Name))
            {
                continue;
            }

            if (destProps.TryGetValue(forwardSourceProp.Name, out var reverseDestProp))
            {
                var param = Expression.Parameter(definition.SourceType, "s");
                var body = Expression.Property(param, forwardDestProp);
                var lambda = Expression.Lambda(body, param);
                result[reverseDestProp.Name] = new MemberRule(reverseDestProp, MemberRuleKind.MapFrom, lambda);
            }
        }

        return result;
    }

    private (
        ConstructorInfo? Ctor,
        bool UseDefaultStructCtor,
        List<CtorArgPlan> Args,
        HashSet<PropertyInfo> AssignedProps,
        HashSet<string> UsedRuleKeys,
        bool HasCtorOnlyMembers,
        List<PropertyBindingPlan> ExistingCtorBindings,
        bool Succeeded)
        SelectConstructorAndArgs(
            MapDefinition definition,
            IReadOnlyList<PropertyInfo> sourceReadableProps,
            IReadOnlyList<PropertyInfo> destWritableProps,
            Dictionary<string, MemberRule> effectiveRules,
            string prefix,
            List<string> errors)
    {
        var ctors = definition.DestinationType.GetConstructors(BindingFlags.Public | BindingFlags.Instance);
        var parameterless = ctors.FirstOrDefault(c => c.GetParameters().Length == 0);
        if (parameterless is not null)
        {
            return (parameterless, false, [], new HashSet<PropertyInfo>(), new HashSet<string>(StringComparer.Ordinal), false, [], true);
        }

        if (definition.DestinationType.IsValueType && ctors.Length == 0)
        {
            return (null, true, [], new HashSet<PropertyInfo>(), new HashSet<string>(StringComparer.Ordinal), false, [], true);
        }

        var orderedCtors = ctors
            .Select(c => (Ctor: c, Parameters: c.GetParameters()))
            .OrderByDescending(x => x.Parameters.Length)
            .ToList();

        var satisfiable = new List<CandidateCtor>();
        var ignoredRequiredCandidates = new List<CandidateCtor>();
        var ambiguousCandidates = new List<CandidateCtor>();

        foreach (var (ctor, parameters) in orderedCtors)
        {
            var candidate = EvaluateConstructor(ctor, parameters, sourceReadableProps, effectiveRules);
            if (candidate.IsSatisfiable)
            {
                satisfiable.Add(candidate);
            }
            else if (candidate.MissingParams.Count == 0 && candidate.IgnoredRequiredParams.Count > 0)
            {
                ignoredRequiredCandidates.Add(candidate);
            }
            else if (candidate.MissingParams.Count == 0 && candidate.AmbiguousParams.Count > 0)
            {
                ambiguousCandidates.Add(candidate);
            }
        }

        if (satisfiable.Count == 0)
        {
            if (ignoredRequiredCandidates.Count > 0)
            {
                var bestIgnored = ignoredRequiredCandidates[0];
                foreach (var (paramName, ruleKey) in bestIgnored.IgnoredRequiredParams)
                {
                    var detail = ruleKey is not null && !string.Equals(paramName, ruleKey, StringComparison.Ordinal)
                        ? $"'{paramName}' (member '{ruleKey}')"
                        : $"'{paramName}'";
                    errors.Add($"{prefix}: cannot ignore required constructor parameter {detail}.");
                }
            }
            else if (ambiguousCandidates.Count > 0)
            {
                var bestAmbiguous = ambiguousCandidates[0];
                foreach (var (pName, candidates) in bestAmbiguous.AmbiguousParams)
                {
                    errors.Add(
                        $"{prefix}: constructor parameter '{pName}' is ambiguous; multiple source members match case-insensitively ({string.Join(", ", candidates)}).");
                }
            }
            else
            {
                errors.Add($"{prefix}: no suitable public constructor found.");
            }

            return (null, false, [], new HashSet<PropertyInfo>(), new HashSet<string>(StringComparer.Ordinal), false, [], false);
        }

        var maxParamCount = satisfiable[0].Parameters.Length;
        var topCandidates = satisfiable.Where(c => c.Parameters.Length == maxParamCount).ToList();
        if (topCandidates.Count > 1)
        {
            errors.Add($"{prefix}: multiple public constructors with {maxParamCount} parameters are equally satisfiable (ambiguous).");
            return (null, false, [], new HashSet<PropertyInfo>(), new HashSet<string>(StringComparer.Ordinal), false, [], false);
        }

        var chosen = topCandidates[0];
        var args = new List<CtorArgPlan>(chosen.Parameters.Length);
        var assignedProps = new HashSet<PropertyInfo>();
        var usedRuleKeys = new HashSet<string>(StringComparer.Ordinal);
        var existingCtorBindings = new List<PropertyBindingPlan>();
        var hasCtorOnlyMembers = false;

        foreach (var resolved in chosen.ResolvedParams)
        {
            if (resolved.RuleKey is not null)
            {
                usedRuleKeys.Add(resolved.RuleKey);
            }

            var paramName = resolved.Parameter.Name ?? resolved.Parameter.Position.ToString(System.Globalization.CultureInfo.InvariantCulture);
            var writableMatch = FindMatchingWritableProperty(paramName, resolved.RuleKey, destWritableProps);
            if (writableMatch is not null)
            {
                assignedProps.Add(writableMatch);
            }

            if (resolved.ValueSource.UseDefaultValue)
            {
                args.Add(new CtorArgPlan(resolved.Parameter, resolved.ValueSource, conversion: null));
                continue;
            }

            var srcType = resolved.ValueSource.CustomExpression is not null
                ? resolved.ValueSource.CustomExpression.ReturnType
                : resolved.ValueSource.SourceProperty!.PropertyType;

            if (TryPlanConversion(srcType, resolved.Parameter.ParameterType, prefix, paramName, errors, out var conv))
            {
                args.Add(new CtorArgPlan(resolved.Parameter, resolved.ValueSource, conv));

                if (writableMatch is not null && !IsInitOnly(writableMatch))
                {
                    if (TryPlanConversion(srcType, writableMatch.PropertyType, prefix, writableMatch.Name, errors, out var existingConv))
                    {
                        existingCtorBindings.Add(new PropertyBindingPlan(writableMatch, resolved.ValueSource, existingConv));
                    }
                }
                else
                {
                    hasCtorOnlyMembers = true;
                }
            }
        }

        return (chosen.Ctor, false, args, assignedProps, usedRuleKeys, hasCtorOnlyMembers, existingCtorBindings, true);
    }

    private static CandidateCtor EvaluateConstructor(
        ConstructorInfo ctor,
        ParameterInfo[] parameters,
        IReadOnlyList<PropertyInfo> sourceReadableProps,
        Dictionary<string, MemberRule> effectiveRules)
    {
        var resolvedParams = new List<ResolvedCtorParam>(parameters.Length);
        var missingParams = new List<string>();
        var ignoredRequiredParams = new List<(string ParamName, string? RuleKey)>();
        var ambiguousParams = new List<(string ParamName, IReadOnlyList<string> Candidates)>();

        foreach (var param in parameters)
        {
            var paramName = param.Name ?? string.Empty;
            var ruleMatch = MatchRule(paramName, effectiveRules);
            if (ruleMatch.IsAmbiguous)
            {
                ambiguousParams.Add((paramName, ruleMatch.AmbiguousNames));
                continue;
            }

            if (ruleMatch.Rule is not null)
            {
                if (ruleMatch.Rule.Kind == MemberRuleKind.Ignore)
                {
                    if (param.HasDefaultValue)
                    {
                        resolvedParams.Add(new ResolvedCtorParam(param, ValueSourcePlan.FromDefaultValue(param.DefaultValue), ruleMatch.RuleKey));
                    }
                    else
                    {
                        ignoredRequiredParams.Add((paramName, ruleMatch.RuleKey));
                    }

                    continue;
                }

                resolvedParams.Add(new ResolvedCtorParam(param, ValueSourcePlan.FromExpression(ruleMatch.Rule.SourceExpression!), ruleMatch.RuleKey));
                continue;
            }

            var srcMatch = MatchSourceProperty(paramName, sourceReadableProps);
            if (srcMatch.IsAmbiguous)
            {
                ambiguousParams.Add((paramName, srcMatch.AmbiguousNames));
                continue;
            }

            if (srcMatch.Property is not null)
            {
                resolvedParams.Add(new ResolvedCtorParam(param, ValueSourcePlan.FromProperty(srcMatch.Property), null));
                continue;
            }

            if (param.HasDefaultValue)
            {
                resolvedParams.Add(new ResolvedCtorParam(param, ValueSourcePlan.FromDefaultValue(param.DefaultValue), null));
                continue;
            }

            missingParams.Add(paramName);
        }

        return new CandidateCtor(ctor, parameters, resolvedParams, missingParams, ignoredRequiredParams, ambiguousParams);
    }

    private bool TryPlanConversion(
        Type sourceType,
        Type destType,
        string prefix,
        string memberName,
        List<string> errors,
        out ConversionPlan plan)
    {
        var key = new MapKey(sourceType, destType);

        // 1. Custom converter (highest priority, even over S == D).
        if (_converters.TryGetValue(key, out var converter))
        {
            plan = ConversionPlan.ForConverter(sourceType, destType, converter);
            return true;
        }

        // 2. Identity S == D (non-collection, and no explicit map (S, S)).
        if (sourceType == destType && !IsCollectionType(sourceType) && !_mapKeys.Contains(key))
        {
            plan = ConversionPlan.ForIdentity(sourceType);
            return true;
        }

        // 3. Configured map (S, D).
        if (_mapKeys.Contains(key))
        {
            plan = ConversionPlan.ForNestedMap(sourceType, destType);
            return true;
        }

        // 4. Nullable value type lifting.
        var uS = Nullable.GetUnderlyingType(sourceType);
        var uD = Nullable.GetUnderlyingType(destType);
        if (uS is not null || uD is not null)
        {
            return TryPlanNullableConversion(sourceType, destType, uS, uD, prefix, memberName, errors, out plan);
        }

        // 5. Lossless numeric widening (tech-design §8.2 allow-list).
        if (NumericConversionRules.IsAllowed(sourceType, destType))
        {
            plan = ConversionPlan.ForNumeric(sourceType, destType);
            return true;
        }

        // 6. Enum -> Enum (by name, non-Flags).
        if (sourceType.IsEnum && destType.IsEnum)
        {
            if (sourceType.IsDefined(typeof(FlagsAttribute), false) || destType.IsDefined(typeof(FlagsAttribute), false))
            {
                errors.Add(
                    $"{prefix}: member '{memberName}' cannot map [Flags] enum '{TypeNameFormatter.Format(sourceType)}' to '{TypeNameFormatter.Format(destType)}' without an explicit converter.");
                plan = null!;
                return false;
            }

            var targetNames = new HashSet<string>(Enum.GetNames(destType), StringComparer.Ordinal);
            var missing = Enum.GetNames(sourceType).Where(n => !targetNames.Contains(n)).ToArray();
            if (missing.Length > 0)
            {
                errors.Add(
                    $"{prefix}: member '{memberName}' cannot map enum '{TypeNameFormatter.Format(sourceType)}' to '{TypeNameFormatter.Format(destType)}'; missing target enum name(s): {string.Join(", ", missing)}.");
                plan = null!;
                return false;
            }

            plan = ConversionPlan.ForEnumToEnum(sourceType, destType);
            return true;
        }

        // 7. Enum -> string (non-Flags).
        if (sourceType.IsEnum && destType == typeof(string))
        {
            if (sourceType.IsDefined(typeof(FlagsAttribute), false))
            {
                errors.Add(
                    $"{prefix}: member '{memberName}' cannot map [Flags] enum '{TypeNameFormatter.Format(sourceType)}' to '{TypeNameFormatter.Format(destType)}' without an explicit converter.");
                plan = null!;
                return false;
            }

            plan = ConversionPlan.ForEnumToString(sourceType, destType);
            return true;
        }

        // 8. string -> Enum (exact ordinal name via FrozenDictionary).
        if (sourceType == typeof(string) && destType.IsEnum)
        {
            plan = ConversionPlan.ForStringToEnum(sourceType, destType);
            return true;
        }

        // 9. Collections (string is NOT a collection).
        if (sourceType != typeof(string) && destType != typeof(string))
        {
            if (TryGetSupportedDestinationCollection(destType, out var dstElem, out var targetKind))
            {
                if (TryGetSourceElementType(sourceType, out var srcElem, out var isAmbiguousSrc))
                {
                    if (TryPlanConversion(srcElem, dstElem, prefix, memberName, errors, out var elemPlan))
                    {
                        plan = ConversionPlan.ForCollection(sourceType, destType, targetKind, srcElem, dstElem, elemPlan);
                        return true;
                    }

                    plan = null!;
                    return false;
                }

                if (isAmbiguousSrc)
                {
                    errors.Add(
                        $"{prefix}: member '{memberName}' source type '{TypeNameFormatter.Format(sourceType)}' implements multiple IEnumerable<T> interfaces.");
                    plan = null!;
                    return false;
                }
            }
        }

        // 10. No valid conversion rule.
        errors.Add(
            $"{prefix}: no conversion or mapping configured for member '{memberName}' from '{TypeNameFormatter.Format(sourceType)}' to '{TypeNameFormatter.Format(destType)}'.");
        plan = null!;
        return false;
    }

    private bool TryPlanNullableConversion(
        Type sourceType,
        Type destType,
        Type? uS,
        Type? uD,
        string prefix,
        string memberName,
        List<string> errors,
        out ConversionPlan plan)
    {
        if (uS is not null && uD is not null)
        {
            if (TryPlanConversion(uS, uD, prefix, memberName, errors, out var inner))
            {
                plan = ConversionPlan.ForNullable(ConversionKind.NullableToNullable, sourceType, destType, inner);
                return true;
            }
        }
        else if (uS is not null)
        {
            if (TryPlanConversion(uS, destType, prefix, memberName, errors, out var inner))
            {
                var kind = destType.IsValueType ? ConversionKind.NullableUnwrap : ConversionKind.NullableToRef;
                plan = ConversionPlan.ForNullable(kind, sourceType, destType, inner);
                return true;
            }
        }
        else if (uD is not null)
        {
            if (TryPlanConversion(sourceType, uD, prefix, memberName, errors, out var inner))
            {
                var kind = sourceType.IsValueType ? ConversionKind.NullableWrap : ConversionKind.RefToNullable;
                plan = ConversionPlan.ForNullable(kind, sourceType, destType, inner);
                return true;
            }
        }

        plan = null!;
        return false;
    }

    private static bool IsCollectionType(Type type)
    {
        if (type == typeof(string))
        {
            return false;
        }

        if (type.IsArray)
        {
            return true;
        }

        if (type.IsGenericType && type.GetGenericTypeDefinition() == typeof(IEnumerable<>))
        {
            return true;
        }

        foreach (var iface in type.GetInterfaces())
        {
            if (iface.IsGenericType && iface.GetGenericTypeDefinition() == typeof(IEnumerable<>))
            {
                return true;
            }
        }

        return false;
    }

    private static bool TryGetSupportedDestinationCollection(
        Type destType,
        out Type elementType,
        out CollectionTargetKind targetKind)
    {
        if (destType.IsArray && destType.GetArrayRank() == 1)
        {
            elementType = destType.GetElementType()!;
            targetKind = CollectionTargetKind.Array;
            return true;
        }

        if (destType.IsGenericType)
        {
            var def = destType.GetGenericTypeDefinition();
            if (def == typeof(List<>)
                || def == typeof(IList<>)
                || def == typeof(ICollection<>)
                || def == typeof(IEnumerable<>)
                || def == typeof(IReadOnlyList<>)
                || def == typeof(IReadOnlyCollection<>))
            {
                elementType = destType.GetGenericArguments()[0];
                targetKind = CollectionTargetKind.List;
                return true;
            }
        }

        elementType = null!;
        targetKind = default;
        return false;
    }

    private static bool TryGetSourceElementType(Type sourceType, out Type elementType, out bool isAmbiguous)
    {
        isAmbiguous = false;
        if (sourceType.IsArray && sourceType.GetArrayRank() == 1)
        {
            elementType = sourceType.GetElementType()!;
            return true;
        }

        if (sourceType.IsGenericType && sourceType.GetGenericTypeDefinition() == typeof(IEnumerable<>))
        {
            elementType = sourceType.GetGenericArguments()[0];
            return true;
        }

        var enumInterfaces = sourceType
            .GetInterfaces()
            .Where(i => i.IsGenericType && i.GetGenericTypeDefinition() == typeof(IEnumerable<>))
            .ToArray();

        if (enumInterfaces.Length == 1)
        {
            elementType = enumInterfaces[0].GetGenericArguments()[0];
            return true;
        }

        if (enumInterfaces.Length > 1)
        {
            isAmbiguous = true;
        }

        elementType = null!;
        return false;
    }

    private static bool TryExtractDirectSourceProperty(LambdaExpression expression, out PropertyInfo property)
    {
        if (expression.Parameters.Count == 1
            && expression.Body is MemberExpression memberExpr
            && memberExpr.Expression == expression.Parameters[0]
            && memberExpr.Member is PropertyInfo prop
            && prop.GetMethod is { IsPublic: true })
        {
            property = prop;
            return true;
        }

        property = null!;
        return false;
    }

    internal static PropertyInfo[] CollectPublicProperties(Type type)
    {
        if (!type.IsInterface)
        {
            return type.GetProperties(BindingFlags.Public | BindingFlags.Instance)
                .Where(p => p.GetIndexParameters().Length == 0)
                .ToArray();
        }

        var seenTypes = new HashSet<Type>();
        var queue = new Queue<Type>();
        var collected = new List<PropertyInfo>();
        var seenMembers = new HashSet<(Type DeclaringType, string Name)>();

        seenTypes.Add(type);
        queue.Enqueue(type);

        while (queue.Count > 0)
        {
            var current = queue.Dequeue();
            foreach (var prop in current.GetProperties(BindingFlags.Public | BindingFlags.Instance | BindingFlags.DeclaredOnly))
            {
                if (prop.GetIndexParameters().Length != 0)
                {
                    continue;
                }

                var declaringType = prop.DeclaringType ?? current;
                if (seenMembers.Add((declaringType, prop.Name)))
                {
                    collected.Add(prop);
                }
            }

            foreach (var parent in current.GetInterfaces())
            {
                if (seenTypes.Add(parent))
                {
                    queue.Enqueue(parent);
                }
            }
        }

        return collected.ToArray();
    }

    private static PropertyInfo[] GetReadablePublicProperties(Type type) =>
        CollectPublicProperties(type)
            .Where(p => p.GetMethod is { IsPublic: true })
            .GroupBy(p => p.Name, StringComparer.Ordinal)
            .Select(SelectMostDerived)
            .ToArray();

    private static PropertyInfo[] GetWritablePublicProperties(Type type) =>
        CollectPublicProperties(type)
            .Where(p => p.SetMethod is { IsPublic: true })
            .GroupBy(p => p.Name, StringComparer.Ordinal)
            .Select(SelectMostDerived)
            .ToArray();

    internal static PropertyInfo SelectMostDerived(IGrouping<string, PropertyInfo> group)
    {
        PropertyInfo? best = null;
        foreach (var candidate in group)
        {
            if (best is null || IsMoreDerived(candidate, best))
            {
                best = candidate;
            }
        }

        return best!;
    }

    internal static bool IsMoreDerived(PropertyInfo candidate, PropertyInfo best)
    {
        var candidateDeclaring = candidate.DeclaringType;
        var bestDeclaring = best.DeclaringType;
        if (candidateDeclaring is null || bestDeclaring is null)
        {
            return false;
        }

        if (candidateDeclaring.IsSubclassOf(bestDeclaring))
        {
            return true;
        }

        if (candidateDeclaring.IsInterface)
        {
            var interfaces = candidateDeclaring.GetInterfaces();
            for (var i = 0; i < interfaces.Length; i++)
            {
                if (ReferenceEquals(interfaces[i], bestDeclaring))
                {
                    return true;
                }
            }
        }

        return false;
    }

    private static PropertyInfo? FindMatchingWritableProperty(
        string paramName,
        string? ruleKey,
        IReadOnlyList<PropertyInfo> destWritableProps)
    {
        if (ruleKey is not null)
        {
            var byRule = destWritableProps.FirstOrDefault(p => string.Equals(p.Name, ruleKey, StringComparison.Ordinal));
            if (byRule is not null)
            {
                return byRule;
            }
        }

        var exact = destWritableProps.FirstOrDefault(p => string.Equals(p.Name, paramName, StringComparison.Ordinal));
        if (exact is not null)
        {
            return exact;
        }

        var ci = destWritableProps.Where(p => AsciiNameComparer.EqualsIgnoreAsciiCase(p.Name, paramName)).ToArray();
        return ci.Length == 1 ? ci[0] : null;
    }

    internal static bool IsInitOnly(PropertyInfo property) =>
        IsInitOnly(property.SetMethod);

    internal static bool IsInitOnly(MethodInfo? setMethod)
    {
        if (setMethod is null)
        {
            return false;
        }

        var modifiers = setMethod.ReturnParameter.GetRequiredCustomModifiers();
        for (var i = 0; i < modifiers.Length; i++)
        {
            if (ReferenceEquals(modifiers[i], typeof(IsExternalInit)))
            {
                return true;
            }
        }

        return false;
    }

    internal static bool IsRequired(PropertyInfo property) =>
        property.IsDefined(typeof(RequiredMemberAttribute), inherit: false);

    private static SourceMatch MatchSourceProperty(string targetName, IReadOnlyList<PropertyInfo> sourceProps)
    {
        for (var i = 0; i < sourceProps.Count; i++)
        {
            if (string.Equals(sourceProps[i].Name, targetName, StringComparison.Ordinal))
            {
                return new SourceMatch(sourceProps[i], false, []);
            }
        }

        List<PropertyInfo>? matches = null;
        for (var i = 0; i < sourceProps.Count; i++)
        {
            if (AsciiNameComparer.EqualsIgnoreAsciiCase(sourceProps[i].Name, targetName))
            {
                matches ??= [];
                matches.Add(sourceProps[i]);
            }
        }

        if (matches is null)
        {
            return new SourceMatch(null, false, []);
        }

        if (matches.Count == 1)
        {
            return new SourceMatch(matches[0], false, []);
        }

        return new SourceMatch(null, true, matches.Select(m => m.Name).ToArray());
    }

    private static RuleMatch MatchRule(string targetName, Dictionary<string, MemberRule> rules)
    {
        if (rules.TryGetValue(targetName, out var exact))
        {
            return new RuleMatch(targetName, exact, false, []);
        }

        List<KeyValuePair<string, MemberRule>>? matches = null;
        foreach (var kvp in rules)
        {
            if (AsciiNameComparer.EqualsIgnoreAsciiCase(kvp.Key, targetName))
            {
                matches ??= [];
                matches.Add(kvp);
            }
        }

        if (matches is null)
        {
            return new RuleMatch(null, null, false, []);
        }

        if (matches.Count == 1)
        {
            return new RuleMatch(matches[0].Key, matches[0].Value, false, []);
        }

        return new RuleMatch(null, null, true, matches.Select(m => m.Key).ToArray());
    }

    private readonly record struct SourceMatch(PropertyInfo? Property, bool IsAmbiguous, IReadOnlyList<string> AmbiguousNames);

    private readonly record struct RuleMatch(string? RuleKey, MemberRule? Rule, bool IsAmbiguous, IReadOnlyList<string> AmbiguousNames);

    private sealed record ResolvedCtorParam(ParameterInfo Parameter, ValueSourcePlan ValueSource, string? RuleKey);

    private sealed class CandidateCtor
    {
        public CandidateCtor(
            ConstructorInfo ctor,
            ParameterInfo[] parameters,
            List<ResolvedCtorParam> resolvedParams,
            List<string> missingParams,
            List<(string ParamName, string? RuleKey)> ignoredRequiredParams,
            List<(string ParamName, IReadOnlyList<string> Candidates)> ambiguousParams)
        {
            Ctor = ctor;
            Parameters = parameters;
            ResolvedParams = resolvedParams;
            MissingParams = missingParams;
            IgnoredRequiredParams = ignoredRequiredParams;
            AmbiguousParams = ambiguousParams;
        }

        public ConstructorInfo Ctor { get; }

        public ParameterInfo[] Parameters { get; }

        public List<ResolvedCtorParam> ResolvedParams { get; }

        public List<string> MissingParams { get; }

        public List<(string ParamName, string? RuleKey)> IgnoredRequiredParams { get; }

        public List<(string ParamName, IReadOnlyList<string> Candidates)> AmbiguousParams { get; }

        public bool IsSatisfiable =>
            MissingParams.Count == 0
            && IgnoredRequiredParams.Count == 0
            && AmbiguousParams.Count == 0;
    }
}
