using System.Collections.Generic;
using System.Globalization;
using System.Linq;
using System.Text;
using Microsoft.CodeAnalysis;

namespace Aster.Mapping.SourceGenerator;

/// <summary>A public instance property as the runtime planner sees it.</summary>
internal sealed class ShapeProperty
{
    public ShapeProperty(IPropertySymbol symbol)
    {
        Symbol = symbol;
        Name = symbol.Name;
        Type = symbol.Type;
        Readable = symbol.GetMethod is { DeclaredAccessibility: Accessibility.Public };
        Writable = symbol.SetMethod is { DeclaredAccessibility: Accessibility.Public };
        InitOnly = Writable && symbol.SetMethod!.IsInitOnly;
        Required = symbol.IsRequired;
    }

    public IPropertySymbol Symbol { get; }

    public string Name { get; }

    public ITypeSymbol Type { get; }

    public bool Readable { get; }

    public bool Writable { get; }

    public bool InitOnly { get; }

    public bool Required { get; }
}

/// <summary>
/// Symbol-side mirror of the runtime reflection rules (property collection, constructors, <c>TypeNameFormatter</c>,
/// structural fingerprint). Every rule here must stay byte-for-byte equivalent with <c>Aster.Mapping</c>.
/// </summary>
internal static class TypeShapes
{
    /// <summary>Equivalent of <c>CollectPublicProperties</c> grouped by name (most derived wins).</summary>
    public static List<ShapeProperty> GetPublicProperties(ITypeSymbol type) => Dedupe(CollectAll(type));

    /// <summary>Equivalent of <c>MappingPlanner.GetReadablePublicProperties</c> (filter, then most derived per name).</summary>
    public static List<ShapeProperty> GetReadableProperties(ITypeSymbol type) => Dedupe(CollectAll(type).Where(p => p.Readable));

    /// <summary>Equivalent of <c>MappingPlanner.GetWritablePublicProperties</c> (filter, then most derived per name).</summary>
    public static List<ShapeProperty> GetWritableProperties(ITypeSymbol type) => Dedupe(CollectAll(type).Where(p => p.Writable));

    private static List<ShapeProperty> Dedupe(IEnumerable<ShapeProperty> properties)
    {
        var result = new List<ShapeProperty>();
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var property in properties)
        {
            if (seen.Add(property.Name))
            {
                result.Add(property);
            }
        }

        return result;
    }

    /// <summary>All public instance non-indexer properties, most derived declaring type first (reflection order).</summary>
    private static List<ShapeProperty> CollectAll(ITypeSymbol type)
    {
        var result = new List<ShapeProperty>();
        var seenSymbols = new HashSet<IPropertySymbol>(SymbolEqualityComparer.Default);

        IEnumerable<ITypeSymbol> chain;
        if (type.TypeKind == TypeKind.Interface)
        {
            chain = new[] { type }.Concat(type.AllInterfaces);
        }
        else
        {
            var list = new List<ITypeSymbol>();
            for (var current = type; current is not null; current = current.BaseType)
            {
                list.Add(current);
            }

            chain = list;
        }

        // Reflection returns an override instead of the base virtual property (never both); `new` hides return both, the
        // most derived first. Interfaces: the type first, then AllInterfaces.
        foreach (var current in chain)
        {
            foreach (var member in current.GetMembers())
            {
                if (member is not IPropertySymbol { IsStatic: false, IsIndexer: false, DeclaredAccessibility: Accessibility.Public } property
                    || property.ExplicitInterfaceImplementations.Length != 0
                    || seenSymbols.Contains(property.OriginalDefinition))
                {
                    continue;
                }

                for (var overridden = property.OverriddenProperty; overridden is not null; overridden = overridden.OverriddenProperty)
                {
                    seenSymbols.Add(overridden.OriginalDefinition);
                }

                result.Add(new ShapeProperty(property));
            }
        }

        return result;
    }

    /// <summary>Equivalent of <c>Type.GetConstructors(Public | Instance)</c> (implicit struct ctor excluded).</summary>
    public static List<IMethodSymbol> GetPublicConstructors(ITypeSymbol type)
    {
        var result = new List<IMethodSymbol>();
        if (type is not INamedTypeSymbol named || type.TypeKind == TypeKind.Interface)
        {
            return result;
        }

        foreach (var ctor in named.InstanceConstructors)
        {
            if (ctor.DeclaredAccessibility != Accessibility.Public)
            {
                continue;
            }

            if (type.IsValueType && ctor.IsImplicitlyDeclared && ctor.Parameters.Length == 0)
            {
                continue;
            }

            result.Add(ctor);
        }

        return result;
    }

    /// <summary>Equivalent of the runtime <c>TypeNameFormatter.Format(Type)</c>.</summary>
    public static string Format(ITypeSymbol type)
    {
        switch (type)
        {
            case IArrayTypeSymbol array:
                return Format(array.ElementType) + "[" + new string(',', array.Rank - 1) + "]";
            case INamedTypeSymbol named:
            {
                if (named.IsTupleType && named.TupleUnderlyingType is { } underlying)
                {
                    named = underlying;
                }

                if (named.OriginalDefinition.SpecialType == SpecialType.System_Nullable_T)
                {
                    return Format(named.TypeArguments[0]) + "?";
                }

                var args = new List<ITypeSymbol>();
                CollectTypeArguments(named, args);
                var definitionName = MetadataFullName(named.OriginalDefinition);
                if (args.Count == 0)
                {
                    return definitionName;
                }

                var tick = definitionName.IndexOf('`');
                if (tick >= 0)
                {
                    definitionName = definitionName.Substring(0, tick);
                }

                return definitionName + "<" + string.Join(", ", args.Select(Format)) + ">";
            }

            case IDynamicTypeSymbol:
                return "System.Object";
            case ITypeParameterSymbol parameter:
                return parameter.Name;
            default:
                return type.ToDisplayString();
        }
    }

    /// <summary>Equivalent of the runtime <c>MappingFingerprint.Compute</c>.</summary>
    public static string Fingerprint(ITypeSymbol source, ITypeSymbol destination)
    {
        var builder = new StringBuilder("v2|");
        var enums = new Dictionary<string, ITypeSymbol>(StringComparer.Ordinal);
        Describe(builder, source, enums);
        builder.Append('|');
        Describe(builder, destination, enums);
        var described = enums.Values.Select(DescribeEnum).ToList();
        described.Sort(StringComparer.Ordinal);
        builder.Append("|{").Append(string.Join(";", described)).Append('}');
        return builder.ToString();
    }

    private static void CollectEnums(ITypeSymbol type, Dictionary<string, ITypeSymbol> enums)
    {
        switch (type)
        {
            case IArrayTypeSymbol array:
                CollectEnums(array.ElementType, enums);
                return;
            case INamedTypeSymbol { TypeKind: TypeKind.Enum }:
                enums[Format(type)] = type;
                return;
            case INamedTypeSymbol named:
            {
                if (named.IsTupleType && named.TupleUnderlyingType is { } underlying)
                {
                    named = underlying;
                }

                var args = new List<ITypeSymbol>();
                CollectTypeArguments(named, args);
                foreach (var argument in args)
                {
                    CollectEnums(argument, enums);
                }

                return;
            }
        }
    }

    private static string DescribeEnum(ITypeSymbol enumType)
    {
        var fields = GetEnumFields(enumType)
            .Select(f => f.Name + ":" + Convert.ToString(f.ConstantValue, CultureInfo.InvariantCulture));
        return Format(enumType) + (HasFlagsAttribute(enumType) ? "[F]" : string.Empty) + "=" + string.Join(",", fields);
    }

    public static bool IsNullableValueType(ITypeSymbol type, out ITypeSymbol underlying)
    {
        if (type is INamedTypeSymbol { OriginalDefinition.SpecialType: SpecialType.System_Nullable_T } named)
        {
            underlying = named.TypeArguments[0];
            return true;
        }

        underlying = null!;
        return false;
    }

    public static bool HasFlagsAttribute(ITypeSymbol type) =>
        type.GetAttributes().Any(a => a.AttributeClass is { Name: "FlagsAttribute", ContainingNamespace: { Name: "System", ContainingNamespace.IsGlobalNamespace: true } });

    /// <summary>Enum fields in declaration (= metadata) order.</summary>
    public static List<IFieldSymbol> GetEnumFields(ITypeSymbol enumType) =>
        enumType.GetMembers().OfType<IFieldSymbol>().Where(f => f.IsStatic && f.HasConstantValue && f.DeclaredAccessibility == Accessibility.Public).ToList();

    private static void Describe(StringBuilder builder, ITypeSymbol type, Dictionary<string, ITypeSymbol> enums)
    {
        CollectEnums(type, enums);
        builder.Append(Format(type)).Append('{');
        var properties = GetPublicProperties(type);
        foreach (var property in properties)
        {
            CollectEnums(property.Type, enums);
        }

        var props = properties.Select(DescribeProperty).ToList();
        props.Sort(StringComparer.Ordinal);
        builder.Append(string.Join(";", props));
        builder.Append("}{");
        var constructors = GetPublicConstructors(type);
        foreach (var parameter in constructors.SelectMany(c => c.Parameters))
        {
            CollectEnums(parameter.Type, enums);
        }

        var ctors = constructors.Select(DescribeConstructor).ToList();
        ctors.Sort(StringComparer.Ordinal);
        builder.Append(string.Join(";", ctors));
        builder.Append('}');
    }

    private static string DescribeProperty(ShapeProperty property)
    {
        var flags = new StringBuilder(4);
        if (property.Readable)
        {
            flags.Append('r');
        }

        if (property.Writable)
        {
            flags.Append('w');
            if (property.InitOnly)
            {
                flags.Append('i');
            }
        }

        if (property.Required)
        {
            flags.Append('q');
        }

        return property.Name + ":" + Format(property.Type) + ":" + flags;
    }

    private static string DescribeConstructor(IMethodSymbol ctor) =>
        "(" + string.Join(",", ctor.Parameters.Select(p => Format(p.Type) + (p.HasExplicitDefaultValue ? "=" : string.Empty))) + ")";

    private static void CollectTypeArguments(INamedTypeSymbol type, List<ITypeSymbol> args)
    {
        if (type.ContainingType is { } containing)
        {
            CollectTypeArguments(containing, args);
        }

        args.AddRange(type.TypeArguments);
    }

    private static string MetadataFullName(INamedTypeSymbol type)
    {
        var builder = new StringBuilder();
        if (type.ContainingType is { } containing)
        {
            builder.Append(MetadataFullName(containing)).Append('+');
        }
        else if (type.ContainingNamespace is { IsGlobalNamespace: false } ns)
        {
            builder.Append(ns.ToDisplayString(SymbolDisplayFormat.FullyQualifiedFormat.WithGlobalNamespaceStyle(SymbolDisplayGlobalNamespaceStyle.Omitted)))
                .Append('.');
        }

        builder.Append(type.MetadataName);
        return builder.ToString();
    }

    public static string Literal(string value) => Microsoft.CodeAnalysis.CSharp.SymbolDisplay.FormatLiteral(value, quote: true);

    public static string Invariant(int value) => value.ToString(CultureInfo.InvariantCulture);
}
