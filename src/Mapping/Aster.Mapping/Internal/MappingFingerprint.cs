using System.Globalization;
using System.Reflection;
using System.Text;

namespace Aster.Mapping.Internal;

/// <summary>
/// Structural shape fingerprint shared with <c>Aster.Mapping.SourceGenerator</c> (tech-design-p6-p9 §R1.8, NIT15).
/// </summary>
/// <remarks>
/// Format v2 (must stay byte-identical with the generator's <c>TypeShapes.Fingerprint</c>):
/// <c>v2|Describe(source)|Describe(destination)|{enums}</c> where
/// <c>Describe(T) = Format(T) "{" props "}" "{" ctors "}"</c>;
/// props are the public instance non-indexer properties (most derived per name), each
/// <c>Name ":" Format(PropertyType) ":" flags</c> with flags drawn from <c>r</c> (public getter), <c>w</c> (public setter),
/// <c>i</c> (init-only) and <c>q</c> (required), sorted ordinally and joined by <c>;</c>;
/// ctors are the public instance constructors, each <c>"(" Format(ParameterType)["="] , ... ")"</c>
/// (<c>=</c> marks a parameter with a default value), sorted ordinally and joined by <c>;</c>.
/// Every public constructor is included (not only the selected one) so any constructor change marks the map stale.
/// <c>enums</c> lists every enum type reachable from the source/destination types themselves and from the types of
/// those props and ctor parameters (through <see cref="Nullable{T}"/>, array element types and generic arguments,
/// including those of containing types), each <c>Format(E) ["[F]"] "=" Name ":" value , ...</c> with fields in
/// metadata (declaration) order and the underlying value in invariant culture, the entries sorted ordinally and
/// joined by <c>;</c>. Generated enum switches embed names and values, so a renumbered enum must mark the map stale.
/// </remarks>
internal static class MappingFingerprint
{
    public const string Version = "v2";

    public static string Compute(Type source, Type destination)
    {
        var builder = new StringBuilder(Version).Append('|');
        var enums = new HashSet<Type>();
        Describe(builder, source, enums);
        builder.Append('|');
        Describe(builder, destination, enums);
        builder.Append("|{");
        builder.AppendJoin(';', enums.Select(DescribeEnum).OrderBy(s => s, StringComparer.Ordinal));
        builder.Append('}');
        return builder.ToString();
    }

    private static void Describe(StringBuilder builder, Type type, HashSet<Type> enums)
    {
        CollectEnums(type, enums);
        builder.Append(TypeNameFormatter.Format(type)).Append('{');

        var properties = MappingPlanner.CollectPublicProperties(type)
            .GroupBy(p => p.Name, StringComparer.Ordinal)
            .Select(MappingPlanner.SelectMostDerived)
            .ToArray();
        foreach (var property in properties)
        {
            CollectEnums(property.PropertyType, enums);
        }

        builder.AppendJoin(';', properties.Select(DescribeProperty).OrderBy(s => s, StringComparer.Ordinal));

        builder.Append("}{");

        var ctors = type.IsInterface ? [] : type.GetConstructors(BindingFlags.Public | BindingFlags.Instance);
        foreach (var parameter in ctors.SelectMany(c => c.GetParameters()))
        {
            CollectEnums(parameter.ParameterType, enums);
        }

        builder.AppendJoin(';', ctors.Select(DescribeConstructor).OrderBy(s => s, StringComparer.Ordinal));

        builder.Append('}');
    }

    private static void CollectEnums(Type type, HashSet<Type> enums)
    {
        if (type.IsByRef || type.IsPointer)
        {
            type = type.GetElementType()!;
        }

        if (type.IsArray)
        {
            CollectEnums(type.GetElementType()!, enums);
            return;
        }

        if (type.IsEnum)
        {
            enums.Add(type);
            return;
        }

        if (type.IsGenericType)
        {
            foreach (var argument in type.GetGenericArguments())
            {
                CollectEnums(argument, enums);
            }
        }
    }

    private static string DescribeEnum(Type enumType)
    {
        var fields = MappingCompiler.GetEnumFieldsInMetadataOrder(enumType)
            .Select(f => f.Name + ":" + Convert.ToString(f.GetRawConstantValue(), CultureInfo.InvariantCulture));
        var flags = enumType.IsDefined(typeof(FlagsAttribute), false) ? "[F]" : string.Empty;
        return TypeNameFormatter.Format(enumType) + flags + "=" + string.Join(",", fields);
    }

    private static string DescribeProperty(PropertyInfo property)
    {
        var flags = new StringBuilder(4);
        if (property.GetMethod is { IsPublic: true })
        {
            flags.Append('r');
        }

        if (property.SetMethod is { IsPublic: true })
        {
            flags.Append('w');
            if (MappingPlanner.IsInitOnly(property))
            {
                flags.Append('i');
            }
        }

        if (MappingPlanner.IsRequired(property))
        {
            flags.Append('q');
        }

        return $"{property.Name}:{TypeNameFormatter.Format(property.PropertyType)}:{flags}";
    }

    private static string DescribeConstructor(ConstructorInfo ctor)
    {
        var parameters = ctor.GetParameters()
            .Select(p => TypeNameFormatter.Format(p.ParameterType) + (p.HasDefaultValue ? "=" : string.Empty));
        return "(" + string.Join(",", parameters) + ")";
    }
}
