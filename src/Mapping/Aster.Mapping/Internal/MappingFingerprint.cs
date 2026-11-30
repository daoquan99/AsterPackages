using System.Reflection;
using System.Text;

namespace Aster.Mapping.Internal;

/// <summary>
/// Structural shape fingerprint shared with <c>Aster.Mapping.SourceGenerator</c> (tech-design-p6-p9 §R1.8, NIT15).
/// </summary>
/// <remarks>
/// Format (must stay byte-identical with the generator's <c>Fingerprint</c> implementation):
/// <c>v1|Describe(source)|Describe(destination)</c> where
/// <c>Describe(T) = Format(T) "{" props "}" "{" ctors "}"</c>;
/// props are the public instance non-indexer properties (most derived per name), each
/// <c>Name ":" Format(PropertyType) ":" flags</c> with flags drawn from <c>r</c> (public getter), <c>w</c> (public setter),
/// <c>i</c> (init-only) and <c>q</c> (required), sorted ordinally and joined by <c>;</c>;
/// ctors are the public instance constructors, each <c>"(" Format(ParameterType)["="] , ... ")"</c>
/// (<c>=</c> marks a parameter with a default value), sorted ordinally and joined by <c>;</c>.
/// Every public constructor is included (not only the selected one) so any constructor change marks the map stale.
/// </remarks>
internal static class MappingFingerprint
{
    public static string Compute(Type source, Type destination)
    {
        var builder = new StringBuilder("v1|");
        Describe(builder, source);
        builder.Append('|');
        Describe(builder, destination);
        return builder.ToString();
    }

    private static void Describe(StringBuilder builder, Type type)
    {
        builder.Append(TypeNameFormatter.Format(type)).Append('{');

        var props = MappingPlanner.CollectPublicProperties(type)
            .GroupBy(p => p.Name, StringComparer.Ordinal)
            .Select(MappingPlanner.SelectMostDerived)
            .Select(DescribeProperty)
            .OrderBy(s => s, StringComparer.Ordinal);
        builder.AppendJoin(';', props);

        builder.Append("}{");

        var ctors = type.IsInterface
            ? []
            : type.GetConstructors(BindingFlags.Public | BindingFlags.Instance)
                .Select(DescribeConstructor)
                .OrderBy(s => s, StringComparer.Ordinal)
                .ToArray();
        builder.AppendJoin(';', ctors);

        builder.Append('}');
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
