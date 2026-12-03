using System.Globalization;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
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
        var builder = new StringBuilder(256).Append(Version).Append('|');
        HashSet<Type>? enums = null;
        StringBuilder? scratch = null;

        Describe(builder, source, ref enums, ref scratch);
        builder.Append('|');
        Describe(builder, destination, ref enums, ref scratch);
        builder.Append("|{");

        if (enums is { Count: > 0 })
        {
            if (enums.Count == 1)
            {
                foreach (var enumType in enums)
                {
                    AppendEnum(builder, enumType);
                }
            }
            else
            {
                var enumStrings = new string[enums.Count];
                var index = 0;
                scratch ??= new StringBuilder(64);
                foreach (var enumType in enums)
                {
                    scratch.Clear();
                    AppendEnum(scratch, enumType);
                    enumStrings[index++] = scratch.ToString();
                }

                Array.Sort(enumStrings, StringComparer.Ordinal);
                for (var i = 0; i < enumStrings.Length; i++)
                {
                    if (i > 0)
                    {
                        builder.Append(';');
                    }

                    builder.Append(enumStrings[i]);
                }
            }
        }

        builder.Append('}');
        return builder.ToString();
    }

    private static void Describe(
        StringBuilder builder,
        Type type,
        ref HashSet<Type>? enums,
        ref StringBuilder? scratch)
    {
        CollectEnums(type, ref enums);
        builder.Append(TypeNameFormatter.Format(type)).Append('{');

        AppendProperties(builder, type, ref enums, ref scratch);

        builder.Append("}{");

        if (!type.IsInterface)
        {
            var ctors = type.GetConstructors(BindingFlags.Public | BindingFlags.Instance);
            if (ctors.Length == 1)
            {
                AppendConstructor(builder, ctors[0], ref enums);
            }
            else if (ctors.Length > 1)
            {
                var ctorStrings = new string[ctors.Length];
                scratch ??= new StringBuilder(64);
                for (var i = 0; i < ctors.Length; i++)
                {
                    scratch.Clear();
                    AppendConstructor(scratch, ctors[i], ref enums);
                    ctorStrings[i] = scratch.ToString();
                }

                Array.Sort(ctorStrings, StringComparer.Ordinal);
                for (var i = 0; i < ctorStrings.Length; i++)
                {
                    if (i > 0)
                    {
                        builder.Append(';');
                    }

                    builder.Append(ctorStrings[i]);
                }
            }
        }

        builder.Append('}');
    }

    private static void AppendProperties(
        StringBuilder builder,
        Type type,
        ref HashSet<Type>? enums,
        ref StringBuilder? scratch)
    {
        if (!type.IsInterface)
        {
            var rawProps = type.GetProperties(BindingFlags.Public | BindingFlags.Instance);
            if (rawProps.Length == 0)
            {
                return;
            }

            if (rawProps.Length == 1)
            {
                var prop = rawProps[0];
                if (prop.GetIndexParameters().Length == 0)
                {
                    CollectEnums(prop.PropertyType, ref enums);
                    AppendProperty(builder, prop);
                }

                return;
            }

            var byName = new Dictionary<string, PropertyInfo>(rawProps.Length, StringComparer.Ordinal);
            for (var i = 0; i < rawProps.Length; i++)
            {
                var prop = rawProps[i];
                if (prop.GetIndexParameters().Length != 0)
                {
                    continue;
                }

                ref var slot = ref CollectionsMarshal.GetValueRefOrAddDefault(byName, prop.Name, out var exists);
                if (!exists || IsMoreDerived(prop, slot!))
                {
                    slot = prop;
                }
            }

            WriteSortedProperties(builder, byName, ref enums, ref scratch);
            return;
        }

        var seenTypes = new HashSet<Type>();
        var queue = new Queue<Type>();
        var seenMembers = new HashSet<(Type DeclaringType, string Name)>();
        var ifaceProps = new Dictionary<string, PropertyInfo>(StringComparer.Ordinal);

        seenTypes.Add(type);
        queue.Enqueue(type);

        while (queue.Count > 0)
        {
            var current = queue.Dequeue();
            var declared = current.GetProperties(BindingFlags.Public | BindingFlags.Instance | BindingFlags.DeclaredOnly);
            for (var i = 0; i < declared.Length; i++)
            {
                var prop = declared[i];
                if (prop.GetIndexParameters().Length != 0)
                {
                    continue;
                }

                var declaringType = prop.DeclaringType ?? current;
                if (seenMembers.Add((declaringType, prop.Name)))
                {
                    ref var slot = ref CollectionsMarshal.GetValueRefOrAddDefault(ifaceProps, prop.Name, out var exists);
                    if (!exists || IsMoreDerived(prop, slot!))
                    {
                        slot = prop;
                    }
                }
            }

            var parents = current.GetInterfaces();
            for (var i = 0; i < parents.Length; i++)
            {
                var parent = parents[i];
                if (seenTypes.Add(parent))
                {
                    queue.Enqueue(parent);
                }
            }
        }

        WriteSortedProperties(builder, ifaceProps, ref enums, ref scratch);
    }

    private static void WriteSortedProperties(
        StringBuilder builder,
        Dictionary<string, PropertyInfo> byName,
        ref HashSet<Type>? enums,
        ref StringBuilder? scratch)
    {
        if (byName.Count == 0)
        {
            return;
        }

        if (byName.Count == 1)
        {
            foreach (var property in byName.Values)
            {
                CollectEnums(property.PropertyType, ref enums);
                AppendProperty(builder, property);
            }

            return;
        }

        var propStrings = new string[byName.Count];
        var index = 0;
        scratch ??= new StringBuilder(64);
        foreach (var property in byName.Values)
        {
            CollectEnums(property.PropertyType, ref enums);
            scratch.Clear();
            AppendProperty(scratch, property);
            propStrings[index++] = scratch.ToString();
        }

        Array.Sort(propStrings, StringComparer.Ordinal);
        for (var i = 0; i < propStrings.Length; i++)
        {
            if (i > 0)
            {
                builder.Append(';');
            }

            builder.Append(propStrings[i]);
        }
    }

    private static bool IsMoreDerived(PropertyInfo candidate, PropertyInfo best)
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

    private static void CollectEnums(Type type, ref HashSet<Type>? enums)
    {
        if (type.IsByRef || type.IsPointer)
        {
            type = type.GetElementType()!;
        }

        if (type.IsArray)
        {
            CollectEnums(type.GetElementType()!, ref enums);
            return;
        }

        if (type.IsEnum)
        {
            (enums ??= []).Add(type);
            return;
        }

        if (type.IsGenericType)
        {
            var arguments = type.GetGenericArguments();
            for (var i = 0; i < arguments.Length; i++)
            {
                CollectEnums(arguments[i], ref enums);
            }
        }
    }

    private static void AppendEnum(StringBuilder builder, Type enumType)
    {
        builder.Append(TypeNameFormatter.Format(enumType));
        if (enumType.IsDefined(typeof(FlagsAttribute), false))
        {
            builder.Append("[F]");
        }

        builder.Append('=');
        var fields = GetEnumFieldsInMetadataOrder(enumType);
        for (var i = 0; i < fields.Length; i++)
        {
            if (i > 0)
            {
                builder.Append(',');
            }

            var field = fields[i];
            builder.Append(field.Name)
                .Append(':')
                .Append(Convert.ToString(field.GetRawConstantValue(), CultureInfo.InvariantCulture));
        }
    }

    private static FieldInfo[] GetEnumFieldsInMetadataOrder(Type enumType)
    {
        var fields = enumType.GetFields(BindingFlags.Public | BindingFlags.Static);
        if (fields.Length > 1)
        {
            Array.Sort(fields, static (a, b) => a.MetadataToken.CompareTo(b.MetadataToken));
        }

        return fields;
    }

    private static void AppendProperty(StringBuilder builder, PropertyInfo property)
    {
        builder.Append(property.Name)
            .Append(':')
            .Append(TypeNameFormatter.Format(property.PropertyType))
            .Append(':');

        if (property.GetMethod is { IsPublic: true })
        {
            builder.Append('r');
        }

        var setMethod = property.SetMethod;
        if (setMethod is { IsPublic: true })
        {
            builder.Append('w');
            if (IsInitOnly(setMethod))
            {
                builder.Append('i');
            }
        }

        if (property.IsDefined(typeof(RequiredMemberAttribute), inherit: false))
        {
            builder.Append('q');
        }
    }

    private static bool IsInitOnly(MethodInfo setMethod)
    {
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

    private static void AppendConstructor(StringBuilder builder, ConstructorInfo ctor, ref HashSet<Type>? enums)
    {
        builder.Append('(');
        var parameters = ctor.GetParameters();
        for (var i = 0; i < parameters.Length; i++)
        {
            if (i > 0)
            {
                builder.Append(',');
            }

            var parameter = parameters[i];
            CollectEnums(parameter.ParameterType, ref enums);
            builder.Append(TypeNameFormatter.Format(parameter.ParameterType));
            if (parameter.HasDefaultValue)
            {
                builder.Append('=');
            }
        }

        builder.Append(')');
    }
}
