namespace Aster.Mapping.Internal;

internal static class TypeNameFormatter
{
    public static string Format(Type type)
    {
        if (type.IsArray)
        {
            return $"{Format(type.GetElementType()!)}[{new string(',', type.GetArrayRank() - 1)}]";
        }

        if (!type.IsGenericType)
        {
            return type.FullName ?? type.Name;
        }

        var nullableUnderlying = Nullable.GetUnderlyingType(type);
        if (nullableUnderlying is not null)
        {
            return $"{Format(nullableUnderlying)}?";
        }

        var defName = type.GetGenericTypeDefinition().FullName ?? type.Name;
        var tickIndex = defName.IndexOf('`', StringComparison.Ordinal);
        if (tickIndex >= 0)
        {
            defName = defName[..tickIndex];
        }

        var args = string.Join(", ", type.GetGenericArguments().Select(Format));
        return $"{defName}<{args}>";
    }
}
