using System.Collections.Frozen;
using System.Diagnostics.CodeAnalysis;

namespace Aster.Mapping.Internal;

internal static class MappingRuntimeHelpers
{
    [DoesNotReturn]
    public static void ThrowDepthExceeded(int maxDepth, string sourceName, string destinationName) =>
        throw new MappingException(
            $"Maximum mapping depth ({maxDepth}) exceeded while mapping from '{sourceName}' to '{destinationName}'.");

    [DoesNotReturn]
    public static T ThrowNullToNonNullable<T>(string destinationName) =>
        throw new MappingException($"Cannot map null value to non-nullable type '{destinationName}'.");

    [DoesNotReturn]
    public static T ThrowCtorOnlyIntoExisting<T>(string sourceName, string destinationName) =>
        throw new MappingException(
            $"Cannot map from '{sourceName}' into an existing instance of '{destinationName}' because the mapping contains constructor-only members.");

    public static TEnum MapStringToEnum<TEnum>(string? value, FrozenDictionary<string, TEnum> lookup, string enumTypeName)
        where TEnum : struct, Enum
    {
        if (value is not null && lookup.TryGetValue(value, out var mapped))
        {
            return mapped;
        }

        throw new MappingException($"Cannot map string value to enum '{enumTypeName}'.");
    }

    public static TDestEnum MapEnumByName<TSourceEnum, TDestEnum>(
        TSourceEnum value,
        FrozenDictionary<TSourceEnum, TDestEnum> lookup,
        string sourceEnumTypeName)
        where TSourceEnum : struct, Enum
        where TDestEnum : struct, Enum
    {
        if (lookup.TryGetValue(value, out var mapped))
        {
            return mapped;
        }

        throw new MappingException($"Undefined enum value for source enum '{sourceEnumTypeName}'.");
    }

    public static TDestElem[]? MapToArray<TSourceElem, TDestElem>(
        IEnumerable<TSourceElem>? source,
        Func<TSourceElem, int, TDestElem> elementMapper,
        int depth,
        int maxDepth,
        bool incrementDepth,
        string sourceName,
        string destinationName)
    {
        if (source is null)
        {
            return null;
        }

        var nextDepth = incrementDepth ? depth + 1 : depth;
        if (nextDepth > maxDepth)
        {
            ThrowDepthExceeded(maxDepth, sourceName, destinationName);
        }

        if (source is TSourceElem[] srcArray)
        {
            var result = new TDestElem[srcArray.Length];
            for (var i = 0; i < srcArray.Length; i++)
            {
                result[i] = elementMapper(srcArray[i], nextDepth);
            }

            return result;
        }

        if (source is List<TSourceElem> srcList)
        {
            var result = new TDestElem[srcList.Count];
            for (var i = 0; i < srcList.Count; i++)
            {
                result[i] = elementMapper(srcList[i], nextDepth);
            }

            return result;
        }

        if (source is ICollection<TSourceElem> col)
        {
            var result = new TDestElem[col.Count];
            var index = 0;
            foreach (var item in col)
            {
                result[index++] = elementMapper(item, nextDepth);
            }

            return result;
        }

        if (source is IReadOnlyCollection<TSourceElem> roCol)
        {
            var result = new TDestElem[roCol.Count];
            var index = 0;
            foreach (var item in roCol)
            {
                result[index++] = elementMapper(item, nextDepth);
            }

            return result;
        }

        var buffer = new List<TDestElem>();
        foreach (var item in source)
        {
            buffer.Add(elementMapper(item, nextDepth));
        }

        return buffer.ToArray();
    }

    public static List<TDestElem>? MapToList<TSourceElem, TDestElem>(
        IEnumerable<TSourceElem>? source,
        Func<TSourceElem, int, TDestElem> elementMapper,
        int depth,
        int maxDepth,
        bool incrementDepth,
        string sourceName,
        string destinationName)
    {
        if (source is null)
        {
            return null;
        }

        var nextDepth = incrementDepth ? depth + 1 : depth;
        if (nextDepth > maxDepth)
        {
            ThrowDepthExceeded(maxDepth, sourceName, destinationName);
        }

        if (source is TSourceElem[] srcArray)
        {
            var result = new List<TDestElem>(srcArray.Length);
            for (var i = 0; i < srcArray.Length; i++)
            {
                result.Add(elementMapper(srcArray[i], nextDepth));
            }

            return result;
        }

        if (source is List<TSourceElem> srcList)
        {
            var result = new List<TDestElem>(srcList.Count);
            for (var i = 0; i < srcList.Count; i++)
            {
                result.Add(elementMapper(srcList[i], nextDepth));
            }

            return result;
        }

        if (source is ICollection<TSourceElem> col)
        {
            var result = new List<TDestElem>(col.Count);
            foreach (var item in col)
            {
                result.Add(elementMapper(item, nextDepth));
            }

            return result;
        }

        if (source is IReadOnlyCollection<TSourceElem> roCol)
        {
            var result = new List<TDestElem>(roCol.Count);
            foreach (var item in roCol)
            {
                result.Add(elementMapper(item, nextDepth));
            }

            return result;
        }

        var buffer = new List<TDestElem>();
        foreach (var item in source)
        {
            buffer.Add(elementMapper(item, nextDepth));
        }

        return buffer;
    }
}
