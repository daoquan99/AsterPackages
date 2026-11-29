using System.Collections.Frozen;
using System.Diagnostics.CodeAnalysis;
using System.Runtime.CompilerServices;

namespace Aster.Mapping.Internal;

internal static class MappingRuntimeHelpers
{
    private const int MaxPreallocationCount = 1_000_000;

    public static void CheckDepthAndStack(int depth, int maxDepth, string sourceName, string destinationName)
    {
        if (depth > maxDepth)
        {
            ThrowDepthExceeded(maxDepth, sourceName, destinationName);
        }

        try
        {
            RuntimeHelpers.EnsureSufficientExecutionStack();
        }
        catch (InsufficientExecutionStackException)
        {
            throw new MappingException(
                $"Insufficient execution stack while mapping from '{sourceName}' to '{destinationName}'.");
        }
    }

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
            $"Cannot map from '{sourceName}' into an existing instance of '{destinationName}' because the mapping contains constructor-only or init-only members.");

    public static TEnum MapStringToEnum<TEnum>(string? value, FrozenDictionary<string, TEnum> lookup, string enumTypeName)
        where TEnum : struct, Enum
    {
        if (value is not null && lookup.TryGetValue(value, out var mapped))
        {
            return mapped;
        }

        throw new MappingException($"Cannot map string value to enum '{enumTypeName}'.");
    }

    public static string MapEnumToString<TEnum>(TEnum value, FrozenDictionary<TEnum, string> lookup, string enumTypeName)
        where TEnum : struct, Enum
    {
        if (lookup.TryGetValue(value, out var name))
        {
            return name;
        }

        throw new MappingException($"Undefined enum value for source enum '{enumTypeName}'.");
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
        if (nextDepth > 0)
        {
            CheckDepthAndStack(nextDepth, maxDepth, sourceName, destinationName);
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

        var hintedCount = TryGetSafeHintCount(source);
        if (hintedCount >= 0)
        {
            var result = new TDestElem[hintedCount];
            var index = 0;
            List<TDestElem>? overflow = null;

            foreach (var item in source)
            {
                var mapped = elementMapper(item, nextDepth);
                if (overflow is not null)
                {
                    overflow.Add(mapped);
                }
                else if (index < result.Length)
                {
                    result[index++] = mapped;
                }
                else
                {
                    overflow = new List<TDestElem>(result.Length == 0 ? 4 : result.Length * 2);
                    overflow.AddRange(result);
                    overflow.Add(mapped);
                }
            }

            if (overflow is not null)
            {
                return overflow.ToArray();
            }

            return index == result.Length ? result : result[..index];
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
        if (nextDepth > 0)
        {
            CheckDepthAndStack(nextDepth, maxDepth, sourceName, destinationName);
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

        var hintedCount = TryGetSafeHintCount(source);
        var buffer = hintedCount > 0 ? new List<TDestElem>(hintedCount) : new List<TDestElem>();
        foreach (var item in source)
        {
            buffer.Add(elementMapper(item, nextDepth));
        }

        return buffer;
    }

    private static int TryGetSafeHintCount<T>(IEnumerable<T> source)
    {
        if (source is ICollection<T> col)
        {
            var count = col.Count;
            return count is >= 0 and <= MaxPreallocationCount ? count : -1;
        }

        if (source is IReadOnlyCollection<T> roCol)
        {
            var count = roCol.Count;
            return count is >= 0 and <= MaxPreallocationCount ? count : -1;
        }

        return -1;
    }
}
