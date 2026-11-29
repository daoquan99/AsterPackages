using System.Collections.Frozen;

namespace Aster.Mapping.Internal;

internal static class NumericConversionRules
{
    // Exact lossless numeric widening allow-list per docs/specs/aster/tech-design.md §8.2.
    private static readonly FrozenSet<MapKey> Allowed = new HashSet<MapKey>
    {
        // sbyte -> short, int, long, float, double, decimal
        new(typeof(sbyte), typeof(short)),
        new(typeof(sbyte), typeof(int)),
        new(typeof(sbyte), typeof(long)),
        new(typeof(sbyte), typeof(float)),
        new(typeof(sbyte), typeof(double)),
        new(typeof(sbyte), typeof(decimal)),

        // byte -> short, ushort, int, uint, long, ulong, float, double, decimal
        new(typeof(byte), typeof(short)),
        new(typeof(byte), typeof(ushort)),
        new(typeof(byte), typeof(int)),
        new(typeof(byte), typeof(uint)),
        new(typeof(byte), typeof(long)),
        new(typeof(byte), typeof(ulong)),
        new(typeof(byte), typeof(float)),
        new(typeof(byte), typeof(double)),
        new(typeof(byte), typeof(decimal)),

        // short -> int, long, float, double, decimal
        new(typeof(short), typeof(int)),
        new(typeof(short), typeof(long)),
        new(typeof(short), typeof(float)),
        new(typeof(short), typeof(double)),
        new(typeof(short), typeof(decimal)),

        // ushort -> int, uint, long, ulong, float, double, decimal
        new(typeof(ushort), typeof(int)),
        new(typeof(ushort), typeof(uint)),
        new(typeof(ushort), typeof(long)),
        new(typeof(ushort), typeof(ulong)),
        new(typeof(ushort), typeof(float)),
        new(typeof(ushort), typeof(double)),
        new(typeof(ushort), typeof(decimal)),

        // int -> long, double, decimal
        new(typeof(int), typeof(long)),
        new(typeof(int), typeof(double)),
        new(typeof(int), typeof(decimal)),

        // uint -> long, ulong, double, decimal
        new(typeof(uint), typeof(long)),
        new(typeof(uint), typeof(ulong)),
        new(typeof(uint), typeof(double)),
        new(typeof(uint), typeof(decimal)),

        // long -> decimal
        new(typeof(long), typeof(decimal)),

        // ulong -> decimal
        new(typeof(ulong), typeof(decimal)),

        // char -> ushort, int, uint, long, ulong, float, double, decimal
        new(typeof(char), typeof(ushort)),
        new(typeof(char), typeof(int)),
        new(typeof(char), typeof(uint)),
        new(typeof(char), typeof(long)),
        new(typeof(char), typeof(ulong)),
        new(typeof(char), typeof(float)),
        new(typeof(char), typeof(double)),
        new(typeof(char), typeof(decimal)),

        // float -> double
        new(typeof(float), typeof(double)),
    }.ToFrozenSet();

    public static bool IsAllowed(Type sourceType, Type destinationType) =>
        Allowed.Contains(new MapKey(sourceType, destinationType));
}
