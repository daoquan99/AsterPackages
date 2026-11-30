using System.Globalization;
using System.Reflection;
using System.Text;

namespace Aster.Mapping.SourceGenerator.Tests;

/// <summary>
/// B9 differential tests (tech-design-p6-p9 §R1.8, test-plan-p6-p9 §R1): generator and runtime agree on the allowed
/// conversion set and on values/exceptions for the full primitive × primitive matrix with Nullable on both sides,
/// enum aliases, and ASCII-only case-insensitive name matching.
/// </summary>
public sealed class DifferentialTests
{
    private static readonly (string Name, Type? Clr)[] Primitives =
    [
        ("bool", typeof(bool)), ("char", typeof(char)), ("sbyte", typeof(sbyte)), ("byte", typeof(byte)),
        ("short", typeof(short)), ("ushort", typeof(ushort)), ("int", typeof(int)), ("uint", typeof(uint)),
        ("long", typeof(long)), ("ulong", typeof(ulong)), ("float", typeof(float)), ("double", typeof(double)),
        ("decimal", typeof(decimal)), ("nint", typeof(nint)), ("nuint", typeof(nuint)), ("string", typeof(string)),
        ("EA", null), ("EB", null),
    ];

    private const string MatrixPrelude = """
        using Aster.Mapping;

        namespace Diff
        {
            public enum EA { X, Y, Z }
            public enum EB { X, Y, Z, W }
            public sealed class Src<T> { public T V { get; set; } = default!; }
            public sealed class Dst<T> { public T V { get; set; } = default!; }

            [GenerateMappings]
            public static partial class M
            {

        """;

    [Fact]
    public void Differential_PrimitiveMatrix_AllowedSetAndValuesEqual()
    {
        // Variants: T and T? (string? is the same CLR type as string, so string has a single variant).
        var variants = Primitives
            .SelectMany(p => p.Name == "string" ? new[] { (p.Name, Nullable: false) } : new[] { (p.Name, Nullable: false), (p.Name, Nullable: true) })
            .ToList();
        var pairs = (from s in variants from d in variants select (Source: s, Destination: d)).ToList();
        Assert.Equal(1225, pairs.Count); // 17 non-string types x {T, T?} + string = 35 variants; 35 x 35 pairs.

        static string CSharp((string Name, bool Nullable) v) => v.Nullable ? v.Name + "?" : v.Name;

        string Build(IEnumerable<int> indices)
        {
            var sb = new StringBuilder(MatrixPrelude);
            foreach (var i in indices)
            {
                sb.Append(CultureInfo.InvariantCulture, $"        public static partial Dst<{CSharp(pairs[i].Destination)}> M{i}(Src<{CSharp(pairs[i].Source)}> source);\n");
            }

            return sb.Append("    }\n}\n").ToString();
        }

        // Pass 1: which pairs does the generator reject, and with which ids?
        var allSource = Build(Enumerable.Range(0, pairs.Count));
        var first = GeneratorHarness.Run(allSource);
        var generatorErrors = new Dictionary<int, HashSet<string>>();
        foreach (var diagnostic in first.GeneratorDiagnostics)
        {
            var name = DifferentialHarness.MethodNameAt(allSource, diagnostic);
            Assert.NotNull(name);
            var index = int.Parse(name![1..], CultureInfo.InvariantCulture);
            (generatorErrors.TryGetValue(index, out var set) ? set : generatorErrors[index] = []).Add(diagnostic.Id);
        }

        Assert.All(generatorErrors.Values.SelectMany(v => v), id => Assert.Contains(id, new[] { "ASTER2002", "ASTER2007" }));

        // Pass 2: compile only the accepted pairs and load them.
        var valid = Enumerable.Range(0, pairs.Count).Where(i => !generatorErrors.ContainsKey(i)).ToList();
        var assembly = DifferentialHarness.CompileClean(Build(valid));
        var mappings = assembly.GetType("Diff.M")!;
        var srcDef = assembly.GetType("Diff.Src`1")!;
        var dstDef = assembly.GetType("Diff.Dst`1")!;

        Type Clr((string Name, bool Nullable) v)
        {
            var type = Primitives.Single(p => p.Name == v.Name).Clr ?? assembly.GetType("Diff." + v.Name)!;
            return v.Nullable ? typeof(Nullable<>).MakeGenericType(type) : type;
        }

        var checkedValues = 0;
        for (var i = 0; i < pairs.Count; i++)
        {
            var (s, d) = pairs[i];
            var sourceType = srcDef.MakeGenericType(Clr(s));
            var destType = dstDef.MakeGenericType(Clr(d));
            var context = $"{CSharp(s)} -> {CSharp(d)}";

            var (mapper, runtimeError) = DifferentialHarness.BuildRuntime([(sourceType, destType)]);
            Assert.True(
                (runtimeError is not null) == generatorErrors.ContainsKey(i),
                $"{context}: runtime BuildMapper error = {runtimeError is not null}, generator error = {generatorErrors.ContainsKey(i)} ({runtimeError?.Message})");
            if (mapper is null)
            {
                continue;
            }

            var method = mappings.GetMethod("M" + i.ToString(CultureInfo.InvariantCulture))!;
            foreach (var value in SampleValues(s, assembly))
            {
                var instance = Activator.CreateInstance(sourceType)!;
                sourceType.GetProperty("V")!.SetValue(instance, value);
                var generated = DifferentialHarness.Call(method, instance);
                var runtime = DifferentialHarness.RuntimeMap(mapper, sourceType, destType, instance);
                var valueContext = $"{context} [{value ?? "null"}]";
                generated.AssertSameAs(runtime, valueContext);
                if (generated.Error is null)
                {
                    Assert.Equal(destType.GetProperty("V")!.GetValue(runtime.Value), destType.GetProperty("V")!.GetValue(generated.Value));
                }

                checkedValues++;
            }
        }

        // Sanity: the matrix really exercised both accepted and rejected pairs.
        Assert.True(valid.Count > 100, $"valid pairs: {valid.Count}");
        Assert.True(generatorErrors.Count > 500, $"rejected pairs: {generatorErrors.Count}");
        Assert.True(checkedValues > 500, $"checked values: {checkedValues}");
    }

    private static IEnumerable<object?> SampleValues((string Name, bool Nullable) variant, Assembly assembly)
    {
        IEnumerable<object?> values = variant.Name switch
        {
            "bool" => [false, true],
            "char" => ['\0', 'a', char.MaxValue],
            "sbyte" => [sbyte.MinValue, sbyte.MaxValue, (sbyte)0, (sbyte)1, (sbyte)-1],
            "byte" => [byte.MinValue, byte.MaxValue, (byte)1],
            "short" => [short.MinValue, short.MaxValue, (short)0, (short)1, (short)-1],
            "ushort" => [ushort.MinValue, ushort.MaxValue, (ushort)1],
            "int" => [int.MinValue, int.MaxValue, 0, 1, -1],
            "uint" => [uint.MinValue, uint.MaxValue, 1u],
            "long" => [long.MinValue, long.MaxValue, 0L, 1L, -1L],
            "ulong" => [ulong.MinValue, ulong.MaxValue, 1UL],
            "float" => [float.MinValue, float.MaxValue, 0f, 1f, -1f],
            "double" => [double.MinValue, double.MaxValue, 0d, 1d, -1d],
            "decimal" => [decimal.MinValue, decimal.MaxValue, 0m, 1m, -1m],
            "nint" => [nint.MinValue, nint.MaxValue, (nint)0, (nint)1, (nint)(-1)],
            "nuint" => [nuint.MinValue, nuint.MaxValue, (nuint)1],
            "string" => [null, string.Empty, "X", "W", "x", "Q"],
            _ => EnumValues(assembly.GetType("Diff." + variant.Name)!),
        };

        return variant.Nullable ? values.Append(null) : values;
    }

    private static IEnumerable<object?> EnumValues(Type enumType) =>
        Enum.GetValues(enumType).Cast<object?>().Append(Enum.ToObject(enumType, 99));

    [Fact]
    public void EnumAlias_FirstDeclaredWins_BothPaths()
    {
        const string source = """
            using Aster.Mapping;
            namespace Alias
            {
            #pragma warning disable CA1069
                public enum Src { Second = 2, Deuxieme = 2, First = 1, Premier = 1, Zero = 0 }
            #pragma warning restore CA1069
                public enum Dst { Zero, First, Premier, Second, Deuxieme }
                public sealed class A { public Src V { get; set; } }
                public sealed class B { public Dst V { get; set; } }
                public sealed class C { public string V { get; set; } = ""; }

                [GenerateMappings]
                public static partial class M
                {
                    public static partial B ToB(A source);
                    public static partial C ToC(A source);
                }
            }
            """;
        var assembly = DifferentialHarness.CompileClean(source);
        var a = assembly.GetType("Alias.A")!;
        var b = assembly.GetType("Alias.B")!;
        var c = assembly.GetType("Alias.C")!;
        var srcEnum = assembly.GetType("Alias.Src")!;
        var (runtime, error) = DifferentialHarness.BuildRuntime([(a, b), (a, c)]);
        Assert.Null(error);
        var generated = DifferentialHarness.BuildGenerated(assembly.GetType("Alias.M")!);

        foreach (var (name, expected) in new[] { ("Deuxieme", "Second"), ("Premier", "First"), ("Second", "Second"), ("Zero", "Zero") })
        {
            var instance = Activator.CreateInstance(a)!;
            a.GetProperty("V")!.SetValue(instance, Enum.Parse(srcEnum, name));
            foreach (var (mapper, dest) in new[] { (runtime!, b), (generated, b), (runtime!, c), (generated, c) })
            {
                var outcome = DifferentialHarness.RuntimeMap(mapper, a, dest, instance);
                Assert.Null(outcome.Error);
                Assert.Equal(expected, dest.GetProperty("V")!.GetValue(outcome.Value)!.ToString());
            }
        }
    }

    [Theory]
    [InlineData("Äpfel", "äpfel")]
    [InlineData("ıd", "ID")]
    [InlineData("İtem", "item")]
    [InlineData("Straße", "STRASSE")]
    [InlineData("ﬁle", "File")]
    public void NameMatch_NonAscii_ExactOnly_BothPaths(string sourceName, string destName)
    {
        var source = $$"""
            using Aster.Mapping;
            namespace Names
            {
                public sealed class A { public string {{sourceName}} { get; set; } = ""; }
                public sealed class B { public string {{destName}} { get; set; } = ""; }
                [GenerateMappings]
                public static partial class M { public static partial B ToB(A source); }
            }
            """;
        var result = GeneratorHarness.Run(source);
        var diagnostic = Assert.Single(result.GeneratorDiagnostics);
        Assert.Equal("ASTER2001", diagnostic.Id);
        Assert.Contains($"'{destName}'", diagnostic.GetMessage(CultureInfo.InvariantCulture), StringComparison.Ordinal);

        // Runtime on the same shapes (generated partial left unimplemented, so compile the types without the class).
        var typesOnly = DifferentialHarness.CompileClean(source.Replace("[GenerateMappings]", string.Empty, StringComparison.Ordinal)
            .Replace("public static partial B ToB(A source);", string.Empty, StringComparison.Ordinal));
        var (_, error) = DifferentialHarness.BuildRuntime([(typesOnly.GetType("Names.A")!, typesOnly.GetType("Names.B")!)]);
        var configError = Assert.IsType<MappingConfigurationException>(error);
        Assert.Contains(configError.Errors, e => e.Contains($"destination member '{destName}' is not mapped", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData("customerName", "CustomerName")]
    [InlineData("ORDERID", "OrderId")]
    [InlineData("Straße", "STRAßE")]
    public void NameMatch_AsciiCaseInsensitive_BothPaths(string sourceName, string destName)
    {
        var source = $$"""
            using Aster.Mapping;
            namespace Names
            {
                public sealed class A { public string {{sourceName}} { get; set; } = ""; }
                public sealed class B { public string {{destName}} { get; set; } = ""; }
                public sealed class C { public C(string {{destName.ToLowerInvariant()}}) { Value = {{destName.ToLowerInvariant()}}; } public string Value { get; } }
                [GenerateMappings]
                public static partial class M
                {
                    public static partial B ToB(A source);
                    public static partial C ToC(A source);
                }
            }
            """;
        var assembly = DifferentialHarness.CompileClean(source);
        var a = assembly.GetType("Names.A")!;
        var instance = Activator.CreateInstance(a)!;
        a.GetProperty(sourceName)!.SetValue(instance, "value");
        var (runtime, error) = DifferentialHarness.BuildRuntime([(a, assembly.GetType("Names.B")!), (a, assembly.GetType("Names.C")!)]);
        Assert.Null(error);
        var generated = DifferentialHarness.BuildGenerated(assembly.GetType("Names.M")!);

        foreach (var mapper in new[] { runtime!, generated })
        {
            var b = DifferentialHarness.RuntimeMap(mapper, a, assembly.GetType("Names.B")!, instance);
            Assert.Equal("value", assembly.GetType("Names.B")!.GetProperty(destName)!.GetValue(b.Value));
            var c = DifferentialHarness.RuntimeMap(mapper, a, assembly.GetType("Names.C")!, instance);
            Assert.Equal("value", assembly.GetType("Names.C")!.GetProperty("Value")!.GetValue(c.Value));
        }
    }

    [Fact]
    public void GeneratedFingerprint_EqualsRuntime_ForNestedGenericNullableShapes()
    {
        const string source = """
            using System.Collections.Generic;
            using Aster.Mapping;
            namespace Shapes
            {
                public class Base { public virtual int Id { get; set; } public string Hidden { get; set; } = ""; }
                public sealed class Derived : Base
                {
                    public override int Id { get; set; }
                    public new int Hidden { get; set; }
                    public string Label { get; set; } = "";
                    public (int A, string B) Tuple { get; set; }
                    public List<int?> Numbers { get; set; } = new();
                    public Outer.Inner? Nested { get; set; }
                    public Outer.Generic<long>.Leaf? GenericLeaf { get; set; }
                    public int[][] Jagged { get; set; } = new int[0][];
                    public int[,] Rect => new int[0, 0];
                    public nint Native { get; set; }
                    public Dictionary<string, List<int?>> Lookup => new();
                }
                public sealed record Target(int Id, string? Name = null, decimal Amount = 1.5m)
                {
                    public required string Code { get; init; }
                    public Outer.Inner? Nested { get; set; }
                }
                public struct ValuePoint { public ValuePoint(int x) { X = x; } public int X { get; set; } }
                public struct ValuePoint2 { public int X { get; set; } }
                public static class Outer
                {
                    public sealed class Inner { public int V { get; set; } }
                    public sealed class Generic<T> { public sealed class Leaf { public T? V { get; set; } } }
                }

                [GenerateMappings]
                public static partial class M
                {
                    public static partial Derived Copy(Derived source);
                    [MapMember(nameof(Derived.Label), nameof(Target.Code))]
                    public static partial Target ToTarget(Derived source);
                    public static partial Outer.Inner Copy(Outer.Inner source);
                    public static partial ValuePoint2 ToPoint(ValuePoint source);
                }
            }
            """;

        // Exact comparison: BuildMapper rejects any generated map whose compile-time fingerprint differs from reflection.
        var assembly = DifferentialHarness.CompileClean(source);
        var mapper = DifferentialHarness.BuildGenerated(assembly.GetType("Shapes.M")!);
        var derived = assembly.GetType("Shapes.Derived")!;
        var instance = Activator.CreateInstance(derived)!;
        derived.GetProperty("Label")!.SetValue(instance, "L1");
        var target = DifferentialHarness.RuntimeMap(mapper, derived, assembly.GetType("Shapes.Target")!, instance);
        Assert.Null(target.Error);
        Assert.Equal("L1", target.Value!.GetType().GetProperty("Code")!.GetValue(target.Value));
        Assert.Equal(1.5m, target.Value.GetType().GetProperty("Amount")!.GetValue(target.Value));

        foreach (var (s, d) in new[] { ("Shapes.Derived", "Shapes.Derived"), ("Shapes.Derived", "Shapes.Target"), ("Shapes.Outer+Inner", "Shapes.Outer+Inner"), ("Shapes.ValuePoint", "Shapes.ValuePoint2") })
        {
            var fingerprint = GeneratedMappingSupport.ComputeFingerprint(assembly.GetType(s)!, assembly.GetType(d)!);
            Assert.StartsWith("v2|", fingerprint, StringComparison.Ordinal);
        }
    }
}
