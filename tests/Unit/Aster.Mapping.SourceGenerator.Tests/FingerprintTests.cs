using System.Text.RegularExpressions;

namespace Aster.Mapping.SourceGenerator.Tests;

/// <summary>
/// Fingerprint v2 (security NIT-1): enums reachable from mapped members are part of the fingerprint, with names and
/// underlying values, and the generator computes byte-identical fingerprints to the runtime.
/// </summary>
public sealed partial class FingerprintTests
{
    private const string Template = """
        using System.Collections.Generic;
        using Aster.Mapping;
        namespace Fp
        {
            public enum Kind { First = __FIRST__, Second = __SECOND__ }
            public enum Other : byte { A = 1, B = 2 }
            [System.Flags] public enum Bits : long { None = 0, Big = 1L << 40 }
            public static class Outer
            {
                public sealed class Generic<T> { public sealed class Leaf { public T? V { get; set; } } }
            }
            public sealed class Child { public Other O { get; set; } }
            public sealed class ChildDto { public string O { get; set; } = ""; }
            public sealed class Src
            {
                public Kind K { get; set; }
                public Kind? MaybeK { get; set; }
                public List<Kind?> Ks { get; set; } = new();
                public Dictionary<string, Bits[]> Lookup => new();
                public Outer.Generic<Kind>.Leaf? Leaf { get; set; }
                public Child? Child { get; set; }
            }
            public sealed class Dst
            {
                public string K { get; set; } = "";
                public Kind? MaybeK { get; set; }
                public IReadOnlyList<string?> Ks { get; set; } = new List<string?>();
                public Outer.Generic<Kind>.Leaf? Leaf { get; set; }
                public ChildDto? Child { get; set; }
            }
            [GenerateMappings]
            public static partial class M
            {
                public static partial Dst ToDst(Src source);
                public static partial ChildDto ToChild(Child source);
            }
        }
        """;

    private static string Source(int first, int second) =>
        Template.Replace("__FIRST__", first.ToString(System.Globalization.CultureInfo.InvariantCulture), StringComparison.Ordinal)
            .Replace("__SECOND__", second.ToString(System.Globalization.CultureInfo.InvariantCulture), StringComparison.Ordinal);

    [GeneratedRegex("\"(v2[|][^\"]*)\"")]
    private static partial Regex FingerprintLiteral();

    private static (List<string> Generated, List<string> Runtime) Fingerprints(string source)
    {
        var result = GeneratorHarness.Run(source);
        Assert.Empty(result.GeneratorDiagnostics);
        Assert.Empty(result.CompilationProblems());
        var generated = FingerprintLiteral().Matches(result.GeneratedSource()).Select(m => m.Groups[1].Value).ToList();

        var assembly = result.Emit();
        var runtime = new List<string>
        {
            GeneratedMappingSupport.ComputeFingerprint(assembly.GetType("Fp.Src")!, assembly.GetType("Fp.Dst")!),
            GeneratedMappingSupport.ComputeFingerprint(assembly.GetType("Fp.Child")!, assembly.GetType("Fp.ChildDto")!),
        };

        // BuildMapper also rejects any mismatch (stale check), so this is a second, end-to-end parity check.
        Assert.NotNull(DifferentialHarness.BuildGenerated(assembly.GetType("Fp.M")!));
        return (generated, runtime);
    }

    [Fact]
    public void Fingerprint_GeneratorEqualsRuntime_ForNestedGenericNullableEnumShapes()
    {
        var (generated, runtime) = Fingerprints(Source(0, 1));
        Assert.Equal(runtime, generated);
        Assert.EndsWith("|{Fp.Bits[F]=None:0,Big:1099511627776;Fp.Kind=First:0,Second:1}", generated[0], StringComparison.Ordinal);
        Assert.EndsWith("|{Fp.Other=A:1,B:2}", generated[1], StringComparison.Ordinal);
    }

    [Fact]
    public void Fingerprint_Differs_WhenEnumMemberValueChanges()
    {
        var before = Fingerprints(Source(0, 1));
        var after = Fingerprints(Source(0, 5));
        Assert.Equal(after.Runtime, after.Generated);

        // A generated map compiled against the old enum is stale against the renumbered enum.
        Assert.NotEqual(before.Generated[0], after.Runtime[0]);
        Assert.Contains("Second:1", before.Generated[0], StringComparison.Ordinal);
        Assert.Contains("Second:5", after.Runtime[0], StringComparison.Ordinal);

        // The unrelated pair (no Kind reachable) is unaffected.
        Assert.Equal(before.Generated[1], after.Runtime[1]);
    }

    [Fact]
    public void Fingerprint_GeneratorEqualsRuntime_WideModelCatalog()
    {
        const string wideSource = """
            using System;
            using System.Collections.Generic;
            using System.Diagnostics.CodeAnalysis;
            using Aster.Mapping;

            namespace FpWide
            {
                public enum AliasMode { First = 1, Alias = 1, Second = 2 }
                [Flags] public enum Perms : uint { None = 0, Read = 1, Write = 2 }

                public interface IBaseA { int Id { get; } string Shared { get; } }
                public interface IBaseB { string Shared { get; } DateTime Created { get; } }
                public interface IDerived : IBaseA, IBaseB
                {
                    new string Shared { get; set; }
                    AliasMode Mode { get; }
                }

                public class BaseModel
                {
                    public int Id { get; set; }
                    public string Shadowed { get; set; } = "";
                    public string this[int i] => i.ToString();
                }

                public sealed class DerivedSource : BaseModel
                {
                    public new int Shadowed { get; set; }
                    public Perms? Flags { get; set; }
                    public AliasMode[] Modes { get; set; } = Array.Empty<AliasMode>();
                    public (AliasMode Mode, Perms Perm) Pair { get; set; }
                    public DerivedSource() { }
                    public DerivedSource(int id, AliasMode mode = AliasMode.First) { Id = id; }
                }

                public sealed class InterfaceDest
                {
                    public required string Shared { get; init; }
                    public int Id { get; init; }
                    public DateTime Created { get; set; }
                    public string Mode { get; set; } = "";
                }

                public sealed class DerivedDest
                {
                    public int Id { get; init; }
                    public int Shadowed { get; set; }
                    public Perms? Flags { get; set; }
                    public IReadOnlyList<string> Modes { get; set; } = Array.Empty<string>();
                    public (AliasMode Mode, Perms Perm) Pair { get; set; }
                    public DerivedDest() { }
                    [SetsRequiredMembers]
                    public DerivedDest(int id) { Id = id; }
                }

                [GenerateMappings]
                public static partial class M
                {
                    public static partial InterfaceDest FromInterface(IDerived source);
                    public static partial DerivedDest FromDerived(DerivedSource source);
                }
            }
            """;

        var result = GeneratorHarness.Run(wideSource);
        Assert.Empty(result.GeneratorDiagnostics);
        Assert.Empty(result.CompilationProblems());
        var generated = FingerprintLiteral().Matches(result.GeneratedSource()).Select(m => m.Groups[1].Value).ToList();
        Assert.Equal(2, generated.Count);

        var assembly = result.Emit();
        var runtime = new List<string>
        {
            GeneratedMappingSupport.ComputeFingerprint(assembly.GetType("FpWide.IDerived")!, assembly.GetType("FpWide.InterfaceDest")!),
            GeneratedMappingSupport.ComputeFingerprint(assembly.GetType("FpWide.DerivedSource")!, assembly.GetType("FpWide.DerivedDest")!),
        };

        Assert.Equal(runtime, generated);
        Assert.NotNull(DifferentialHarness.BuildGenerated(assembly.GetType("FpWide.M")!));
    }
}
