using Aster.Mapping.SourceGenerator.Tests.Snapshots;
using Microsoft.CodeAnalysis.CSharp;

namespace Aster.Mapping.SourceGenerator.Tests;

/// <summary>Snapshot + compile tests (test-plan-p6-p9 §5.3, §R1 Q3).</summary>
public sealed class SnapshotTests
{
    [Fact]
    public void Snapshot_AllRules()
    {
        var result = GeneratorHarness.Run(Fixtures.AllRules);
        Assert.Empty(result.GeneratorDiagnostics);
        SnapshotAssert.Matches(nameof(Snapshot_AllRules), result.GeneratedSource());
    }

    [Theory]
    [InlineData(LanguageVersion.CSharp10)]
    [InlineData(LanguageVersion.CSharp12)]
    [InlineData(LanguageVersion.Latest)]
    public void Snapshots_CompileZeroDiagnostics(LanguageVersion languageVersion)
    {
        // C# 10 has no 'required'/raw strings in the input, so it uses the C#-10-compatible fixture.
        var source = languageVersion == LanguageVersion.CSharp10 ? Fixtures.AllRulesCSharp10 : Fixtures.AllRules;
        var result = GeneratorHarness.Run(source, languageVersion);
        Assert.Empty(result.GeneratorDiagnostics);
        Assert.Empty(result.CompilationProblems());
    }

    [Fact]
    public void Snapshots_NormalizeGeneratedCodeVersion()
    {
        var generated = GeneratorHarness.Run(Fixtures.AllRules).GeneratedSource();
        Assert.Contains("GeneratedCode(\"Aster.Mapping.SourceGenerator\", \"", generated, StringComparison.Ordinal);
        var normalized = SnapshotAssert.Normalize(generated);
        Assert.Contains("GeneratedCode(\"Aster.Mapping.SourceGenerator\", \"<version>\")", normalized, StringComparison.Ordinal);
        Assert.DoesNotContain("\r\n", normalized, StringComparison.Ordinal);
    }

    [Fact]
    public void Generated_IsDeterministic_ByteIdenticalAcrossRuns()
    {
        var first = GeneratorHarness.Run(Fixtures.AllRules).GeneratedSource();
        var second = GeneratorHarness.Run(Fixtures.AllRules).GeneratedSource();
        Assert.Equal(first, second);
    }

    [Fact]
    public void Generated_IsByteIdentical_ForEveryInputTreeOrder()
    {
        // Types and two partial parts of the mapping class in three files; partial methods are spread over both parts.
        var files = new (string Path, string Text)[]
        {
            ("Types.cs", """
                namespace Perm
                {
                    public enum E { A, B }
                    public sealed class S { public int Id { get; set; } public E Kind { get; set; } public S2? Child { get; set; } }
                    public sealed class T { public long Id { get; set; } public string Kind { get; set; } = ""; public T2? Child { get; set; } }
                    public sealed class S2 { public int V { get; set; } }
                    public sealed class T2 { public long V { get; set; } }
                }
                """),
            ("PartA.cs", """
                using Aster.Mapping;
                namespace Perm
                {
                    [GenerateMappings]
                    public static partial class M
                    {
                        public static partial T ToT(S source);
                    }
                }
                """),
            ("PartB.cs", """
                namespace Perm
                {
                    public static partial class M
                    {
                        public static partial T2 ToT2(S2 source);
                        public static partial void ToT(S source, T destination);
                    }
                }
                """),
        };

        var permutations = new[] { new[] { 0, 1, 2 }, new[] { 0, 2, 1 }, new[] { 1, 0, 2 }, new[] { 1, 2, 0 }, new[] { 2, 0, 1 }, new[] { 2, 1, 0 } };
        var outputs = permutations
            .Select(order => GeneratorHarness.RunTrees(order.Select(i => files[i]).ToArray()))
            .Select(result =>
            {
                Assert.Empty(result.GeneratorDiagnostics);
                Assert.Empty(result.CompilationProblems());
                return result.GeneratedSource();
            })
            .ToList();

        Assert.Equal(6, outputs.Count);
        Assert.All(outputs, o => Assert.Equal(outputs[0], o));
    }
}
