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
}
