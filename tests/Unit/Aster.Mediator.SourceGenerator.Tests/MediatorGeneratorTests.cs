using System.Security.Cryptography;
using System.Text;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;

namespace Aster.Mediator.SourceGenerator.Tests;

/// <summary>Snapshot, compile and diagnostic tests for <c>Aster.Mediator.SourceGenerator</c> (test-plan-p6-p9 §5.3, §R1 Q3).</summary>
public sealed class MediatorGeneratorTests
{
    [Fact]
    public void Snapshot_ComprehensiveFixture()
    {
        var (result, _, _) = GeneratorHarness.Run(GeneratorHarness.CreateCompilation([Fixtures.Comprehensive]));

        Assert.Empty(GeneratorHarness.GeneratorDiagnostics(result));
        var source = GeneratorHarness.GeneratedSource(result);
        Assert.NotNull(source);
        GeneratorHarness.VerifySnapshot(source, nameof(Snapshot_ComprehensiveFixture));
    }

    [Fact]
    public void Snapshots_NormalizeGeneratedCodeVersion()
    {
        var (result, _, _) = GeneratorHarness.Run(GeneratorHarness.CreateCompilation([Fixtures.Comprehensive]));
        var source = GeneratorHarness.GeneratedSource(result)!;
        var version = typeof(AsterMediatorGenerator).Assembly.GetName().Version!.ToString();

        Assert.Contains($"[global::System.CodeDom.Compiler.GeneratedCode(\"Aster.Mediator.SourceGenerator\", \"{version}\")]", source, StringComparison.Ordinal);
        var normalized = GeneratorHarness.Normalize(source);
        Assert.Contains("[global::System.CodeDom.Compiler.GeneratedCode(\"Aster.Mediator.SourceGenerator\", \"<version>\")]", normalized, StringComparison.Ordinal);
        Assert.DoesNotContain(version, normalized, StringComparison.Ordinal);
        Assert.DoesNotContain("\r\n", normalized, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(LanguageVersion.CSharp10)]
    [InlineData(LanguageVersion.CSharp12)]
    [InlineData(LanguageVersion.Latest)]
    public void Snapshots_CompileZeroDiagnostics(LanguageVersion languageVersion)
    {
        var compilation = GeneratorHarness.CreateCompilation([Fixtures.Comprehensive], languageVersion: languageVersion);
        Assert.Empty(compilation.GetDiagnostics().Where(static d => d.Severity >= DiagnosticSeverity.Warning));

        var (result, output, _) = GeneratorHarness.Run(compilation);

        Assert.Single(result.GeneratedTrees);
        Assert.Empty(GeneratorHarness.GeneratorDiagnostics(result));
        var diagnostics = output.GetDiagnostics().Where(static d => d.Severity >= DiagnosticSeverity.Warning).ToArray();
        Assert.True(diagnostics.Length == 0, string.Join(Environment.NewLine, diagnostics.Select(static d => d.ToString())));

        using var stream = new MemoryStream();
        var emit = output.Emit(stream);
        Assert.True(emit.Success, string.Join(Environment.NewLine, emit.Diagnostics));
    }

    [Fact]
    public void ModuleName_StableSha256_ByteIdenticalAcrossRuns()
    {
        var first = GeneratorHarness.GeneratedSource(GeneratorHarness.Run(GeneratorHarness.CreateCompilation([Fixtures.Comprehensive])).Result)!;
        var second = GeneratorHarness.GeneratedSource(GeneratorHarness.Run(GeneratorHarness.CreateCompilation([Fixtures.Comprehensive])).Result)!;

        Assert.Equal(Encoding.UTF8.GetBytes(first), Encoding.UTF8.GetBytes(second));

        var hash = SHA256.HashData(Encoding.UTF8.GetBytes(GeneratorHarness.FixtureAssemblyName));
        var expectedName = "AsterMediatorModule_" + Convert.ToHexString(hash, 0, 8).ToLowerInvariant();
        Assert.Contains($"internal sealed class {expectedName} : global::Aster.Mediator.IAsterGeneratedMediatorModule", first, StringComparison.Ordinal);
        Assert.Contains($"typeof(global::Aster.Mediator.Generated.{expectedName})", first, StringComparison.Ordinal);
        Assert.Equal(expectedName, ModuleBuilder.ModuleName(GeneratorHarness.FixtureAssemblyName));
        Assert.NotEqual(ModuleBuilder.ModuleName("Fixture.Assembly"), ModuleBuilder.ModuleName("fixture.assembly"));
    }

    [Fact]
    public void ModuleSource_ByteIdentical_WhenSyntaxTreeOrderIsPermuted()
    {
        (string Path, string Source)[] files =
        [
            ("App/Comprehensive.cs", Fixtures.Comprehensive),
            ("App/Extra.cs", Fixtures.ExtraHandler),
            ("App/Unrelated.cs", Fixtures.Unrelated),
            ("Lib/Open.cs", Fixtures.ClosedGenericOnly),
        ];
        int[][] permutations = [[0, 1, 2, 3], [3, 2, 1, 0], [2, 0, 3, 1], [1, 3, 0, 2]];

        var outputs = permutations
            .Select(order => GeneratorHarness.GeneratedSource(
                GeneratorHarness.Run(GeneratorHarness.CreateCompilationFromFiles(order.Select(i => files[i]))).Result)!)
            .ToArray();

        Assert.All(outputs, static o => Assert.NotNull(o));
        foreach (var output in outputs.Skip(1))
        {
            Assert.Equal(Encoding.UTF8.GetBytes(outputs[0]), Encoding.UTF8.GetBytes(output));
        }

        Assert.Contains("global::Fixture.Extra.ExtraHandler", outputs[0], StringComparison.Ordinal);
        Assert.Contains("global::Fixture.Open.IntBoxHandler", outputs[0], StringComparison.Ordinal);
    }

    [Fact]
    public void NoHandlers_NoModule_NoDiagnostics()
    {
        var (result, _, _) = GeneratorHarness.Run(GeneratorHarness.CreateCompilation([Fixtures.NoHandlers]));

        Assert.Empty(result.GeneratedTrees);
        Assert.Empty(GeneratorHarness.GeneratorDiagnostics(result));
    }

    [Theory]
    [InlineData(nameof(Fixtures.PrivateNested), "Fixture.Hidden.Host.SecretHandler")]
    [InlineData(nameof(Fixtures.ProtectedNested), "Fixture.Hidden.Host.ProtectedHandler")]
    [InlineData(nameof(Fixtures.InaccessibleTypeArgument), "Fixture.Hidden.Host.Handler")]
    public void InaccessibleHandler_ASTER1002_Info_NoModuleNoAttribute(string fixture, string handlerDisplay)
    {
        var source = (string)typeof(Fixtures).GetField(fixture)!.GetValue(null)!;
        var (result, output, _) = GeneratorHarness.Run(GeneratorHarness.CreateCompilation([source]));

        var diagnostic = Assert.Single(GeneratorHarness.GeneratorDiagnostics(result));
        Assert.Equal("ASTER1002", diagnostic.Id);
        Assert.Equal(DiagnosticSeverity.Info, diagnostic.DefaultSeverity);
        Assert.Contains(handlerDisplay, diagnostic.GetMessage(System.Globalization.CultureInfo.InvariantCulture), StringComparison.Ordinal);
        AssertLocationOnIdentifier(diagnostic, output, handlerDisplay[(handlerDisplay.LastIndexOf('.') + 1)..]);
        Assert.Empty(result.GeneratedTrees);
        Assert.Empty(output.Assembly.GetAttributes());
    }

    [Fact]
    public void FileLocalHandler_ASTER1002()
    {
        var source = Fixtures.Usings + """
            namespace Fixture.Files
            {
                public sealed record Ping : INotification;

                file sealed class FileHandler : INotificationHandler<Ping>
                {
                    public Task Handle(Ping notification, CancellationToken ct) => Task.CompletedTask;
                }
            }
            """;
        var (result, _, _) = GeneratorHarness.Run(GeneratorHarness.CreateCompilation([source], languageVersion: LanguageVersion.CSharp12));

        Assert.Equal("ASTER1002", Assert.Single(GeneratorHarness.GeneratorDiagnostics(result)).Id);
        Assert.Empty(result.GeneratedTrees);
    }

    [Fact]
    public void InternalAndProtectedInternalNestedHandlers_NoASTER1002_ModuleGenerated()
    {
        var (result, output, _) = GeneratorHarness.Run(GeneratorHarness.CreateCompilation([Fixtures.InternalNested]));

        Assert.Empty(GeneratorHarness.GeneratorDiagnostics(result));
        var source = GeneratorHarness.GeneratedSource(result)!;
        Assert.Contains("registrar.AddNotificationHandler<global::Fixture.Visible.Ping, global::Fixture.Visible.Host.InternalHandler>();", source, StringComparison.Ordinal);
        Assert.Contains("registrar.AddNotificationHandler<global::Fixture.Visible.Ping, global::Fixture.Visible.Host.ProtectedInternalHandler>();", source, StringComparison.Ordinal);
        Assert.Empty(output.GetDiagnostics().Where(static d => d.Severity >= DiagnosticSeverity.Warning));
    }

    [Fact]
    public void DuplicateRequestHandler_ASTER1001_Error_AtSecondHandler()
    {
        var (result, output, _) = GeneratorHarness.Run(GeneratorHarness.CreateCompilation([Fixtures.Duplicate]));

        var diagnostic = Assert.Single(GeneratorHarness.GeneratorDiagnostics(result));
        Assert.Equal("ASTER1001", diagnostic.Id);
        Assert.Equal(DiagnosticSeverity.Error, diagnostic.DefaultSeverity);
        var message = diagnostic.GetMessage(System.Globalization.CultureInfo.InvariantCulture);
        Assert.Contains("Fixture.Dup.FirstHandler", message, StringComparison.Ordinal);
        Assert.Contains("Fixture.Dup.SecondHandler", message, StringComparison.Ordinal);
        AssertLocationOnIdentifier(diagnostic, output, "SecondHandler");
        Assert.Empty(result.GeneratedTrees);
    }

    [Fact]
    public void NullabilityOnlyDifference_IsSameRuntimeKey_ASTER1001()
    {
        var (result, _, _) = GeneratorHarness.Run(GeneratorHarness.CreateCompilation([Fixtures.NullabilityOnlyDuplicate]));

        Assert.Equal("ASTER1001", Assert.Single(GeneratorHarness.GeneratorDiagnostics(result)).Id);
    }

    [Fact]
    public void SameRequestDifferentResponse_NoASTER1001()
    {
        var (result, _, _) = GeneratorHarness.Run(GeneratorHarness.CreateCompilation([Fixtures.NotDuplicate]));

        Assert.Empty(GeneratorHarness.GeneratorDiagnostics(result));
        Assert.Single(result.GeneratedTrees);
    }

    [Fact]
    public void OpenGenericHandler_ASTER1003_Warning_ClosedStillRegistered()
    {
        var (result, output, _) = GeneratorHarness.Run(GeneratorHarness.CreateCompilation([Fixtures.OpenGeneric]));

        var diagnostic = Assert.Single(GeneratorHarness.GeneratorDiagnostics(result));
        Assert.Equal("ASTER1003", diagnostic.Id);
        Assert.Equal(DiagnosticSeverity.Warning, diagnostic.DefaultSeverity);
        AssertLocationOnIdentifier(diagnostic, output, "BoxHandler");
        var source = GeneratorHarness.GeneratedSource(result)!;
        Assert.Contains("registrar.AddRequestHandler<global::Fixture.Open.Box<int>, int, global::Fixture.Open.IntBoxHandler>();", source, StringComparison.Ordinal);
        Assert.DoesNotContain("BoxHandler<", source, StringComparison.Ordinal);
    }

    [Fact]
    public void ClosedGenericHandler_NoASTER1003()
    {
        var (result, _, _) = GeneratorHarness.Run(GeneratorHarness.CreateCompilation([Fixtures.ClosedGenericOnly]));

        Assert.Empty(GeneratorHarness.GeneratorDiagnostics(result));
        Assert.Single(result.GeneratedTrees);
    }

    [Fact]
    public void MediatorNotReferenced_ASTER1004_Warning()
    {
        var (result, _, _) = GeneratorHarness.Run(
            GeneratorHarness.CreateCompilation([Fixtures.NoMediatorUsage], referenceMediator: false));

        var diagnostic = Assert.Single(GeneratorHarness.GeneratorDiagnostics(result));
        Assert.Equal("ASTER1004", diagnostic.Id);
        Assert.Equal(DiagnosticSeverity.Warning, diagnostic.DefaultSeverity);
        Assert.Equal(Location.None, diagnostic.Location);
        Assert.Empty(result.GeneratedTrees);
    }

    [Fact]
    public void MediatorReferenced_NoASTER1004()
    {
        var (result, _, _) = GeneratorHarness.Run(GeneratorHarness.CreateCompilation([Fixtures.NoMediatorUsage]));

        Assert.DoesNotContain(GeneratorHarness.GeneratorDiagnostics(result), static d => d.Id == "ASTER1004");
    }

    private static void AssertLocationOnIdentifier(Diagnostic diagnostic, Compilation compilation, string identifier)
    {
        // Models carry plain location values, so diagnostics use file locations (path + span + line span).
        var lineSpan = diagnostic.Location.GetLineSpan();
        var tree = compilation.SyntaxTrees.Single(t => t.FilePath == lineSpan.Path);
        var text = tree.GetText();
        Assert.Equal(identifier, text.ToString(diagnostic.Location.SourceSpan));
        Assert.Equal(text.Lines.GetLinePositionSpan(diagnostic.Location.SourceSpan), lineSpan.Span);
    }
}
