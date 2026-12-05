using System.Collections.Immutable;
using System.Reflection;
using Aster.Mapping;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;

namespace Aster.Mapping.SourceGenerator.Tests;

/// <summary>
/// <see cref="CSharpGeneratorDriver"/> harness over a compilation that references the real <c>Aster.Mapping</c> assembly
/// (test-plan-p6-p9 §5.3).
/// </summary>
internal static class GeneratorHarness
{
    private static readonly Lazy<ImmutableArray<MetadataReference>> References = new(() =>
    {
        var paths = ((string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!)
            .Split(Path.PathSeparator)
            .Where(p => Path.GetFileName(p) is var name
                && (name.StartsWith("System.", StringComparison.Ordinal)
                    || name is "System.dll" or "mscorlib.dll" or "netstandard.dll"))
            .Append(typeof(MappingConfiguration).Assembly.Location)
            .Distinct(StringComparer.OrdinalIgnoreCase);
        return [.. paths.Select(p => (MetadataReference)MetadataReference.CreateFromFile(p))];
    });

    public static CSharpCompilation CreateCompilation(
        string source,
        LanguageVersion languageVersion = LanguageVersion.Latest,
        string assemblyName = "Aster.Mapping.SgTestInput")
    {
        var parseOptions = new CSharpParseOptions(languageVersion);
        return CSharpCompilation.Create(
            assemblyName,
            [CSharpSyntaxTree.ParseText(source, parseOptions, path: "Input.cs")],
            References.Value,
            new CSharpCompilationOptions(
                OutputKind.DynamicallyLinkedLibrary,
                nullableContextOptions: NullableContextOptions.Enable,
                generalDiagnosticOption: ReportDiagnostic.Default,
                warningLevel: 9999));
    }

    public static GeneratorDriver CreateDriver(LanguageVersion languageVersion = LanguageVersion.Latest) =>
        CSharpGeneratorDriver.Create(
            [new AsterMappingGenerator().AsSourceGenerator()],
            parseOptions: new CSharpParseOptions(languageVersion),
            driverOptions: new GeneratorDriverOptions(IncrementalGeneratorOutputKind.None, trackIncrementalGeneratorSteps: true));

    public static RunResult Run(string source, LanguageVersion languageVersion = LanguageVersion.Latest)
    {
        var compilation = CreateCompilation(source, languageVersion);
        var driver = CreateDriver(languageVersion).RunGeneratorsAndUpdateCompilation(compilation, out var output, out var generatorDiagnostics);
        return new RunResult(driver, output, generatorDiagnostics, driver.GetRunResult());
    }

    /// <summary>Runs the generator over several files, in the given syntax-tree order.</summary>
    public static RunResult RunTrees(IReadOnlyList<(string Path, string Text)> files)
    {
        var parseOptions = new CSharpParseOptions(LanguageVersion.Latest);
        var compilation = CreateCompilation(string.Empty).RemoveAllSyntaxTrees()
            .AddSyntaxTrees(files.Select(f => CSharpSyntaxTree.ParseText(f.Text, parseOptions, path: f.Path)));
        var driver = CreateDriver().RunGeneratorsAndUpdateCompilation(compilation, out var output, out var generatorDiagnostics);
        return new RunResult(driver, output, generatorDiagnostics, driver.GetRunResult());
    }

    /// <summary>Generator diagnostics with the given id.</summary>
    public static IReadOnlyList<Diagnostic> WithId(this RunResult result, string id) =>
        result.GeneratorDiagnostics.Where(d => d.Id == id).ToList();

    public static string GeneratedSource(this RunResult result) =>
        string.Join("\n", result.DriverResult.Results.SelectMany(r => r.GeneratedSources).Select(s => s.SourceText.ToString()));

    /// <summary>Compiler diagnostics (warnings and errors) of the compilation after generation.</summary>
    public static IReadOnlyList<Diagnostic> CompilationProblems(this RunResult result) =>
        result.Output.GetDiagnostics().Where(d => d.Severity >= DiagnosticSeverity.Warning).ToList();

    public static Assembly Emit(this RunResult result)
    {
        using var stream = new MemoryStream();
        var emit = result.Output.Emit(stream);
        if (!emit.Success)
        {
            throw new InvalidOperationException(string.Join(Environment.NewLine, emit.Diagnostics.Where(d => d.Severity == DiagnosticSeverity.Error)));
        }

        return Assembly.Load(stream.ToArray());
    }

    /// <summary>Directory containing the generator snapshots, resolved from the repository root (<c>Aster.slnx</c>).</summary>
    public static string SourceDirectory() =>
        Path.Combine(FindRepoRoot(), "tests", "Unit", "Aster.Mapping.SourceGenerator.Tests", "Snapshots");

    private static string FindRepoRoot()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null && !File.Exists(Path.Combine(dir.FullName, "Aster.slnx")))
        {
            dir = dir.Parent;
        }

        return dir?.FullName
            ?? throw new InvalidOperationException($"Could not locate repository root containing 'Aster.slnx' above '{AppContext.BaseDirectory}'.");
    }

    internal sealed record RunResult(
        GeneratorDriver Driver,
        Compilation Output,
        ImmutableArray<Diagnostic> GeneratorDiagnostics,
        GeneratorDriverRunResult DriverResult);
}
