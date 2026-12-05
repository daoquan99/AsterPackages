using System.Collections.Immutable;
using System.Text.RegularExpressions;
using Microsoft.CodeAnalysis;
using Microsoft.CodeAnalysis.CSharp;

namespace Aster.Mediator.SourceGenerator.Tests;

internal static partial class GeneratorHarness
{
    public const string FixtureAssemblyName = "Fixture.Assembly";

    private static readonly Lazy<ImmutableArray<MetadataReference>> FrameworkReferences = new(LoadFrameworkReferences);

    public static MetadataReference MediatorReference { get; } =
        MetadataReference.CreateFromFile(typeof(IRequest<>).Assembly.Location);

    public static MetadataReference DependencyInjectionAbstractionsReference { get; } =
        MetadataReference.CreateFromFile(typeof(Microsoft.Extensions.DependencyInjection.ServiceLifetime).Assembly.Location);

    public static CSharpCompilation CreateCompilation(
        IEnumerable<string> sources,
        string assemblyName = FixtureAssemblyName,
        LanguageVersion languageVersion = LanguageVersion.CSharp12,
        bool referenceMediator = true)
    {
        return CreateCompilationFromFiles(
            sources.Select(static (s, i) => ($"Fixture{i}.cs", s)),
            assemblyName,
            languageVersion,
            referenceMediator);
    }

    /// <summary>Creates a compilation whose syntax trees keep the given file paths, in the given order.</summary>
    public static CSharpCompilation CreateCompilationFromFiles(
        IEnumerable<(string Path, string Source)> files,
        string assemblyName = FixtureAssemblyName,
        LanguageVersion languageVersion = LanguageVersion.CSharp12,
        bool referenceMediator = true)
    {
        var parseOptions = new CSharpParseOptions(languageVersion);
        var trees = files.Select(f => CSharpSyntaxTree.ParseText(f.Source, parseOptions, path: f.Path)).ToArray();
        var references = referenceMediator
            ? FrameworkReferences.Value.Add(MediatorReference).Add(DependencyInjectionAbstractionsReference)
            : FrameworkReferences.Value;

        return CSharpCompilation.Create(
            assemblyName,
            trees,
            references,
            new CSharpCompilationOptions(
                OutputKind.DynamicallyLinkedLibrary,
                nullableContextOptions: NullableContextOptions.Enable,
                generalDiagnosticOption: ReportDiagnostic.Error,
                warningLevel: 9999));
    }

    public static CSharpGeneratorDriver CreateDriver(LanguageVersion languageVersion = LanguageVersion.CSharp12) =>
        CSharpGeneratorDriver.Create(
            [new AsterMediatorGenerator().AsSourceGenerator()],
            parseOptions: new CSharpParseOptions(languageVersion),
            driverOptions: new GeneratorDriverOptions(IncrementalGeneratorOutputKind.None, trackIncrementalGeneratorSteps: true));

    public static (GeneratorDriverRunResult Result, Compilation Output, GeneratorDriver Driver) Run(
        CSharpCompilation compilation,
        GeneratorDriver? driver = null)
    {
        driver ??= CreateDriver(((CSharpParseOptions)compilation.SyntaxTrees.First().Options).LanguageVersion);
        driver = driver.RunGeneratorsAndUpdateCompilation(compilation, out var output, out _);
        return (driver.GetRunResult(), output, driver);
    }

    public static string? GeneratedSource(GeneratorDriverRunResult result) =>
        result.Results.Single().GeneratedSources.SingleOrDefault().SourceText?.ToString();

    public static ImmutableArray<Diagnostic> GeneratorDiagnostics(GeneratorDriverRunResult result) =>
        result.Results.Single().Diagnostics;

    /// <summary>Normalizes line endings and replaces the generator version in <c>[GeneratedCode]</c> with <c>&lt;version&gt;</c>.</summary>
    public static string Normalize(string source) =>
        GeneratedCodeVersion().Replace(source.Replace("\r\n", "\n", StringComparison.Ordinal), "$1<version>$2");

    /// <summary>
    /// Compares against <c>Snapshots/&lt;name&gt;.verified.txt</c>; on mismatch writes <c>.received.txt</c> and fails.
    /// Snapshot updates are manual and reviewed (test-plan-p6-p9 §5.3).
    /// </summary>
    public static void VerifySnapshot(string actual, string name)
    {
        var directory = Path.Combine(FindRepoRoot(), "tests", "Unit", "Aster.Mediator.SourceGenerator.Tests", "Snapshots");
        var verifiedPath = Path.Combine(directory, name + ".verified.txt");
        var receivedPath = Path.Combine(directory, name + ".received.txt");
        var normalized = Normalize(actual);
        var expected = File.Exists(verifiedPath)
            ? File.ReadAllText(verifiedPath).Replace("\r\n", "\n", StringComparison.Ordinal)
            : null;

        if (!string.Equals(expected, normalized, StringComparison.Ordinal))
        {
            Directory.CreateDirectory(directory);
            File.WriteAllText(receivedPath, normalized);
            Assert.Fail($"Snapshot '{name}' differs from {verifiedPath}; received output written to {receivedPath}.");
        }

        if (File.Exists(receivedPath))
        {
            File.Delete(receivedPath);
        }
    }

    private static ImmutableArray<MetadataReference> LoadFrameworkReferences()
    {
        var tpa = (string)AppContext.GetData("TRUSTED_PLATFORM_ASSEMBLIES")!;
        return tpa.Split(Path.PathSeparator)
            .Where(static p =>
            {
                var file = Path.GetFileName(p);
                return file.StartsWith("System.", StringComparison.Ordinal)
                    || file is "netstandard.dll" or "mscorlib.dll" or "Microsoft.Win32.Primitives.dll";
            })
            .Select(static p => (MetadataReference)MetadataReference.CreateFromFile(p))
            .ToImmutableArray();
    }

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

    [GeneratedRegex("(GeneratedCode\\(\"Aster\\.Mediator\\.SourceGenerator\", \")[^\"]*(\"\\))")]
    private static partial Regex GeneratedCodeVersion();
}
