using System.Reflection;
using System.Text.Json;
using System.Xml.Linq;

namespace Aster.Architecture.Tests;

/// <summary>
/// Boundary rules added for Phases 6-9 (tech-design-p6-p9 §0.4/§0.5, ADR-022): TFM guard, Roslyn components consumed
/// only as analyzers, comparison-only third-party packages and the exact public surface of the OTel/HealthChecks adapters.
/// </summary>
public sealed class Phase6To9BoundaryTests
{
    private static readonly string[] LibraryTargetFrameworks = ["net10.0", "net11.0", "net8.0"];

    private const string ComparisonProject = "Aster.Benchmarks.Comparison";

    private static readonly HashSet<string> AllowedComparisonProjects = new(StringComparer.Ordinal)
    {
        "Aster.Benchmarks.Comparison",
        "Aster.Benchmarks.Comparison.Foundatio",
        "Aster.Benchmarks.Frameworks",
        "Aster.Benchmarks.MappingModels",
        "Aster.Benchmarks.ColdStart",
    };

    [Fact]
    public void TargetFrameworks_OnlyRoslynComponentsUseNetStandard20()
    {
        var failures = new List<string>();
        foreach (var path in ProjectDependencyTests.SrcProjects())
        {
            var name = Path.GetFileNameWithoutExtension(path);
            var isRoslyn = XDocument.Load(path).Descendants("IsRoslynComponent")
                .Any(e => string.Equals(e.Value.Trim(), "true", StringComparison.OrdinalIgnoreCase));
            var frameworks = RestoredFrameworks(path);

            if (ProjectDependencyTests.RoslynComponents.Contains(name, StringComparer.Ordinal))
            {
                if (!isRoslyn || !frameworks.SequenceEqual(["netstandard2.0"], StringComparer.Ordinal))
                {
                    failures.Add($"{name}: Roslyn component must be IsRoslynComponent=true and target only netstandard2.0 (found {string.Join(";", frameworks)}).");
                }
            }
            else if (isRoslyn || !frameworks.SequenceEqual(LibraryTargetFrameworks, StringComparer.Ordinal))
            {
                failures.Add($"{name}: packable library must target exactly net8.0;net10.0;net11.0 (found {string.Join(";", frameworks)}).");
            }
        }

        Assert.True(failures.Count == 0, string.Join(Environment.NewLine, failures));
    }

    [Theory]
    [InlineData("Aster.Mediator.SourceGenerator")]
    [InlineData("Aster.Mapping.SourceGenerator")]
    public void RoslynComponent_PacksAsAnalyzerOnly(string project)
    {
        var path = ProjectDependencyTests.SrcProjects().Single(p => Path.GetFileNameWithoutExtension(p) == project);
        var doc = XDocument.Load(path);
        string? Prop(string name) => doc.Descendants(name).LastOrDefault()?.Value.Trim();

        Assert.Equal("false", Prop("IncludeBuildOutput"), ignoreCase: true);
        Assert.Equal("true", Prop("DevelopmentDependency"), ignoreCase: true);
        Assert.Equal("true", Prop("EnforceExtendedAnalyzerRules"), ignoreCase: true);
        Assert.Equal("true", Prop("SuppressDependenciesWhenPacking"), ignoreCase: true);
        Assert.Equal("false", Prop("EnablePackageValidation"), ignoreCase: true);
        Assert.Contains(doc.Descendants("None"), e => e.Attribute("PackagePath")?.Value == "analyzers/dotnet/cs");
        Assert.DoesNotContain(doc.Descendants("None"), e => (e.Attribute("PackagePath")?.Value ?? string.Empty).StartsWith("lib", StringComparison.OrdinalIgnoreCase));
        Assert.Contains(doc.Descendants("PackageReference"), e => e.Attribute("Remove")?.Value == "Microsoft.CodeAnalysis.PublicApiAnalyzers");
        foreach (var reference in doc.Descendants("PackageReference").Where(e => e.Attribute("Include") is not null))
        {
            Assert.Equal("all", reference.Attribute("PrivateAssets")?.Value);
        }
    }

    [Fact]
    public void RoslynComponents_AreReferencedOnlyAsAnalyzers()
    {
        var offenders = new List<string>();
        foreach (var path in AllProjects())
        {
            var name = Path.GetFileNameWithoutExtension(path);
            foreach (var reference in XDocument.Load(path).Descendants("ProjectReference"))
            {
                var target = Path.GetFileNameWithoutExtension((reference.Attribute("Include")?.Value ?? string.Empty).Replace('\\', '/'));
                if (!ProjectDependencyTests.RoslynComponents.Contains(target, StringComparer.Ordinal))
                {
                    continue;
                }

                var asAnalyzer = reference.Attribute("OutputItemType")?.Value == "Analyzer"
                    && string.Equals(reference.Attribute("ReferenceOutputAssembly")?.Value, "false", StringComparison.OrdinalIgnoreCase);

                // Only the generator's own unit-test project may load it as a library (to drive the generator).
                if (!asAnalyzer && name != target + ".Tests")
                {
                    offenders.Add($"{name} -> {target}");
                }
            }
        }

        Assert.True(offenders.Count == 0, "Source generators must be referenced with OutputItemType=Analyzer ReferenceOutputAssembly=false: " + string.Join(", ", offenders));
    }

    [Fact]
    public void RuntimeLibraries_DoNotReferenceRoslyn()
    {
        var offenders = new List<string>();
        foreach (var project in ProjectDependencyTests.RuntimeLibraries())
        {
            var path = ProjectDependencyTests.SrcProjects().Single(p => Path.GetFileNameWithoutExtension(p) == project);
            foreach (var id in RestoredLibraries(path))
            {
                if (id.StartsWith("Microsoft.CodeAnalysis", StringComparison.OrdinalIgnoreCase)
                    && !id.Equals("Microsoft.CodeAnalysis.PublicApiAnalyzers", StringComparison.OrdinalIgnoreCase))
                {
                    offenders.Add($"{project}: {id}");
                }
            }
        }

        Assert.True(offenders.Count == 0, string.Join(", ", offenders));
    }

    [Fact]
    public void ComparisonPackages_AppearOnlyInComparisonBenchmark()
    {
        var offenders = new List<string>();
        foreach (var path in AllProjects())
        {
            var name = Path.GetFileNameWithoutExtension(path);
            if (AllowedComparisonProjects.Contains(name))
            {
                continue;
            }

            var direct = XDocument.Load(path).Descendants("PackageReference")
                .Select(e => e.Attribute("Include")?.Value ?? e.Attribute("Update")?.Value)
                .OfType<string>();
            foreach (var id in direct.Concat(RestoredLibraries(path)))
            {
                if (ProjectDependencyTests.ComparisonOnlyPackagePrefixes.Any(p => id.StartsWith(p, StringComparison.OrdinalIgnoreCase)))
                {
                    offenders.Add($"{name}: {id}");
                }
            }
        }

        Assert.True(offenders.Count == 0, "Comparison-only packages leaked: " + string.Join(", ", offenders.Distinct(StringComparer.Ordinal)));
    }

    [Fact]
    public void ComparisonBenchmark_LivesOutsideSrc_AndIsNotPackable()
    {
        var path = AllProjects().Single(p => Path.GetFileNameWithoutExtension(p) == ComparisonProject);
        var relative = Path.GetRelativePath(ProjectDependencyTests.RepoRoot(), path).Replace('\\', '/');
        Assert.StartsWith("tests/Benchmarks/", relative, StringComparison.Ordinal);
        Assert.DoesNotContain(XDocument.Load(path).Descendants("IsPackable"), e => string.Equals(e.Value.Trim(), "true", StringComparison.OrdinalIgnoreCase));
    }

    [Fact]
    public void OpenTelemetryPackage_ExposesOnlyProviderBuilders()
    {
        var assembly = Assembly.Load("Aster.Messaging.OpenTelemetry");
        var allowed = new[] { "OpenTelemetry.Trace.TracerProviderBuilder", "OpenTelemetry.Metrics.MeterProviderBuilder" };
        var leaks = ThirdPartySurface(assembly, t => (t.Namespace ?? string.Empty).StartsWith("OpenTelemetry", StringComparison.Ordinal))
            .Where(t => !allowed.Contains(t.FullName, StringComparer.Ordinal))
            .ToArray();
        Assert.True(leaks.Length == 0, string.Join(", ", leaks.Select(t => t.FullName)));
    }

    [Fact]
    public void HealthChecksPackage_ExposesOnlyHealthChecksBuilderAndStatus()
    {
        // tech-design-p6-p9 §0.5 rule 3 names IHealthChecksBuilder; the frozen §2.8 signature also takes HealthStatus? failureStatus.
        var assembly = Assembly.Load("Aster.Messaging.HealthChecks");
        var allowed = new[]
        {
            "Microsoft.Extensions.DependencyInjection.IHealthChecksBuilder",
            "Microsoft.Extensions.Diagnostics.HealthChecks.HealthStatus",
        };
        var leaks = ThirdPartySurface(assembly, t => (t.Assembly.GetName().Name ?? string.Empty).StartsWith("Microsoft.Extensions.Diagnostics.HealthChecks", StringComparison.Ordinal))
            .Where(t => !allowed.Contains(t.FullName, StringComparer.Ordinal))
            .ToArray();
        Assert.True(leaks.Length == 0, string.Join(", ", leaks.Select(t => t.FullName)));
    }

    [Fact]
    public void KafkaPackage_DoesNotExposeConfluentTypes()
    {
        var assembly = Assembly.Load("Aster.Messaging.Transport.Kafka");
        var leaks = ThirdPartySurface(assembly, t => (t.Assembly.GetName().Name ?? string.Empty).StartsWith("Confluent", StringComparison.Ordinal)).ToArray();
        Assert.True(leaks.Length == 0, string.Join(", ", leaks.Select(t => t.FullName)));
    }

    private static IEnumerable<Type> ThirdPartySurface(Assembly assembly, Func<Type, bool> isThirdParty) =>
        assembly.GetExportedTypes()
            .SelectMany(PackageBoundaryTests.PublicSignatureTypes)
            .Where(t => !t.IsGenericParameter && t.Assembly != assembly && isThirdParty(t))
            .Distinct();

    private static string[] AllProjects()
    {
        var root = ProjectDependencyTests.RepoRoot();
        return Directory.GetFiles(root, "*.csproj", SearchOption.AllDirectories)
            .Where(p => !p.Split(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar).Any(s => s is "bin" or "obj" or "artifacts" or "BenchmarkDotNet.Artifacts"))
            .ToArray();
    }

    private static string[] RestoredFrameworks(string projectPath)
    {
        using var json = Assets(projectPath);
        return json is null
            ? []
            : json.RootElement.GetProperty("project").GetProperty("frameworks").EnumerateObject()
                .Select(f => f.Name)
                .OrderBy(f => f, StringComparer.Ordinal)
                .ToArray();
    }

    private static string[] RestoredLibraries(string projectPath)
    {
        using var json = Assets(projectPath);
        return json is null
            ? []
            : json.RootElement.GetProperty("libraries").EnumerateObject().Select(l => l.Name.Split('/')[0]).ToArray();
    }

    private static JsonDocument? Assets(string projectPath)
    {
        var assets = Path.Combine(Path.GetDirectoryName(projectPath)!, "obj", "project.assets.json");
        return File.Exists(assets) ? JsonDocument.Parse(File.ReadAllText(assets)) : null;
    }
}
