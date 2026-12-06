using System.Text.Json;
using System.Xml.Linq;

namespace Aster.Architecture.Tests;

/// <summary>
/// Project-level boundary checks. NuGet dependencies come from the csproj (not from compiled assembly
/// references, which the compiler drops when no type is used), so the allow-list is enforced on
/// <c>ProjectReference</c>/<c>PackageReference</c> items and on the restored transitive graph.
/// </summary>
public sealed class ProjectDependencyTests
{
    /// <summary>Positive allow-list per packable project (tech-design §1). Anything else is a violation.</summary>
    internal static readonly Dictionary<string, (string[] Projects, string[] Packages)> Allowed = new(StringComparer.Ordinal)
    {
        ["Aster.Mediator"] = ([], ["Microsoft.Extensions.DependencyInjection.Abstractions", "Microsoft.CodeAnalysis.PublicApiAnalyzers"]),
        ["Aster.Mapping"] = ([], ["Microsoft.Extensions.DependencyInjection.Abstractions", "Microsoft.CodeAnalysis.PublicApiAnalyzers"]),
        ["Aster.Messaging.Abstractions"] = ([], ["Microsoft.CodeAnalysis.PublicApiAnalyzers"]),
        ["Aster.Messaging.Transport.Abstractions"] = (["Aster.Messaging.Abstractions"], ["Microsoft.CodeAnalysis.PublicApiAnalyzers"]),
        ["Aster.Messaging"] = (
            ["Aster.Messaging.Abstractions", "Aster.Messaging.Transport.Abstractions"],
            [
                "Microsoft.Extensions.DependencyInjection.Abstractions",
                "Microsoft.Extensions.Hosting.Abstractions",
                "Microsoft.Extensions.Logging.Abstractions",
                "Microsoft.Extensions.Options",
                "Microsoft.CodeAnalysis.PublicApiAnalyzers",
            ]),
        ["Aster.Messaging.Transport.InMemory"] = (
            ["Aster.Messaging.Abstractions", "Aster.Messaging.Transport.Abstractions"],
            ["Microsoft.Extensions.Logging.Abstractions", "Microsoft.CodeAnalysis.PublicApiAnalyzers"]),
        ["Aster.Messaging.Transport.RabbitMQ"] = (
            ["Aster.Messaging.Abstractions", "Aster.Messaging.Transport.Abstractions"],
            ["RabbitMQ.Client", "Microsoft.Extensions.Logging.Abstractions", "Microsoft.CodeAnalysis.PublicApiAnalyzers"]),
        ["Aster.Messaging.Persistence.Abstractions"] = (["Aster.Messaging.Abstractions"], ["Microsoft.CodeAnalysis.PublicApiAnalyzers"]),
        ["Aster.Messaging.Persistence"] = (
            [
                "Aster.Messaging.Abstractions",
                "Aster.Messaging.Transport.Abstractions",
                "Aster.Messaging",
                "Aster.Messaging.Persistence.Abstractions",
            ],
            [
                "Microsoft.Extensions.Hosting.Abstractions",
                "Microsoft.Extensions.Logging.Abstractions",
                "Microsoft.Extensions.Options",
                "Microsoft.CodeAnalysis.PublicApiAnalyzers",
            ]),
        ["Aster.Messaging.Persistence.EFCore"] = (
            [
                "Aster.Messaging.Abstractions",
                "Aster.Messaging.Transport.Abstractions",
                "Aster.Messaging",
                "Aster.Messaging.Persistence.Abstractions",
                "Aster.Messaging.Persistence",
            ],
            [
                "Microsoft.EntityFrameworkCore.Relational",
                "Microsoft.Extensions.DependencyInjection.Abstractions",
                "Microsoft.Extensions.Hosting.Abstractions",
                "Microsoft.Extensions.Logging.Abstractions",
                "Microsoft.Extensions.Options",
                "Microsoft.CodeAnalysis.PublicApiAnalyzers",
            ]),
        ["Aster.Messaging.Persistence.SqlServer"] = (
            ["Aster.Messaging.Abstractions", "Aster.Messaging.Persistence.Abstractions", "Aster.Messaging.Persistence.EFCore"],
            ["Microsoft.EntityFrameworkCore.SqlServer", "Microsoft.CodeAnalysis.PublicApiAnalyzers"]),

        // Phase 10 (tech-design-p10 §0.1/§0.4).
        ["Aster.Messaging.Persistence.PostgreSql"] = (
            ["Aster.Messaging.Abstractions", "Aster.Messaging.Persistence.Abstractions", "Aster.Messaging.Persistence.EFCore"],
            ["Npgsql.EntityFrameworkCore.PostgreSQL", "Microsoft.CodeAnalysis.PublicApiAnalyzers"]),
        ["Aster.Messaging.Persistence.MongoDb"] = (
            [
                "Aster.Messaging.Abstractions",
                "Aster.Messaging",
                "Aster.Messaging.Persistence.Abstractions",
                "Aster.Messaging.Persistence",
            ],
            [
                "MongoDB.Driver",
                "Microsoft.Extensions.Logging.Abstractions",
                "Microsoft.Extensions.Hosting.Abstractions",
                "Microsoft.Extensions.Options",
                "Microsoft.CodeAnalysis.PublicApiAnalyzers",
            ]),
        ["Aster.Messaging.Transport.Redis"] = (
            ["Aster.Messaging.Abstractions", "Aster.Messaging.Transport.Abstractions"],
            ["StackExchange.Redis", "Microsoft.Extensions.Logging.Abstractions", "Microsoft.CodeAnalysis.PublicApiAnalyzers"]),

        // Optional Newtonsoft.Json serializer adapter (ADR-031).
        ["Aster.Messaging.Serialization.NewtonsoftJson"] = (
            ["Aster.Messaging", "Aster.Messaging.Abstractions"],
            ["Newtonsoft.Json", "Microsoft.CodeAnalysis.PublicApiAnalyzers"]),

        // Phases 6-9 (tech-design-p6-p9 §0.1/§0.5).
        ["Aster.Messaging.Transport.Kafka"] = (
            ["Aster.Messaging.Abstractions", "Aster.Messaging.Transport.Abstractions"],
            ["Confluent.Kafka", "Microsoft.Extensions.Logging.Abstractions", "Microsoft.CodeAnalysis.PublicApiAnalyzers"]),
        ["Aster.Messaging.OpenTelemetry"] = (["Aster.Messaging"], ["OpenTelemetry.Api", "Microsoft.CodeAnalysis.PublicApiAnalyzers"]),
        ["Aster.Messaging.HealthChecks"] = (
            ["Aster.Messaging", "Aster.Messaging.Transport.Abstractions", "Aster.Messaging.Persistence.Abstractions"],
            ["Microsoft.Extensions.Diagnostics.HealthChecks", "Microsoft.CodeAnalysis.PublicApiAnalyzers"]),
        ["Aster.Mediator.SourceGenerator"] = ([], ["Microsoft.CodeAnalysis.CSharp", "Microsoft.CodeAnalysis.Analyzers"]),
        ["Aster.Mapping.SourceGenerator"] = ([], ["Microsoft.CodeAnalysis.CSharp", "Microsoft.CodeAnalysis.Analyzers"]),

        // Phase 12 Wave B2 (ADR-039): Dapper persistence adapters (zero EF Core, zero Dapper Plus).
        ["Aster.Messaging.Persistence.Dapper"] = (
            [
                "Aster.Messaging.Abstractions",
                "Aster.Messaging.Transport.Abstractions",
                "Aster.Messaging",
                "Aster.Messaging.Persistence.Abstractions",
                "Aster.Messaging.Persistence",
            ],
            [
                "Dapper",
                "Microsoft.Extensions.DependencyInjection.Abstractions",
                "Microsoft.Extensions.Hosting.Abstractions",
                "Microsoft.Extensions.Logging.Abstractions",
                "Microsoft.Extensions.Options",
                "Microsoft.CodeAnalysis.PublicApiAnalyzers",
            ]),
        ["Aster.Messaging.Persistence.Dapper.SqlServer"] = (
            [
                "Aster.Messaging.Abstractions",
                "Aster.Messaging",
                "Aster.Messaging.Persistence.Abstractions",
                "Aster.Messaging.Persistence",
                "Aster.Messaging.Persistence.Dapper",
            ],
            [
                "Microsoft.Data.SqlClient",
                "Microsoft.Extensions.DependencyInjection.Abstractions",
                "Microsoft.Extensions.Logging.Abstractions",
                "Microsoft.Extensions.Options",
                "Microsoft.CodeAnalysis.PublicApiAnalyzers",
            ]),
        ["Aster.Messaging.Persistence.Dapper.PostgreSql"] = (
            [
                "Aster.Messaging.Abstractions",
                "Aster.Messaging",
                "Aster.Messaging.Persistence.Abstractions",
                "Aster.Messaging.Persistence",
                "Aster.Messaging.Persistence.Dapper",
            ],
            [
                "Npgsql",
                "Microsoft.Extensions.DependencyInjection.Abstractions",
                "Microsoft.Extensions.Logging.Abstractions",
                "Microsoft.Extensions.Options",
                "Microsoft.CodeAnalysis.PublicApiAnalyzers",
            ]),
    };

    /// <summary>Roslyn components (IsRoslynComponent=true): netstandard2.0, consumed only as analyzers, never as libraries (§0.4, ADR-022).</summary>
    internal static readonly string[] RoslynComponents = ["Aster.Mediator.SourceGenerator", "Aster.Mapping.SourceGenerator"];

    /// <summary>Packable runtime libraries (everything in <see cref="Allowed"/> except Roslyn components).</summary>
    internal static IEnumerable<string> RuntimeLibraries() => Allowed.Keys.Except(RoslynComponents, StringComparer.Ordinal);

    /// <summary>Third-party packages that may appear only in tests/Benchmarks/Aster.Benchmarks.Comparison (§0.5 rule 2).</summary>
    internal static readonly string[] ComparisonOnlyPackagePrefixes = ["MediatR", "AutoMapper", "Mediator.", "Riok.Mapperly"];

    private static readonly string[] RoslynComponentTransitiveIds =
    [
        "Microsoft.CodeAnalysis.Analyzers/", "Microsoft.CodeAnalysis.Common/", "Microsoft.CodeAnalysis.CSharp/", "NETStandard.Library/",
    ];

    /// <summary>
    /// Adapter-only transitive prefixes: only the adapter that wraps a broker/ORM may pull it (and its own dependency tree).
    /// Everything not listed here stays forbidden for that project (tech-design-p4-p5 §0).
    /// </summary>
    /// <summary>Exact EF Core runtime package ids (no Design/InMemory/Proxies/etc. may sneak in transitively).</summary>
    private static readonly string[] EfCoreRuntimeIds =
    [
        "Microsoft.EntityFrameworkCore/", "Microsoft.EntityFrameworkCore.Abstractions/", "Microsoft.EntityFrameworkCore.Analyzers/",
        "Microsoft.EntityFrameworkCore.Relational/",
    ];

    internal static readonly Dictionary<string, string[]> AdapterTransitivePrefixes = new(StringComparer.Ordinal)
    {
        ["Aster.Messaging.Transport.RabbitMQ"] = ["RabbitMQ.Client"],
        ["Aster.Messaging.Persistence.EFCore"] = EfCoreRuntimeIds,
        ["Aster.Messaging.Persistence.SqlServer"] =
        [
            .. EfCoreRuntimeIds, "Microsoft.EntityFrameworkCore.SqlServer", "Microsoft.Data.SqlClient", "Microsoft.SqlServer.Server",
            "Azure.Core", "Azure.Identity", "Microsoft.Identity.Client", "Microsoft.IdentityModel.", "Microsoft.Win32.SystemEvents",
        ],
        ["Aster.Messaging.Transport.Kafka"] = ["Confluent.Kafka", "librdkafka.redist"],
        ["Aster.Messaging.OpenTelemetry"] = ["OpenTelemetry.Api", "System.Diagnostics.DiagnosticSource"],
        ["Aster.Messaging.HealthChecks"] = ["Microsoft.Extensions.Diagnostics.HealthChecks"],
        ["Aster.Messaging.Persistence.PostgreSql"] = [.. EfCoreRuntimeIds, "Npgsql"],
        ["Aster.Messaging.Persistence.MongoDb"] = ["MongoDB.", "DnsClient", "SharpCompress", "Snappier", "ZstdSharp"],
        ["Aster.Messaging.Transport.Redis"] = ["StackExchange.Redis", "RESPite"],
        ["Aster.Messaging.Serialization.NewtonsoftJson"] = ["Newtonsoft.Json/"],
        ["Aster.Mediator.SourceGenerator"] = RoslynComponentTransitiveIds,
        ["Aster.Mapping.SourceGenerator"] = RoslynComponentTransitiveIds,

        // Phase 12 Wave B2 (ADR-039): Dapper packages must NOT pull any EF Core runtime or commercial packages.
        ["Aster.Messaging.Persistence.Dapper"] = ["Dapper/"],
        ["Aster.Messaging.Persistence.Dapper.SqlServer"] =
        [
            "Dapper/", "Microsoft.Data.SqlClient", "Microsoft.SqlServer.Server",
            "Azure.Core", "Azure.Identity", "Microsoft.Identity.Client", "Microsoft.IdentityModel.", "Microsoft.Win32.SystemEvents",
        ],
        ["Aster.Messaging.Persistence.Dapper.PostgreSql"] = ["Dapper/", "Npgsql"],
    };

    /// <summary>Transitive closure of allowed project references, computed from <see cref="Allowed"/>.</summary>
    internal static HashSet<string> AllowedProjectClosure(string project)
    {
        var result = new HashSet<string>(StringComparer.Ordinal);
        var stack = new Stack<string>(Allowed[project].Projects);
        while (stack.Count > 0)
        {
            var p = stack.Pop();
            if (result.Add(p) && Allowed.TryGetValue(p, out var next))
            {
                foreach (var n in next.Projects)
                {
                    stack.Push(n);
                }
            }
        }

        return result;
    }

    /// <summary>Packages that must never appear anywhere in a library's restored graph (direct or transitive).</summary>
    private static readonly string[] ForbiddenTransitive =
        [
            "RabbitMQ.", "Microsoft.EntityFrameworkCore", "Autofac", "MediatR", "AutoMapper", "MassTransit", "WolverineFx", "Newtonsoft.Json",

            // Phases 6-9 (§0.5 rule 1/2): only the owning adapter (AdapterTransitivePrefixes) may pull these.
            "Confluent.", "librdkafka", "OpenTelemetry", "Microsoft.Extensions.Diagnostics.HealthChecks", "Mediator.", "Riok.",

            // Phase 10 (§0.4 rule 1/3): only owning adapters / benchmarks may pull these.
            "Npgsql", "MongoDB.", "StackExchange.Redis", "RESPite", "Foundatio.", "Mapster",

            // Phase 12 Wave B2 (ADR-039): Dapper stays isolated to Dapper* packages; Dapper.AOT stays benchmark-only; Z.Dapper.Plus is strictly forbidden.
            "Dapper/", "Dapper.AOT", "Z.Dapper",
        ];

    public static TheoryData<string> LibraryProjects()
    {
        var data = new TheoryData<string>();
        foreach (var name in Allowed.Keys)
        {
            data.Add(name);
        }

        return data;
    }

    [Fact]
    public void EverySrcProject_IsCoveredByTheAllowList()
    {
        var discovered = SrcProjects().Select(Path.GetFileNameWithoutExtension).OrderBy(n => n, StringComparer.Ordinal).ToArray();
        var declared = Allowed.Keys.OrderBy(n => n, StringComparer.Ordinal).ToArray();
        Assert.Equal(declared, discovered);
    }

    [Theory]
    [MemberData(nameof(LibraryProjects))]
    public void Csproj_References_OnlyAllowedProjectsAndPackages(string project)
    {
        var path = SrcProjects().Single(p => Path.GetFileNameWithoutExtension(p) == project);
        var doc = XDocument.Load(path);
        var projectRefs = doc.Descendants("ProjectReference")
            .Select(e => Path.GetFileNameWithoutExtension(e.Attribute("Include")!.Value.Replace('\\', '/')))
            .ToArray();
        var removed = doc.Descendants("PackageReference")
            .Select(e => e.Attribute("Remove")?.Value)
            .OfType<string>()
            .ToArray();
        // Only Roslyn components (analyzer packages) may drop inherited references such as PublicApiAnalyzers.
        Assert.True(
            removed.Length == 0 || RoslynComponents.Contains(project, StringComparer.Ordinal),
            $"{project}: only Roslyn components may use PackageReference Remove (found: {string.Join(", ", removed)})");
        var packageRefs = doc.Descendants("PackageReference")
            .Select(e => e.Attribute("Include")?.Value)
            .OfType<string>()
            .Concat(InheritedPackageReferences().Except(removed, StringComparer.Ordinal))
            .ToArray();

        var (allowedProjects, allowedPackages) = Allowed[project];
        var badProjects = projectRefs.Except(allowedProjects, StringComparer.Ordinal).ToArray();
        var badPackages = packageRefs.Except(allowedPackages, StringComparer.Ordinal).ToArray();

        Assert.True(badProjects.Length == 0, $"{project}: forbidden ProjectReference(s): {string.Join(", ", badProjects)}");
        Assert.True(badPackages.Length == 0, $"{project}: forbidden PackageReference(s): {string.Join(", ", badPackages)}");
    }

    /// <summary>
    /// Package-id prefixes allowed anywhere in a library's transitive closure (positive allow-list).
    /// Everything ASTER libraries legitimately pull in comes from the BCL / Microsoft.Extensions family.
    /// </summary>
    private static readonly string[] AllowedTransitivePrefixes =
        ["Microsoft.Extensions.", "System.", "Microsoft.Bcl.", "Microsoft.NETCore.", "Microsoft.CodeAnalysis.PublicApiAnalyzers"];

    /// <summary>
    /// Reads the MSBuild-evaluated graph from obj/project.assets.json, so references added through
    /// Directory.Build.targets, nested props, imports, conditions or ';'-joined Include values are all seen.
    /// </summary>
    [Theory]
    [MemberData(nameof(LibraryProjects))]
    public void EvaluatedGraph_PerTargetFramework_MatchesAllowList(string project)
    {
        using var json = LoadAssets(project);
        var (allowedProjects, allowedPackages) = Allowed[project];
        var root = json.RootElement.GetProperty("project");
        var failures = new List<string>();

        foreach (var tfm in root.GetProperty("frameworks").EnumerateObject())
        {
            var direct = tfm.Value.TryGetProperty("dependencies", out var deps)
                ? deps.EnumerateObject()
                    .Where(d => !(d.Value.TryGetProperty("autoReferenced", out var auto) && auto.ValueKind == JsonValueKind.True))
                    .Select(d => d.Name)
                    .ToArray()
                : [];
            failures.AddRange(direct.Except(allowedPackages, StringComparer.OrdinalIgnoreCase)
                .Select(p => $"{tfm.Name}: direct package '{p}'"));
        }

        foreach (var tfm in root.GetProperty("restore").GetProperty("frameworks").EnumerateObject())
        {
            var refs = tfm.Value.TryGetProperty("projectReferences", out var pr)
                ? pr.EnumerateObject().Select(r => Path.GetFileNameWithoutExtension(r.Name)).ToArray()
                : [];
            failures.AddRange(refs.Except(allowedProjects, StringComparer.Ordinal)
                .Select(r => $"{tfm.Name}: project reference '{r}'"));
        }

        Assert.True(failures.Count == 0, $"{project}: {string.Join("; ", failures)}");
    }

    [Theory]
    [MemberData(nameof(LibraryProjects))]
    public void RestoredGraph_TransitiveClosure_OnlyAllowedPackagesAndProjects(string project)
    {
        using var json = LoadAssets(project);
        var allowedProjects = AllowedProjectClosure(project);
        var adapterPrefixes = AdapterTransitivePrefixes.GetValueOrDefault(project, []);
        var bad = new List<string>();
        foreach (var lib in json.RootElement.GetProperty("libraries").EnumerateObject())
        {
            var id = lib.Name.Split('/')[0];
            var type = lib.Value.TryGetProperty("type", out var t) ? t.GetString() : "package";
            if (type == "project")
            {
                if (!allowedProjects.Contains(id, StringComparer.Ordinal))
                {
                    bad.Add($"project {id}");
                }
            }
            else if (adapterPrefixes.Any(a => (id + "/").StartsWith(a, StringComparison.OrdinalIgnoreCase)))
            {
                continue;
            }
            else if (ForbiddenTransitive.Any(f => id.StartsWith(f, StringComparison.OrdinalIgnoreCase))
                     || !AllowedTransitivePrefixes.Any(a => id.StartsWith(a, StringComparison.OrdinalIgnoreCase)))
            {
                bad.Add($"package {id}");
            }
        }

        Assert.True(bad.Count == 0, $"{project}: not allowed in restored graph: {string.Join(", ", bad)}");
    }

    [Fact]
    public void NoProjectOutsideSrc_IsPackable()
    {
        var root = RepoRoot();
        var src = Path.Combine(root, "src") + Path.DirectorySeparatorChar;
        var offenders = Directory.GetFiles(root, "*.csproj", SearchOption.AllDirectories)
            .Where(p => !p.StartsWith(src, StringComparison.OrdinalIgnoreCase))
            .Where(p => !p.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}", StringComparison.OrdinalIgnoreCase))
            .Where(p => XDocument.Load(p).Descendants("IsPackable").Any(e => string.Equals(e.Value.Trim(), "true", StringComparison.OrdinalIgnoreCase)))
            .ToArray();
        Assert.True(offenders.Length == 0, "Packable projects must live under src/: " + string.Join(", ", offenders));
    }

    private static JsonDocument LoadAssets(string project)
    {
        var dir = Path.GetDirectoryName(SrcProjects().Single(p => Path.GetFileNameWithoutExtension(p) == project))!;
        var assets = Path.Combine(dir, "obj", "project.assets.json");
        Assert.True(File.Exists(assets), $"Restore output missing for {project}: {assets}");
        return JsonDocument.Parse(File.ReadAllText(assets));
    }

    internal static string RepoRoot()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null && !File.Exists(Path.Combine(dir.FullName, "Aster.slnx")))
        {
            dir = dir.Parent;
        }

        return dir?.FullName ?? throw new InvalidOperationException("Aster.slnx not found above " + AppContext.BaseDirectory);
    }

    internal static string[] SrcProjects() =>
        Directory.GetFiles(Path.Combine(RepoRoot(), "src"), "*.csproj", SearchOption.AllDirectories);

    /// <summary>PackageReferences injected into every library by src/Directory.Build.props.</summary>
    private static IEnumerable<string> InheritedPackageReferences() =>
        XDocument.Load(Path.Combine(RepoRoot(), "src", "Directory.Build.props"))
            .Descendants("PackageReference").Select(e => e.Attribute("Include")!.Value);
}
