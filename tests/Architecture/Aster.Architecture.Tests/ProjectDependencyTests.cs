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
    };

    /// <summary>Packages that must never appear anywhere in a library's restored graph (direct or transitive).</summary>
    private static readonly string[] ForbiddenTransitive =
        ["RabbitMQ.", "Microsoft.EntityFrameworkCore", "Autofac", "MediatR", "AutoMapper", "MassTransit", "WolverineFx", "Newtonsoft.Json"];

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
        var packageRefs = doc.Descendants("PackageReference").Select(e => e.Attribute("Include")!.Value)
            .Concat(InheritedPackageReferences())
            .ToArray();

        var (allowedProjects, allowedPackages) = Allowed[project];
        var badProjects = projectRefs.Except(allowedProjects, StringComparer.Ordinal).ToArray();
        var badPackages = packageRefs.Except(allowedPackages, StringComparer.Ordinal).ToArray();

        Assert.True(badProjects.Length == 0, $"{project}: forbidden ProjectReference(s): {string.Join(", ", badProjects)}");
        Assert.True(badPackages.Length == 0, $"{project}: forbidden PackageReference(s): {string.Join(", ", badPackages)}");
    }

    [Theory]
    [MemberData(nameof(LibraryProjects))]
    public void RestoredGraph_HasNoForbiddenTransitivePackages(string project)
    {
        var dir = Path.GetDirectoryName(SrcProjects().Single(p => Path.GetFileNameWithoutExtension(p) == project))!;
        var assets = Path.Combine(dir, "obj", "project.assets.json");
        Assert.True(File.Exists(assets), $"Restore output missing for {project}: {assets}");

        using var json = JsonDocument.Parse(File.ReadAllText(assets));
        var libraries = json.RootElement.GetProperty("libraries").EnumerateObject()
            .Select(p => p.Name.Split('/')[0])
            .ToArray();
        var bad = libraries.Where(l => ForbiddenTransitive.Any(f => l.StartsWith(f, StringComparison.OrdinalIgnoreCase))).ToArray();
        Assert.True(bad.Length == 0, $"{project}: forbidden packages in restored graph: {string.Join(", ", bad)}");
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
