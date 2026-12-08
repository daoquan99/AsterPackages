using System.Buffers.Binary;
using System.Text.RegularExpressions;
using System.Xml.Linq;

namespace Aster.Architecture.Tests;

public sealed partial class PackageMetadataTests
{
    private const string RepoUrl = "https://github.com/daoquan99/AsterPackages";

    private static readonly Dictionary<string, string[]> ExpectedFamilyTags = new(StringComparer.Ordinal)
    {
        ["Aster.Mediator"] = ["mediator", "cqrs", "pipeline"],
        ["Aster.Mediator.SourceGenerator"] = ["mediator", "cqrs", "pipeline", "source-generator", "roslyn"],
        ["Aster.Mapping"] = ["mapping", "object-mapper", "source-generator"],
        ["Aster.Mapping.SourceGenerator"] = ["mapping", "object-mapper", "source-generator", "roslyn"],
        ["Aster.Messaging.Abstractions"] = ["messaging", "message-bus", "outbox", "inbox", "saga"],
        ["Aster.Messaging"] = ["messaging", "message-bus", "outbox", "inbox", "saga"],
        ["Aster.Messaging.Transport.Abstractions"] = ["messaging", "message-bus", "outbox", "inbox", "saga"],
        ["Aster.Messaging.Transport.InMemory"] = ["messaging", "message-bus", "outbox", "inbox", "saga", "in-memory"],
        ["Aster.Messaging.Transport.RabbitMQ"] = ["messaging", "message-bus", "outbox", "inbox", "saga", "rabbitmq"],
        ["Aster.Messaging.Transport.Kafka"] = ["messaging", "message-bus", "outbox", "inbox", "saga", "kafka"],
        ["Aster.Messaging.Transport.Redis"] = ["messaging", "message-bus", "outbox", "inbox", "saga", "redis"],
        ["Aster.Messaging.Persistence.Abstractions"] = ["messaging", "message-bus", "outbox", "inbox", "saga"],
        ["Aster.Messaging.Persistence"] = ["messaging", "message-bus", "outbox", "inbox", "saga"],
        ["Aster.Messaging.Persistence.EFCore"] = ["messaging", "message-bus", "outbox", "inbox", "saga", "efcore"],
        ["Aster.Messaging.Persistence.SqlServer"] = ["messaging", "message-bus", "outbox", "inbox", "saga", "efcore", "sqlserver"],
        ["Aster.Messaging.Persistence.PostgreSql"] = ["messaging", "message-bus", "outbox", "inbox", "saga", "efcore", "postgresql"],
        ["Aster.Messaging.Persistence.Dapper"] = ["messaging", "message-bus", "outbox", "inbox", "saga", "dapper"],
        ["Aster.Messaging.Persistence.Dapper.SqlServer"] = ["messaging", "message-bus", "outbox", "inbox", "saga", "dapper", "sqlserver"],
        ["Aster.Messaging.Persistence.Dapper.PostgreSql"] = ["messaging", "message-bus", "outbox", "inbox", "saga", "dapper", "postgresql"],
        ["Aster.Messaging.Persistence.MongoDb"] = ["messaging", "message-bus", "outbox", "inbox", "saga", "mongodb"],
        ["Aster.Messaging.Serialization.NewtonsoftJson"] = ["messaging", "message-bus", "outbox", "inbox", "saga", "newtonsoft-json", "serialization"],
        ["Aster.Messaging.OpenTelemetry"] = ["messaging", "message-bus", "outbox", "inbox", "saga", "opentelemetry", "observability"],
        ["Aster.Messaging.HealthChecks"] = ["messaging", "message-bus", "outbox", "inbox", "saga", "healthchecks"],
    };

    [Fact]
    public void SrcProps_ConfiguresRepositoryMetadataSourceLinkAndBranding()
    {
        var propsPath = Path.Combine(ProjectDependencyTests.RepoRoot(), "src", "Directory.Build.props");
        var doc = XDocument.Load(propsPath);

        static string? Prop(XDocument xml, string name) =>
            xml.Descendants(name).LastOrDefault()?.Value.Trim();

        Assert.Equal(RepoUrl, Prop(doc, "RepositoryUrl"));
        Assert.Equal("git", Prop(doc, "RepositoryType"));
        Assert.Equal(RepoUrl, Prop(doc, "PackageProjectUrl"));
        Assert.Equal("true", Prop(doc, "PublishRepositoryUrl"), ignoreCase: true);
        Assert.Equal("true", Prop(doc, "EmbedUntrackedSources"), ignoreCase: true);
        Assert.Equal("Apache-2.0", Prop(doc, "PackageLicenseExpression"));
        Assert.Equal("icon.png", Prop(doc, "PackageIcon"));
        Assert.Equal("README.md", Prop(doc, "PackageReadmeFile"));

        var commonTags = (Prop(doc, "PackageTags") ?? string.Empty).Split(';', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        Assert.Contains("aster", commonTags, StringComparer.Ordinal);
        Assert.Contains("dotnet", commonTags, StringComparer.Ordinal);

        var noneItems = doc.Descendants("None").ToArray();
        Assert.Contains(noneItems, e =>
            (e.Attribute("Include")?.Value ?? string.Empty).Replace('\\', '/').EndsWith("eng/branding/icon.png", StringComparison.Ordinal)
            && string.Equals(e.Attribute("Pack")?.Value, "true", StringComparison.OrdinalIgnoreCase)
            && e.Attribute("PackagePath")?.Value is "/" or "\\");

        Assert.Contains(noneItems, e =>
            (e.Attribute("Include")?.Value ?? string.Empty).Replace('\\', '/').EndsWith("eng/branding/PACKAGE_README.md", StringComparison.Ordinal)
            && string.Equals(e.Attribute("Pack")?.Value, "true", StringComparison.OrdinalIgnoreCase)
            && string.Equals(e.Attribute("PackagePath")?.Value, "README.md", StringComparison.Ordinal)
            && string.Equals(e.Attribute("Condition")?.Value, "!Exists('README.md')", StringComparison.Ordinal));
    }

    [Fact]
    public void RootProps_VersionIs100_AndContinuousIntegrationBuildIsConditional()
    {
        var propsPath = Path.Combine(ProjectDependencyTests.RepoRoot(), "Directory.Build.props");
        var doc = XDocument.Load(propsPath);

        Assert.Equal("1.0.0", doc.Descendants("Version").Single().Value.Trim());

        var ciNodes = doc.Descendants("ContinuousIntegrationBuild").ToArray();
        Assert.Single(ciNodes);
        var groupCondition = ciNodes[0].Parent?.Attribute("Condition")?.Value ?? string.Empty;
        Assert.Contains("GITHUB_ACTIONS", groupCondition, StringComparison.Ordinal);
        Assert.Contains("CI", groupCondition, StringComparison.Ordinal);

        var srcPropsText = File.ReadAllText(Path.Combine(ProjectDependencyTests.RepoRoot(), "src", "Directory.Build.props"));
        Assert.Contains("<PackageValidationBaselineVersion>1.0.0-rc.4</PackageValidationBaselineVersion>", srcPropsText, StringComparison.Ordinal);
    }

    [Fact]
    public void NoMicrosoftSourceLinkPackageReferences()
    {
        var root = ProjectDependencyTests.RepoRoot();
        var files = new[]
        {
            Path.Combine(root, "Directory.Packages.props"),
            Path.Combine(root, "Directory.Build.props"),
            Path.Combine(root, "src", "Directory.Build.props"),
        }.Concat(ProjectDependencyTests.SrcProjects());

        foreach (var file in files)
        {
            var doc = XDocument.Load(file);
            var sourceLinkRefs = doc.Descendants()
                .Where(e => e.Name.LocalName is "PackageReference" or "PackageVersion")
                .Select(e => e.Attribute("Include")?.Value ?? e.Attribute("Update")?.Value ?? string.Empty)
                .Where(id => id.StartsWith("Microsoft.SourceLink.", StringComparison.OrdinalIgnoreCase))
                .ToArray();

            Assert.True(sourceLinkRefs.Length == 0, $"{file} must rely on .NET SDK built-in SourceLink rather than {string.Join(", ", sourceLinkRefs)}");
        }
    }

    [Fact]
    public void BrandingAssets_IconsAndPackageReadmeExistAndAreValid()
    {
        var root = ProjectDependencyTests.RepoRoot();
        AssertPngDimensions(Path.Combine(root, "eng", "branding", "icon.png"), 128, 128);
        AssertPngDimensions(Path.Combine(root, "eng", "branding", "icon-512.png"), 512, 512);

        var packageReadmePath = Path.Combine(root, "eng", "branding", "PACKAGE_README.md");
        Assert.True(File.Exists(packageReadmePath), "Missing eng/branding/PACKAGE_README.md");

        var readme = File.ReadAllText(packageReadmePath);
        Assert.Contains(RepoUrl, readme, StringComparison.Ordinal);
        Assert.DoesNotContain("--prerelease", readme, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("1.0.0-rc.5", readme, StringComparison.OrdinalIgnoreCase);
        AssertNoBrokenRelativeLinks(packageReadmePath, readme);
    }

    [Theory]
    [MemberData(nameof(ProjectDependencyTests.LibraryProjects), MemberType = typeof(ProjectDependencyTests))]
    public void SrcProjects_HaveDescriptionAndExpectedFamilyPackageTags(string project)
    {
        var csprojPath = ProjectDependencyTests.SrcProjects().Single(p => Path.GetFileNameWithoutExtension(p) == project);
        var doc = XDocument.Load(csprojPath);

        var description = doc.Descendants("Description").FirstOrDefault()?.Value.Trim();
        Assert.False(string.IsNullOrWhiteSpace(description), $"{project}: missing <Description>");
        Assert.True(description!.Length >= 20, $"{project}: <Description> is too short.");

        var rawTags = doc.Descendants("PackageTags").FirstOrDefault()?.Value.Trim() ?? string.Empty;
        Assert.StartsWith("$(PackageTags);", rawTags, StringComparison.Ordinal);

        var tokens = rawTags["$(PackageTags);".Length..]
            .Split(';', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);

        Assert.Equal(tokens.Length, tokens.Distinct(StringComparer.OrdinalIgnoreCase).Count());
        foreach (var expected in ExpectedFamilyTags[project])
        {
            Assert.Contains(expected, tokens, StringComparer.OrdinalIgnoreCase);
        }
    }

    [Fact]
    public void SrcPackageReadmes_UseAbsoluteGitHubLinksForNuGet()
    {
        var root = ProjectDependencyTests.RepoRoot();
        var readmes = Directory.GetFiles(Path.Combine(root, "src"), "README.md", SearchOption.AllDirectories);
        Assert.Equal(ProjectDependencyTests.Allowed.Count, readmes.Length);

        foreach (var path in readmes)
        {
            var text = File.ReadAllText(path);
            Assert.Contains($"{RepoUrl}/blob/main/", text, StringComparison.Ordinal);
            Assert.DoesNotContain("(`docs/", text, StringComparison.Ordinal);
            Assert.DoesNotContain("--prerelease", text, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("1.0.0-rc.5", text, StringComparison.OrdinalIgnoreCase);
            if (path.EndsWith($"SourceGenerator{Path.DirectorySeparatorChar}README.md", StringComparison.OrdinalIgnoreCase))
            {
                Assert.Contains("Version=\"1.0.0\"", text, StringComparison.Ordinal);
            }
            AssertNoBrokenRelativeLinks(path, text);
        }
    }

    [Fact]
    public void ReleaseProcessAndRootReadme_ReflectConfiguredPackageMetadata()
    {
        var root = ProjectDependencyTests.RepoRoot();
        var readme = File.ReadAllText(Path.Combine(root, "README.md"));
        Assert.DoesNotContain("Repository URLs in package metadata", readme, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("trademark clearance", readme, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("provisional working name", readme, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("(Repository URLs in package metadata: done)", readme, StringComparison.Ordinal);
        Assert.DoesNotContain("pre-GA release candidate", readme, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("Pending before `1.0.0` GA:", readme, StringComparison.Ordinal);
        Assert.DoesNotContain("1.0.0-rc.5", readme, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("**Status: `1.0.0` (GA / stable).**", readme, StringComparison.Ordinal);
        Assert.Contains("2.0", readme, StringComparison.Ordinal);
        Assert.Contains("ready for publishing via the release workflow", readme, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("AsterPackages", readme, StringComparison.Ordinal);
        Assert.Contains("release.yml", readme, StringComparison.Ordinal);
        Assert.Contains("not yet published", readme, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("after maintainer approval", readme, StringComparison.Ordinal);

        const string nugetLoginSha = "8d196754b4036150537f80ac539e15c2f1028841";
        var changelog = File.ReadAllText(Path.Combine(root, "CHANGELOG.md"));
        Assert.Contains("## [Unreleased]", changelog, StringComparison.Ordinal);
        Assert.Contains("## [1.0.0] - 2026-12-08", changelog, StringComparison.Ordinal);
        Assert.Contains("First stable release on nuget.org (organization AsterPackages). Includes all changes since 1.0.0-rc.4 below.", changelog, StringComparison.Ordinal);
        Assert.DoesNotContain("1.0.0-rc.5", changelog, StringComparison.OrdinalIgnoreCase);
        Assert.Contains(nugetLoginSha, changelog, StringComparison.Ordinal);
        Assert.Contains("v1.2.0", changelog, StringComparison.Ordinal);
        Assert.DoesNotMatch(@"NuGet/login@v1(?![.\d])", changelog);

        var releaseDoc = File.ReadAllText(Path.Combine(root, "docs", "release", "release-process.md"));
        Assert.Contains("<Version>1.0.0</Version>", releaseDoc, StringComparison.Ordinal);
        Assert.DoesNotContain("1.0.0-rc.5", releaseDoc, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("icon.png", releaseDoc, StringComparison.Ordinal);
        Assert.Contains("RepositoryUrl", releaseDoc, StringComparison.Ordinal);
        Assert.Contains("PublishRepositoryUrl", releaseDoc, StringComparison.Ordinal);
        Assert.Contains("PackageProjectUrl", releaseDoc, StringComparison.Ordinal);
        Assert.Contains(RepoUrl, releaseDoc, StringComparison.Ordinal);
        Assert.Contains("Trusted Publishing", releaseDoc, StringComparison.Ordinal);
        Assert.Contains("AsterPackages", releaseDoc, StringComparison.Ordinal);
        Assert.Contains("NUGET_USER", releaseDoc, StringComparison.Ordinal);
        Assert.DoesNotContain("NUGET_API_KEY", releaseDoc, StringComparison.Ordinal);
        Assert.Contains(nugetLoginSha, releaseDoc, StringComparison.Ordinal);
        Assert.Contains("v1.2.0", releaseDoc, StringComparison.Ordinal);
        Assert.DoesNotMatch(@"NuGet/login@v1(?![.\d])", releaseDoc);
        Assert.Contains("partial-push", releaseDoc, StringComparison.OrdinalIgnoreCase);

        var publishGuide = File.ReadAllText(Path.Combine(root, "docs", "guide", "09-dong-goi-va-publish.md"));
        Assert.Contains("Trusted Publishing", publishGuide, StringComparison.Ordinal);
        Assert.Contains("AsterPackages", publishGuide, StringComparison.Ordinal);
        Assert.Contains("NUGET_USER", publishGuide, StringComparison.Ordinal);
        Assert.DoesNotContain("-p:RepositoryUrl=", publishGuide, StringComparison.Ordinal);
        Assert.DoesNotContain("secrets.NUGET_API_KEY", publishGuide, StringComparison.Ordinal);
        Assert.Contains(nugetLoginSha, publishGuide, StringComparison.Ordinal);
        Assert.Contains("v1.2.0", publishGuide, StringComparison.Ordinal);
        Assert.DoesNotMatch(@"NuGet/login@v1(?![.\d])", publishGuide);
        Assert.Contains("partial-push", publishGuide, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotMatch(@"(?ms)### A\.[^\r\n]*\r?\n.*?^\d+\.\s.*?^### B\.", publishGuide);

        var smokeScript = File.ReadAllText(Path.Combine(root, "eng", "scripts", "package-smoke.ps1"));
        Assert.Contains("Directory.Build.props", smokeScript, StringComparison.Ordinal);
        Assert.DoesNotContain("https://github.com/daoquan99/AsterPackages", smokeScript, StringComparison.Ordinal);
    }

    [Fact]
    public void ActiveGuideAndSiteDocs_UseVersion100_AndDropRc5Pins()
    {
        var root = ProjectDependencyTests.RepoRoot();
        var migrationGuide = File.ReadAllText(Path.Combine(root, "docs", "site", "articles", "migration-guide.md"));
        Assert.Contains("## Upgrading from `1.0.0-rc.4` to `1.0.0`", migrationGuide, StringComparison.Ordinal);
        Assert.DoesNotContain("1.0.0-rc.5", migrationGuide, StringComparison.OrdinalIgnoreCase);

        var activeDocs = Directory.GetFiles(Path.Combine(root, "docs", "guide"), "*.md", SearchOption.AllDirectories)
            .Concat(Directory.GetFiles(Path.Combine(root, "docs", "site", "articles"), "*.md", SearchOption.AllDirectories))
            .Append(Path.Combine(root, "docs", "site", "index.md"));

        foreach (var path in activeDocs)
        {
            var text = File.ReadAllText(path);
            Assert.DoesNotContain("1.0.0-rc.5", text, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("--prerelease", text, StringComparison.OrdinalIgnoreCase);
        }

        string[] packageRefPinnedDocs =
        [
            Path.Combine(root, "docs", "guide", "03-mediator.md"),
            Path.Combine(root, "docs", "guide", "04-mapping.md"),
            Path.Combine(root, "docs", "guide", "05-messaging.md"),
            Path.Combine(root, "docs", "guide", "06-outbox-inbox-sqlserver.md"),
            Path.Combine(root, "docs", "guide", "08-observability-health.md"),
            Path.Combine(root, "docs", "guide", "12-postgresql.md"),
            Path.Combine(root, "docs", "guide", "14-mongodb.md"),
            Path.Combine(root, "docs", "guide", "18-dapper.md"),
            Path.Combine(root, "docs", "site", "articles", "persistence-dapper.md"),
            Path.Combine(root, "docs", "site", "articles", "persistence-mongodb.md"),
            Path.Combine(root, "docs", "site", "articles", "persistence-postgresql.md"),
        ];

        foreach (var path in packageRefPinnedDocs)
        {
            var text = File.ReadAllText(path);
            Assert.Contains("Version=\"1.0.0\"", text, StringComparison.Ordinal);
        }
    }

    private static void AssertPngDimensions(string path, int expectedWidth, int expectedHeight)
    {
        Assert.True(File.Exists(path), $"Missing PNG asset: {path}");
        var bytes = File.ReadAllBytes(path);
        Assert.True(bytes.Length >= 24, $"Invalid PNG length: {path}");
        ReadOnlySpan<byte> signature = [0x89, 0x50, 0x4E, 0x47, 0x0D, 0x0A, 0x1A, 0x0A];
        Assert.True(bytes.AsSpan(0, 8).SequenceEqual(signature), $"Invalid PNG signature: {path}");
        Assert.Equal("IHDR", System.Text.Encoding.ASCII.GetString(bytes, 12, 4));
        var width = BinaryPrimitives.ReadInt32BigEndian(bytes.AsSpan(16, 4));
        var height = BinaryPrimitives.ReadInt32BigEndian(bytes.AsSpan(20, 4));
        Assert.Equal(expectedWidth, width);
        Assert.Equal(expectedHeight, height);
    }

    private static void AssertNoBrokenRelativeLinks(string path, string markdown)
    {
        foreach (Match match in MarkdownLinkRegex().Matches(markdown))
        {
            AssertAllowedPackageReadmeLink(path, match.Groups["url"].Value);
        }

        foreach (Match match in MarkdownReferenceLinkRegex().Matches(markdown))
        {
            AssertAllowedPackageReadmeLink(path, match.Groups["url"].Value);
        }
    }

    private static void AssertAllowedPackageReadmeLink(string path, string rawUrl)
    {
        var url = rawUrl.Trim().Trim('<', '>');
        Assert.True(
            url.StartsWith("https://", StringComparison.OrdinalIgnoreCase)
            || url.StartsWith('#'),
            $"{path}: non-HTTPS relative link '{url}' will break on nuget.org.");
    }

    [GeneratedRegex(@"\[[^\]]+\]\((?<url>[^)]+)\)")]
    private static partial Regex MarkdownLinkRegex();

    [GeneratedRegex(@"^\s*\[[^\]]+\]:\s*(?<url>\S+)", RegexOptions.Multiline)]
    private static partial Regex MarkdownReferenceLinkRegex();
}
