using System.Text.Json;

namespace Aster.Architecture.Tests;

public sealed class DocPresenceTests
{
    private static readonly string[] DocFxArticles =
    [
        "getting-started.md",
        "mediator.md",
        "mapping.md",
        "source-generators.md",
        "messaging.md",
        "transports-rabbitmq.md",
        "transports-kafka.md",
        "transports-redis.md",
        "outbox-inbox.md",
        "persistence-postgresql.md",
        "persistence-mongodb.md",
        "serialization-newtonsoft.md",
        "retry-redelivery-dlq.md",
        "request-reply.md",
        "sagas.md",
        "observability.md",
        "health-checks.md",
        "security.md",
        "delivery-semantics.md",
        "migration-guide.md",
        "support-policy.md",
        "known-limitations.md",
    ];

    [Theory]
    [InlineData("README.md")]
    [InlineData("CHANGELOG.md")]
    [InlineData("SECURITY.md")]
    [InlineData("docs/specs/aster/tech-design-p6-p9.md")]
    [InlineData("docs/specs/aster/test-plan-p6-p9.md")]
    [InlineData("docs/api/api-review-checklist.md")]
    [InlineData("docs/security/security-review-checklist.md")]
    [InlineData("docs/release/release-process.md")]
    [InlineData("docs/release/signing.md")]
    [InlineData("docs/benchmarks/README.md")]
    [InlineData("docs/benchmarks/report-p10.md")]
    [InlineData("docs/site/docfx.json")]
    [InlineData("docs/site/index.md")]
    [InlineData("docs/site/toc.yml")]
    [InlineData("docs/site/articles/toc.yml")]
    public void DocPresence_RequiredDocsExist(string relativePath)
    {
        Assert.True(File.Exists(Path.Combine(ProjectDependencyTests.RepoRoot(), relativePath)), relativePath);
    }

    [Fact]
    public void DocPresence_All22DocFxArticlesExistAndAreListedInToc()
    {
        var root = ProjectDependencyTests.RepoRoot();
        var articlesDir = Path.Combine(root, "docs", "site", "articles");
        var tocPath = Path.Combine(articlesDir, "toc.yml");
        Assert.True(File.Exists(tocPath), "docs/site/articles/toc.yml is missing.");

        var tocContent = File.ReadAllText(tocPath);
        foreach (var article in DocFxArticles)
        {
            var fullPath = Path.Combine(articlesDir, article);
            Assert.True(File.Exists(fullPath), $"Missing DocFX article: docs/site/articles/{article}");
            Assert.Contains(article, tocContent, StringComparison.Ordinal);
        }
    }

    [Fact]
    public void DocPresence_DocFxConfig_ExcludesSourceGeneratorsAndTargetsNet10()
    {
        var configPath = Path.Combine(ProjectDependencyTests.RepoRoot(), "docs", "site", "docfx.json");
        Assert.True(File.Exists(configPath), "docs/site/docfx.json is missing.");

        using var doc = JsonDocument.Parse(File.ReadAllText(configPath));
        var metadata = doc.RootElement.GetProperty("metadata")[0];
        var props = metadata.GetProperty("properties");
        Assert.Equal("net10.0", props.GetProperty("TargetFramework").GetString());

        var excludeList = metadata.GetProperty("src")[0].GetProperty("exclude")
            .EnumerateArray()
            .Select(e => e.GetString())
            .ToArray();
        Assert.Contains(excludeList, e => e is not null && e.Contains("SourceGenerator", StringComparison.Ordinal));
    }
}
