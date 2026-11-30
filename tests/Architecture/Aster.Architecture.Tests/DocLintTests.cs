using System.Text.RegularExpressions;

namespace Aster.Architecture.Tests;

public sealed partial class DocLintTests
{
    [Fact]
    public void DocLint_NoExactlyOnceClaims()
    {
        var root = ProjectDependencyTests.RepoRoot();
        var paths = new[] { Path.Combine(root, "README.md") }
            .Concat(Directory.GetFiles(Path.Combine(root, "src"), "README.md", SearchOption.AllDirectories));
        var site = Path.Combine(root, "docs", "site");
        if (Directory.Exists(site))
        {
            paths = paths.Concat(Directory.GetFiles(site, "*.md", SearchOption.AllDirectories));
        }

        var texts = paths.Select(p => (Path: p, Text: File.ReadAllText(p)))
            .Concat(Directory.GetFiles(Path.Combine(root, "src"), "*.cs", SearchOption.AllDirectories)
                .Where(p => !p.Split(Path.DirectorySeparatorChar).Any(s => s is "obj" or "bin"))
                .Select(p => (Path: p, Text: string.Join('\n', File.ReadLines(p).Where(l => l.TrimStart().StartsWith("///", StringComparison.Ordinal))))));
        foreach (var (path, text) in texts)
        {
            var violation = FindUnsupportedExactlyOnceClaim(text);
            Assert.True(violation is null, $"Unsupported delivery guarantee in {path}: {violation}");
        }
    }

    [Theory]
    [InlineData("ASTER provides at-least-once delivery, not exactly-once.")]
    [InlineData("Messaging is at-least-once (not exactly-once).")]
    [InlineData("ASTER never claims exactly-once delivery.")]
    [InlineData("This transport is not exactly-once.")]
    [InlineData("There is no exactly-once guarantee.")]
    [InlineData("ASTER does not guarantee exactly-once delivery.")]
    [InlineData("ASTER cannot provide an exactly-once guarantee.")]
    [InlineData("Unlike transactional brokers, ASTER does not offer exactly-once semantics.")]
    [InlineData("Hệ thống không hỗ trợ exactly-once.")]
    [InlineData("Hệ thống chưa hỗ trợ exactly-once.")]
    [InlineData("Messaging does not provide **exactly-once** semantics.")]
    [InlineData("Delivery is **not** `exactly-once`.")]
    public void DocLint_AllowsImmediateNegationBeforeExactlyOnce(string sample)
    {
        Assert.Null(FindUnsupportedExactlyOnceClaim(sample));
    }

    [Theory]
    [InlineData("Not only fast, it is exactly-once.")]
    [InlineData("Not only fast but also exactly-once delivery.")]
    [InlineData("Not fast it is exactly-once.")]
    [InlineData("No wonder it provides exactly-once.")]
    [InlineData("It is exactly-once, not at-least-once.")]
    [InlineData("Although it has no downtime, it guarantees exactly-once delivery.")]
    [InlineData("Not an exaggeration: ASTER delivers exactly-once.")]
    [InlineData("It is not slow; it provides exactly-once semantics.")]
    [InlineData("ASTER provides exactly-once delivery.")]
    [InlineData("While not exactly-once on transport A, transport B provides exactly-once.")]
    [InlineData("Không thể phủ nhận tốc độ, hệ thống hỗ trợ exactly-once.")]
    public void DocLint_RejectsUnsupportedOrDistantNegationExactlyOnce(string sample)
    {
        Assert.NotNull(FindUnsupportedExactlyOnceClaim(sample));
    }

    internal static string? FindUnsupportedExactlyOnceClaim(string text)
    {
        foreach (var rawSentence in SentenceSplit().Split(text))
        {
            if (string.IsNullOrWhiteSpace(rawSentence))
            {
                continue;
            }

            // Strip inline Markdown emphasis/code markers so **not** or `exactly-once` keeps natural word boundaries.
            var normalized = rawSentence.Replace("*", string.Empty, StringComparison.Ordinal)
                .Replace("`", string.Empty, StringComparison.Ordinal);

            foreach (Match match in ExactlyOnce().Matches(normalized))
            {
                var beforeMatch = normalized[..match.Index];
                var clauseBreak = beforeMatch.LastIndexOfAny([',', ';', ':', '—', '–', '(', ')', '[', ']']);
                var localPrefix = clauseBreak >= 0 ? beforeMatch[(clauseBreak + 1)..] : beforeMatch;

                if (!ImmediateNegationSuffix().IsMatch(localPrefix))
                {
                    return rawSentence.Trim();
                }
            }
        }

        return null;
    }

    [GeneratedRegex(@"[.!?\r\n]+", RegexOptions.CultureInvariant)]
    private static partial Regex SentenceSplit();

    [GeneratedRegex(@"exactly[\s-]*once", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex ExactlyOnce();

    [GeneratedRegex(
        @"(?:\b(?:not|never|no|cannot|can't|doesn't|don't|isn't|aren't|won't|neither|nor|without)\b|\b(?:không|chưa)\b)(?:\s+[\p{L}\p{N}'-]+){0,2}\s*$",
        RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex ImmediateNegationSuffix();
}
