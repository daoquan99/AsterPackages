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
            foreach (var sentence in Regex.Split(text, @"[.!?\r\n]+"))
            {
                Assert.False(ExactlyOnce().IsMatch(sentence) && !Negation().IsMatch(sentence), $"Unsupported delivery guarantee in {path}: {sentence}");
            }
        }
    }

    [GeneratedRegex(@"exactly[\s-]*once", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex ExactlyOnce();

    [GeneratedRegex(@"\b(not|never|no|does not|cannot)\b|không|chưa", RegexOptions.IgnoreCase | RegexOptions.CultureInvariant)]
    private static partial Regex Negation();
}
