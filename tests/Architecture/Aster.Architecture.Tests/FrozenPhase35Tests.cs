using System.Security.Cryptography;

namespace Aster.Architecture.Tests;

public sealed class FrozenPhase35Tests
{
    [Fact]
    public void FrozenPhase35Tests_Unchanged()
    {
        var root = ProjectDependencyTests.RepoRoot();
        var manifest = Path.Combine(root, "eng", "frozen-tests.sha256");
        Assert.True(File.Exists(manifest), "Wave 0 must freeze the existing Phase 3-5 test files.");
        var entries = File.ReadAllLines(manifest).Where(l => !string.IsNullOrWhiteSpace(l) && !l.StartsWith('#')).ToArray();
        Assert.NotEmpty(entries);
        foreach (var entry in entries)
        {
            var parts = entry.Split("  ", 2, StringSplitOptions.None);
            Assert.Equal(2, parts.Length);
            var path = Path.GetFullPath(Path.Combine(root, parts[1]));
            Assert.StartsWith(root + Path.DirectorySeparatorChar, path, StringComparison.OrdinalIgnoreCase);
            Assert.True(File.Exists(path), $"Frozen test removed: {parts[1]}");
            Assert.Equal(parts[0], Convert.ToHexString(SHA256.HashData(File.ReadAllBytes(path))).ToLowerInvariant());
        }
    }
}
