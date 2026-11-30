namespace Aster.Architecture.Tests;

public sealed class DocPresenceTests
{
    [Theory]
    [InlineData("README.md")]
    [InlineData("CHANGELOG.md")]
    [InlineData("docs/specs/aster/tech-design-p6-p9.md")]
    [InlineData("docs/specs/aster/test-plan-p6-p9.md")]
    public void DocPresence_RequiredDocsExist(string relativePath)
    {
        // Only documents that already exist at Wave 0. Wave 4 extends this list with SECURITY.md and the
        // site/support/release documents of tech-design-p6-p9 §6.5/§6.6.
        Assert.True(File.Exists(Path.Combine(ProjectDependencyTests.RepoRoot(), relativePath)), relativePath);
    }
}
