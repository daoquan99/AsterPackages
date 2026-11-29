namespace Aster.Architecture.Tests;

public sealed class DocPresenceTests
{
    [Theory]
    [InlineData("README.md")]
    [InlineData("CHANGELOG.md")]
    [InlineData("SECURITY.md")]
    [InlineData("docs/specs/aster/tech-design-p6-p9.md")]
    [InlineData("docs/specs/aster/test-plan-p6-p9.md")]
    public void DocPresence_RequiredDocsExist(string relativePath)
    {
        // Wave 4 extends this list with the new site, support and release documents.
        Assert.True(File.Exists(Path.Combine(ProjectDependencyTests.RepoRoot(), relativePath)), relativePath);
    }
}
