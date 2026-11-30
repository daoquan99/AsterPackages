using System.Text.RegularExpressions;

namespace Aster.Mapping.SourceGenerator.Tests.Snapshots;

/// <summary>
/// Snapshot comparison (test-plan-p6-p9 §5.3): <c>Snapshots/&lt;Test&gt;.verified.cs.txt</c>, line endings normalised and the
/// generator version in <c>[GeneratedCode]</c> replaced by <c>&lt;version&gt;</c>. A mismatch writes
/// <c>&lt;Test&gt;.received.cs.txt</c> and fails; updating a snapshot is a manual, reviewed step. The <c>.txt</c> suffix keeps
/// the snapshots out of the test project's compile items (the csproj is owned by W0 and cannot add an exclusion).
/// </summary>
internal static partial class SnapshotAssert
{
    public static void Matches(string testName, string actual)
    {
        var directory = GeneratorHarness.SourceDirectory();
        var verifiedPath = Path.Combine(directory, testName + ".verified.cs.txt");
        var receivedPath = Path.Combine(directory, testName + ".received.cs.txt");
        var normalized = Normalize(actual);

        var expected = File.Exists(verifiedPath) ? Normalize(File.ReadAllText(verifiedPath)) : null;
        if (!string.Equals(expected, normalized, StringComparison.Ordinal))
        {
            File.WriteAllText(receivedPath, normalized);
            Assert.Fail(expected is null
                ? $"Snapshot '{testName}' does not exist; review '{receivedPath}' and rename it to '.verified.cs.txt'."
                : $"Snapshot '{testName}' differs; review '{receivedPath}'.");
        }

        if (File.Exists(receivedPath))
        {
            File.Delete(receivedPath);
        }
    }

    public static string Normalize(string text) =>
        VersionPattern().Replace(text.Replace("\r\n", "\n", StringComparison.Ordinal), "GeneratedCode(\"Aster.Mapping.SourceGenerator\", \"<version>\")");

    [GeneratedRegex("GeneratedCode\\(\"Aster\\.Mapping\\.SourceGenerator\", \"[^\"]*\"\\)")]
    private static partial Regex VersionPattern();
}
