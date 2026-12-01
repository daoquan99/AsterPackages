// Architecture tests for release workflows, action SHA pinning, and API baseline enforcement
// (test-plan-p6-p9 §6 & §R1 NIT17/NIT18; tech-design-p6-p9 §6.1).

using System.Reflection;
using System.Text.RegularExpressions;
using System.Xml.Linq;

namespace Aster.Architecture.Tests;

public sealed partial class ReleaseWorkflowAndApiBaselineTests
{
    internal const string StrictSemVerRegex =
        @"^(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(-((0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*)(\.(0|[1-9][0-9]*|[0-9]*[A-Za-z-][0-9A-Za-z-]*))*))?$";

    [Fact]
    public void Workflow_Release_VersionOnlyViaEnv_SemVerValidated()
    {
        var path = Path.Combine(ProjectDependencyTests.RepoRoot(), ".github", "workflows", "release.yml");
        Assert.True(File.Exists(path), "Missing .github/workflows/release.yml");

        var yaml = File.ReadAllText(path);

        // Must trigger strictly via workflow_dispatch with dry_run defaulting to true.
        Assert.Matches(@"(?m)^on:\s*\r?\n\s+workflow_dispatch:", yaml);
        Assert.DoesNotMatch(@"(?m)^\s*(push|pull_request|release|schedule):", yaml);
        Assert.Matches(@"(?ms)dry_run:.*?default:\s*true", yaml);

        // inputs.version must only pass via env: ASTER_VERSION and never be interpolated into run: (single or multiline).
        Assert.Contains("ASTER_VERSION: ${{ inputs.version }}", yaml, StringComparison.Ordinal);
        var versionExprLines = yaml.Split('\n')
            .Select(l => l.TrimEnd('\r'))
            .Where(l => InputsVersionExpression().IsMatch(l))
            .ToArray();
        Assert.NotEmpty(versionExprLines);
        Assert.All(versionExprLines, line =>
            Assert.Matches(@"^\s*ASTER_VERSION:\s*\$\{\{\s*inputs\.version\s*\}\}\s*(#.*)?$", line));

        Assert.Contains(StrictSemVerRegex, yaml, StringComparison.Ordinal);
    }

    [Fact]
    public void Workflow_NoSecretsInherit()
    {
        var files = GetWorkflowFiles();

        Assert.NotEmpty(files);
        foreach (var file in files)
        {
            var text = File.ReadAllText(file);
            Assert.DoesNotMatch(SecretsInheritPattern(), text);
            Assert.DoesNotMatch(LiteralPasswordPattern(), text);
        }
    }

    [Fact]
    public void Workflow_UsesActions_PinnedToNonZeroCommitSha()
    {
        var root = ProjectDependencyTests.RepoRoot();
        var files = GetWorkflowFiles();

        Assert.NotEmpty(files);
        var failures = new List<string>();
        var usesCount = 0;

        foreach (var file in files)
        {
            var rel = Path.GetRelativePath(root, file).Replace('\\', '/');
            var lines = File.ReadAllLines(file);
            for (var i = 0; i < lines.Length; i++)
            {
                var line = lines[i];
                var match = UsesLinePattern().Match(line);
                if (!match.Success)
                {
                    continue;
                }

                usesCount++;
                var target = match.Groups["target"].Value.Trim();
                if (!IsValidUsesTarget(target, root, out var reason))
                {
                    failures.Add($"{rel}:{i + 1}: '{target}' — {reason}");
                }
            }
        }

        Assert.True(usesCount > 0, "Expected at least one 'uses:' reference in .github/workflows/*.yml.");
        Assert.True(failures.Count == 0, string.Join(Environment.NewLine, failures));
    }

    [Theory]
    [InlineData("actions/checkout@11d5960a326750d5838078e36cf38b85af677262", true)]
    [InlineData("actions/setup-dotnet@67a3573c9a986a3f9c594539f4ab511d57bb3ce9", true)]
    [InlineData("./.github/workflows/ci.yml", true)]
    [InlineData("./.github/workflows/does-not-exist.yml", false)]
    [InlineData("actions/checkout@0000000000000000000000000000000000000000", false)]
    [InlineData("actions/checkout@v4", false)]
    [InlineData("actions/checkout@v4.4.0", false)]
    [InlineData("actions/checkout@11d5960a326750d5838078e36cf38b85af67726", false)]
    [InlineData("actions/checkout@11D5960A326750D5838078E36CF38B85AF677262", false)]
    public void UsesTargetValidation_RejectsZeroShaAndTags_AcceptsVerifiedSha(string target, bool shouldBeValid)
    {
        var valid = IsValidUsesTarget(target, ProjectDependencyTests.RepoRoot(), out _);
        Assert.Equal(shouldBeValid, valid);
    }

    [Theory]
    [InlineData("secrets:\n  ASTER_SIGNING_CERT_PASSWORD:\n    required: false", false)]
    [InlineData("inputs:\n  cert_password:\n    description: 'Cert password'\n    required: false\n    type: string", false)]
    [InlineData("env:\n  ASTER_SIGNING_CERT_PASSWORD: ${{ secrets.ASTER_SIGNING_CERT_PASSWORD }}", false)]
    [InlineData("env:\n  DB_PASSWORD: \"${{ secrets.DB_PASSWORD }}\"", false)]
    [InlineData("password: required", false)]
    [InlineData("password: type", false)]
    [InlineData("password: description", false)]
    [InlineData("password:\n  required: false", false)]
    [InlineData("password: secret123", true)]
    [InlineData("ASTER_SIGNING_CERT_PASSWORD: \"my-secret-pass\"", true)]
    [InlineData("db_password: 'hunter2'", true)]
    [InlineData("password: required123", true)]
    public void LiteralPasswordPattern_MatchesOnlyLiteralPasswords_AndIgnoresSafeYaml(string sampleYaml, bool shouldMatch)
    {
        var matched = LiteralPasswordPattern().IsMatch(sampleYaml);
        Assert.Equal(shouldMatch, matched);
    }

    [Theory]
    [InlineData("secrets:\n  ASTER_SIGNING_CERT_PASSWORD: ${{ secrets.ASTER_SIGNING_CERT_PASSWORD }}", false)]
    [InlineData("uses: ./.github/workflows/sign.yml\nsecrets: inherit", true)]
    [InlineData("secrets:\n  inherit", true)]
    public void SecretsInheritPattern_DetectsOnlyInherit(string sampleYaml, bool shouldMatch)
    {
        var matched = SecretsInheritPattern().IsMatch(sampleYaml);
        Assert.Equal(shouldMatch, matched);
    }

    [Theory]
    [InlineData("0.1.0", true)]
    [InlineData("1.0.0", true)]
    [InlineData("1.0.0-rc.1", true)]
    [InlineData("0.1.0-preview.1", true)]
    [InlineData("10.20.30-alpha.0.beta-1", true)]
    [InlineData("1.0.0-0a", true)]
    [InlineData("01.0.0", false)]
    [InlineData("1.02.0", false)]
    [InlineData("1.0.03", false)]
    [InlineData("1.0.0-", false)]
    [InlineData("1.0.0-.rc", false)]
    [InlineData("1.0.0-rc.", false)]
    [InlineData("1.0.0-rc..1", false)]
    [InlineData("1.0.0-01", false)]
    [InlineData("1.0.0-rc.01", false)]
    [InlineData("1.0", false)]
    [InlineData("v1.0.0", false)]
    [InlineData("1.0.0+build.1", false)]
    public void StrictSemVerPattern_ValidatesVersionStrictly(string version, bool shouldMatch)
    {
        var matched = StrictSemVerPattern().IsMatch(version);
        Assert.Equal(shouldMatch, matched);
    }

    [Fact]
    public void Workflow_SinglePackJob_PublishVerifiesSha256AndSbom()
    {
        var path = Path.Combine(ProjectDependencyTests.RepoRoot(), ".github", "workflows", "release.yml");
        Assert.True(File.Exists(path), "Missing .github/workflows/release.yml");

        var yaml = File.ReadAllText(path);

        Assert.Single(DotnetPackCommand().Matches(yaml));
        Assert.Contains("AsterReleaseBuild=true", yaml, StringComparison.Ordinal);
        Assert.Contains("SHA256SUMS", yaml, StringComparison.Ordinal);
        Assert.Contains("manifest.spdx.json", yaml, StringComparison.Ordinal);
        Assert.Contains("environment: nuget-release", yaml, StringComparison.Ordinal);
        Assert.Contains("refs/heads/main", yaml, StringComparison.Ordinal);
        Assert.Contains("!inputs.dry_run", yaml, StringComparison.Ordinal);
        Assert.Contains("v3-flatcontainer", yaml, StringComparison.Ordinal);
        Assert.DoesNotContain("dotnet package search", yaml, StringComparison.Ordinal);
        Assert.Contains("--skip-duplicate", yaml, StringComparison.Ordinal);
    }

    [Fact]
    public void Workflow_Sign_IsPlaceholderWithIfFalse_NoLiteralSecrets()
    {
        var path = Path.Combine(ProjectDependencyTests.RepoRoot(), ".github", "workflows", "sign.yml");
        Assert.True(File.Exists(path), "Missing .github/workflows/sign.yml");

        var yaml = File.ReadAllText(path);

        Assert.Contains("workflow_call:", yaml, StringComparison.Ordinal);
        Assert.Contains("workflow_dispatch:", yaml, StringComparison.Ordinal);
        Assert.Matches(@"(?m)^permissions:\s*\r?\n\s+contents:\s*read", yaml);
        Assert.Matches(@"(?m)^\s+if:\s*false\b", yaml);
        Assert.Contains("ASTER_SIGNING_CERT_BASE64", yaml, StringComparison.Ordinal);
        Assert.Contains("ASTER_SIGNING_CERT_PASSWORD", yaml, StringComparison.Ordinal);
        Assert.DoesNotMatch(SecretsInheritPattern(), yaml);
        Assert.DoesNotMatch(LiteralPasswordPattern(), yaml);
    }

    [Fact]
    public void PublicApi_UnshippedEmpty_OnlyWhenReleaseBuild()
    {
        var releaseFlag = typeof(ReleaseWorkflowAndApiBaselineTests).Assembly
            .GetCustomAttributes<AssemblyMetadataAttribute>()
            .FirstOrDefault(a => string.Equals(a.Key, "AsterReleaseBuild", StringComparison.Ordinal))
            ?.Value;

        if (!string.Equals(releaseFlag, "true", StringComparison.OrdinalIgnoreCase))
        {
            // NIT17: Only enforced during release builds (-p:AsterReleaseBuild=true) so rc.1 -> rc.2 work is not blocked in regular CI.
            return;
        }

        AssertPublicApiUnshippedIsEmpty();
    }

    internal static void AssertPublicApiUnshippedIsEmpty()
    {
        var failures = new List<string>();
        foreach (var csproj in ProjectDependencyTests.SrcProjects())
        {
            var name = Path.GetFileNameWithoutExtension(csproj);
            if (ProjectDependencyTests.RoslynComponents.Contains(name, StringComparer.Ordinal))
            {
                continue;
            }

            var dir = Path.GetDirectoryName(csproj)!;
            var shippedPath = Path.Combine(dir, "PublicAPI.Shipped.txt");
            var unshippedPath = Path.Combine(dir, "PublicAPI.Unshipped.txt");

            if (!File.Exists(shippedPath))
            {
                failures.Add($"{name}: missing PublicAPI.Shipped.txt");
            }

            if (!File.Exists(unshippedPath))
            {
                failures.Add($"{name}: missing PublicAPI.Unshipped.txt");
                continue;
            }

            var nonTrivialLines = File.ReadAllLines(unshippedPath)
                .Select(l => l.Trim())
                .Where(l => !string.IsNullOrWhiteSpace(l) && !l.Equals("#nullable enable", StringComparison.Ordinal))
                .ToArray();

            if (nonTrivialLines.Length > 0)
            {
                failures.Add($"{name}: PublicAPI.Unshipped.txt must contain only '#nullable enable' (found {nonTrivialLines.Length} entries).");
            }
        }

        Assert.True(failures.Count == 0, string.Join(Environment.NewLine, failures));
    }

    private static string[] GetWorkflowFiles()
    {
        var workflowsDir = Path.Combine(ProjectDependencyTests.RepoRoot(), ".github", "workflows");
        return Directory.GetFiles(workflowsDir, "*.yml", SearchOption.AllDirectories)
            .Concat(Directory.GetFiles(workflowsDir, "*.yaml", SearchOption.AllDirectories))
            .ToArray();
    }

    private static bool IsValidUsesTarget(string target, string repoRoot, out string reason)
    {
        if (target.StartsWith("./", StringComparison.Ordinal))
        {
            var localPath = Path.GetFullPath(Path.Combine(repoRoot, target[2..]));
            if (!localPath.StartsWith(repoRoot + Path.DirectorySeparatorChar, StringComparison.OrdinalIgnoreCase)
                || !File.Exists(localPath))
            {
                reason = "local workflow path does not exist";
                return false;
            }

            reason = string.Empty;
            return true;
        }

        var shaMatch = ExternalActionShaPattern().Match(target);
        if (!shaMatch.Success)
        {
            reason = "must be pinned to a 40-char lowercase hex commit SHA";
            return false;
        }

        var sha = shaMatch.Groups["sha"].Value;
        if (sha == "0000000000000000000000000000000000000000")
        {
            reason = "placeholder all-zero commit SHA is forbidden";
            return false;
        }

        reason = string.Empty;
        return true;
    }

    [GeneratedRegex(@"\bdotnet\s+pack\b")]
    private static partial Regex DotnetPackCommand();

    [GeneratedRegex(@"\$\{\{\s*inputs\.version\s*\}\}")]
    private static partial Regex InputsVersionExpression();

    [GeneratedRegex(@"secrets:\s*inherit")]
    private static partial Regex SecretsInheritPattern();

    [GeneratedRegex(@"(?im)password:[ \t]*['""]?(?!\$\{\{|(?:required|type|description)\b)[A-Za-z0-9!@#$%^&*_-]{3,}")]
    private static partial Regex LiteralPasswordPattern();

    [GeneratedRegex(StrictSemVerRegex)]
    internal static partial Regex StrictSemVerPattern();

    [GeneratedRegex(@"^\s*(?:-\s*)?uses:\s*(?<target>[^#\s]+)(?:\s+#.*)?$")]
    private static partial Regex UsesLinePattern();

    [GeneratedRegex(@"^[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_./-]+)?@(?<sha>[0-9a-f]{40})$")]
    private static partial Regex ExternalActionShaPattern();
}

public sealed class PublicApiShippedBaselineTests
{
    [Fact]
    public void PublicApi_UnshippedEmpty_WhenNotPreview()
    {
        var propsPath = Path.Combine(ProjectDependencyTests.RepoRoot(), "Directory.Build.props");
        Assert.True(File.Exists(propsPath), "Missing Directory.Build.props");

        var version = XDocument.Load(propsPath)
            .Descendants("Version")
            .FirstOrDefault()
            ?.Value.Trim();

        Assert.False(string.IsNullOrWhiteSpace(version), "Directory.Build.props <Version> must be set.");
        Assert.Matches(ReleaseWorkflowAndApiBaselineTests.StrictSemVerPattern(), version);

        if (version.Contains("-preview", StringComparison.OrdinalIgnoreCase))
        {
            return;
        }

        ReleaseWorkflowAndApiBaselineTests.AssertPublicApiUnshippedIsEmpty();
    }
}
