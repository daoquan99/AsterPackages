// Proposed architecture tests for tests/Architecture/Aster.Architecture.Tests/ (test-plan-p6-p9 §6 & §R1 NIT17/NIT18).
// Coordinator moves this file into tests/Architecture/Aster.Architecture.Tests/ when applying release.yml & sign.yml to .github/workflows/
// and optionally exposes AsterReleaseBuild via <AssemblyMetadata Include="AsterReleaseBuild" Value="$(AsterReleaseBuild)" /> in
// tests/Architecture/Aster.Architecture.Tests/Aster.Architecture.Tests.csproj.

using System.Reflection;
using System.Text.RegularExpressions;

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
        var workflowsDir = Path.Combine(ProjectDependencyTests.RepoRoot(), ".github", "workflows");
        var files = Directory.GetFiles(workflowsDir, "*.yml", SearchOption.AllDirectories)
            .Concat(Directory.GetFiles(workflowsDir, "*.yaml", SearchOption.AllDirectories))
            .ToArray();

        Assert.NotEmpty(files);
        foreach (var file in files)
        {
            var text = File.ReadAllText(file);
            Assert.DoesNotMatch(SecretsInheritPattern(), text);
            Assert.DoesNotMatch(LiteralPasswordPattern(), text);
        }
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

        var failures = new List<string>();
        foreach (var csproj in ProjectDependencyTests.SrcProjects())
        {
            var name = Path.GetFileNameWithoutExtension(csproj);
            if (ProjectDependencyTests.RoslynComponents.Contains(name, StringComparer.Ordinal))
            {
                continue;
            }

            var unshippedPath = Path.Combine(Path.GetDirectoryName(csproj)!, "PublicAPI.Unshipped.txt");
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
                failures.Add($"{name}: PublicAPI.Unshipped.txt must be empty for release builds (found {nonTrivialLines.Length} entries).");
            }
        }

        Assert.True(failures.Count == 0, string.Join(Environment.NewLine, failures));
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
    private static partial Regex StrictSemVerPattern();
}
