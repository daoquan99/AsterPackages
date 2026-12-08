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
    [InlineData("actions/upload-artifact@ea165f8d65b6e75b540449e92b4886f43607fa02", true)]
    [InlineData("actions/download-artifact@d3f86a106a0bac45b974a628896c90dbdf5c8093", true)]
    [InlineData("NuGet/login@8d196754b4036150537f80ac539e15c2f1028841", true)]
    [InlineData("NuGet/login@v1.2.0", false)]
    [InlineData("./.github/workflows/ci.yml", true)]
    [InlineData("./.github/workflows/does-not-exist.yml", false)]
    [InlineData("./.github/workflows/../README.md", false)]
    [InlineData("./README.md", false)]
    [InlineData("actions/checkout@0000000000000000000000000000000000000000", false)]
    [InlineData("actions/checkout@v4", false)]
    [InlineData("actions/checkout@v4.4.0", false)]
    [InlineData("actions/checkout@11d5960a326750d5838078e36cf38b85af67726", false)]
    [InlineData("actions/checkout@11D5960A326750D5838078E36CF38B85AF677262", false)]
    [InlineData("evil-fork/checkout@11d5960a326750d5838078e36cf38b85af677262", false)]
    [InlineData("actions/checkout@67a3573c9a986a3f9c594539f4ab511d57bb3ce9", false)]
    [InlineData("actions/checkout@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", false)]
    [InlineData("some-org/some-action@aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", false)]
    [InlineData("actions/checkout/subpath@11d5960a326750d5838078e36cf38b85af677262", false)]
    public void UsesTargetValidation_RejectsZeroShaTagsAndUnallowlistedForks_AcceptsAllowlistedActionSha(string target, bool shouldBeValid)
    {
        var valid = IsValidUsesTarget(target, ProjectDependencyTests.RepoRoot(), out _);
        Assert.Equal(shouldBeValid, valid);
    }

    [Fact]
    public void Workflow_ForbidsDangerousTriggers_PullRequestTargetAndWorkflowRun()
    {
        var root = ProjectDependencyTests.RepoRoot();
        var files = GetWorkflowFiles();

        Assert.NotEmpty(files);
        var failures = new List<string>();
        foreach (var file in files)
        {
            var rel = Path.GetRelativePath(root, file).Replace('\\', '/');
            foreach (var violation in FindDangerousTriggers(File.ReadAllText(file)))
            {
                failures.Add($"{rel}: {violation}");
            }
        }

        Assert.True(failures.Count == 0, string.Join(Environment.NewLine, failures));
    }

    [Theory]
    [InlineData("on:\n  push:\n    branches: [main]", false)]
    [InlineData("on:\n  workflow_dispatch:\n    inputs:\n      version:\n        type: string", false)]
    [InlineData("on:\n  push:\n    branches: [feature/workflow_run-test]", false)]
    [InlineData("# on:\n#   pull_request_target:\non:\n  pull_request:", false)]
    [InlineData("on:\n  pull_request_target:", true)]
    [InlineData("on:\n  pull_request_target:\n    types: [opened, synchronize]", true)]
    [InlineData("on:\n  workflow_run:\n    workflows: [\"ci\"]\n    types: [completed]", true)]
    [InlineData("on: pull_request_target", true)]
    [InlineData("on: workflow_run", true)]
    [InlineData("on: [push, pull_request_target]", true)]
    [InlineData("on: [push, workflow_run]", true)]
    [InlineData("on:\n  [\n    push,\n    pull_request_target\n  ]", true)]
    [InlineData("on:\n  'workflow_run':", true)]
    [InlineData("on:\n- push\n- workflow_run", true)]
    public void DangerousTriggerDetection_RejectsPullRequestTargetAndWorkflowRun_AllowsSafeTriggers(string sampleYaml, bool shouldReject)
    {
        var violations = FindDangerousTriggers(sampleYaml);
        Assert.Equal(shouldReject, violations.Count > 0);
    }

    [Fact]
    public void Workflow_NoRunExpressionInterpolation()
    {
        var root = ProjectDependencyTests.RepoRoot();
        var files = GetWorkflowFiles();

        Assert.NotEmpty(files);
        var failures = new List<string>();
        foreach (var file in files)
        {
            var rel = Path.GetRelativePath(root, file).Replace('\\', '/');
            foreach (var violation in FindRunInterpolationViolations(File.ReadAllText(file)))
            {
                failures.Add($"{rel}: {violation}");
            }
        }

        Assert.True(failures.Count == 0, string.Join(Environment.NewLine, failures));
    }

    [Theory]
    [InlineData("steps:\n  - env:\n      ASTER_VERSION: ${{ inputs.version }}\n    run: dotnet build -p:Version=\"$ASTER_VERSION\"", false)]
    [InlineData("steps:\n  - name: Safe pwsh\n    shell: pwsh\n    run: |\n      $v = $env:ASTER_VERSION\n      Write-Host $v\n    env:\n      ASTER_VERSION: ${{ inputs.version }}", false)]
    [InlineData("# - run: echo ${{ inputs.version }}\nsteps:\n  - run: echo ok", false)]
    [InlineData("on:\n  workflow_dispatch:\n    inputs:\n      dry_run:\n        type: boolean\njobs:\n  p:\n    if: ${{ !inputs.dry_run }}\n    steps:\n      - run: echo ok", false)]
    [InlineData("steps:\n  - name: Sibling if after run block\n    run: |\n      echo ok\n    if: ${{ !inputs.dry_run }}", false)]
    [InlineData("steps:\n  - name: Sibling if after inline run\n    run: echo ok\n    if: ${{ !inputs.dry_run }}", false)]
    [InlineData("steps:\n  - run: echo ${{ inputs.version }}", true)]
    [InlineData("steps:\n  - name: Bad inline\n    run: dotnet build -p:Version=\"${{ inputs.version }}\"", true)]
    [InlineData("steps:\n  - name: Bad block\n    shell: bash\n    run: |\n      set -euo pipefail\n      echo \"${{ inputs.version }}\"", true)]
    [InlineData("steps:\n  - name: Shell comment inside run block\n    run: |\n      # ${{ github.event.pull_request.title }}\n      echo ok", true)]
    [InlineData("steps:\n  - name: Bad block after blank line\n    run: |-\n      echo ok\n\n      echo ${{ github.head_ref }}", true)]
    [InlineData("steps:\n  - name: Bad folded block\n    run: >\n      echo ${{ github.event.pull_request.title }}", true)]
    [InlineData("steps:\n  - name: Bad multiline plain\n    run:\n      echo ${{ inputs.version }}", true)]
    [InlineData("steps:\n  - name: Non-header dot after pipe\n    run: |.\n      echo ${{ inputs.version }}", true)]
    public void RunInterpolationDetection_RejectsExpressionsInSingleLineAndBlockRun_AllowsEnvAndComments(string sampleYaml, bool shouldReject)
    {
        var violations = FindRunInterpolationViolations(sampleYaml);
        Assert.Equal(shouldReject, violations.Count > 0);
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
    public void Workflow_ForbidsWriteAllPermissions()
    {
        var root = ProjectDependencyTests.RepoRoot();
        var files = GetWorkflowFiles();

        Assert.NotEmpty(files);
        var failures = new List<string>();
        foreach (var file in files)
        {
            var rel = Path.GetRelativePath(root, file).Replace('\\', '/');
            var lines = File.ReadAllLines(file);
            for (var i = 0; i < lines.Length; i++)
            {
                if (lines[i].Contains("write-all", StringComparison.OrdinalIgnoreCase))
                {
                    failures.Add($"{rel}:{i + 1}: forbidden 'write-all' permission/token");
                }
            }
        }

        Assert.True(failures.Count == 0, string.Join(Environment.NewLine, failures));
    }

    [Theory]
    [InlineData("permissions:\n  id-token: write", true)]
    [InlineData("permissions:\n  'id-token': write", true)]
    [InlineData("permissions:\n  \"id-token\": \"write\"", true)]
    [InlineData("permissions:\n  id-token: 'write'", true)]
    [InlineData("permissions:\n  \"id-token\": 'write'", true)]
    [InlineData("permissions: { contents: read, id-token: write }", true)]
    [InlineData("permissions: {contents: read, 'id-token': \"write\"}", true)]
    [InlineData("permissions:\n  id-token: read", false)]
    [InlineData("permissions:\n  'id-token': 'none'", false)]
    [InlineData("permissions:\n  id-token: write-all", false)]
    [InlineData("# permissions:\n#   id-token: write\npermissions:\n  contents: read", false)]
    public void IdTokenWriteDetection_ToleratesQuotesAndFlowMappings_IgnoresCommentsAndRead(string sampleYaml, bool shouldMatch)
    {
        var matches = FindIdTokenWriteLines(sampleYaml);
        Assert.Equal(shouldMatch, matches.Count > 0);
    }

    [Fact]
    public void Workflow_SinglePackJob_PublishVerifiesSha256AndSbom()
    {
        var root = ProjectDependencyTests.RepoRoot();
        var path = Path.Combine(root, ".github", "workflows", "release.yml");
        Assert.True(File.Exists(path), "Missing .github/workflows/release.yml");

        var yaml = File.ReadAllText(path);

        Assert.Single(DotnetPackCommand().Matches(yaml));
        Assert.Contains("AsterReleaseBuild=true", yaml, StringComparison.Ordinal);
        Assert.Contains("SHA256SUMS", yaml, StringComparison.Ordinal);
        Assert.Contains("manifest.spdx.json", yaml, StringComparison.Ordinal);
        Assert.Contains("environment: nuget-release", yaml, StringComparison.Ordinal);
        Assert.Contains("v3-flatcontainer", yaml, StringComparison.Ordinal);
        Assert.DoesNotContain("dotnet package search", yaml, StringComparison.Ordinal);
        Assert.Contains("--skip-duplicate", yaml, StringComparison.Ordinal);

        var sbomScriptPath = Path.Combine(root, "eng", "scripts", "sbom.ps1");
        Assert.True(File.Exists(sbomScriptPath), "Missing eng/scripts/sbom.ps1");
        var sbomScript = File.ReadAllText(sbomScriptPath);
        Assert.Contains("$snupkgs", sbomScript, StringComparison.Ordinal);
        Assert.Contains("$manifestFileHashes[$spkg.Name]", sbomScript, StringComparison.Ordinal);
        Assert.Contains("$nupkgs.Count + $snupkgs.Count", sbomScript, StringComparison.Ordinal);
    }

    [Fact]
    public void Workflow_Publish_UsesOidcTrustedPublishing_AndGuardsPropsVersion()
    {
        var root = ProjectDependencyTests.RepoRoot();
        var files = GetWorkflowFiles();
        Assert.NotEmpty(files);

        foreach (var file in files)
        {
            var rel = Path.GetRelativePath(root, file).Replace('\\', '/');
            var text = File.ReadAllText(file);
            Assert.DoesNotContain("secrets.NUGET_API_KEY", text, StringComparison.Ordinal);

            if (!string.Equals(rel, ".github/workflows/release.yml", StringComparison.OrdinalIgnoreCase))
            {
                var otherIdTokenLines = FindIdTokenWriteLines(text);
                Assert.True(
                    otherIdTokenLines.Count == 0,
                    $"{rel}: id-token: write is forbidden outside .github/workflows/release.yml publish job (lines: {string.Join(", ", otherIdTokenLines.Select(m => m.LineNumber))}).");
            }
        }

        var path = Path.Combine(root, ".github", "workflows", "release.yml");
        var yaml = File.ReadAllText(path);

        var (publishStartLine, publishEndLine, publishSection) = ExtractJobSection(yaml, "publish");
        var idTokenLines = FindIdTokenWriteLines(yaml);
        Assert.Single(idTokenLines);
        Assert.True(
            idTokenLines[0].LineNumber > publishStartLine && idTokenLines[0].LineNumber < publishEndLine,
            $"id-token: write (line {idTokenLines[0].LineNumber}) must be scoped exclusively inside release.yml publish job (lines {publishStartLine + 1}..{publishEndLine - 1}).");

        Assert.Single(FindIdTokenWriteLines(publishSection));

        var publishIfExpr = ExtractJobIfExpression(publishSection);
        Assert.False(string.IsNullOrWhiteSpace(publishIfExpr), "publish job must declare an 'if:' guard.");
        Assert.Contains("refs/heads/main", publishIfExpr, StringComparison.Ordinal);
        Assert.Contains("!inputs.dry_run", publishIfExpr, StringComparison.Ordinal);
        Assert.Matches(@"github\.ref\s*==\s*['""]refs/heads/main['""]", publishIfExpr);
        Assert.Contains("&&", publishIfExpr, StringComparison.Ordinal);

        var checkoutStep = ExtractPublishCheckoutStep(publishSection);
        Assert.False(string.IsNullOrWhiteSpace(checkoutStep), "publish job must include an actions/checkout step.");
        Assert.Matches(@"(?m)^\s+persist-credentials:\s*false\b", checkoutStep);
        Assert.Matches(@"(?m)^\s+sparse-checkout:\s*Directory\.Build\.props\b", checkoutStep);
        Assert.Matches(@"(?m)^\s+sparse-checkout-cone-mode:\s*false\b", checkoutStep);

        Assert.Contains("NuGet/login@8d196754b4036150537f80ac539e15c2f1028841", publishSection, StringComparison.Ordinal);
        Assert.Contains("id: nuget-login", publishSection, StringComparison.Ordinal);
        Assert.Contains("vars.NUGET_USER", publishSection, StringComparison.Ordinal);
        Assert.Contains("steps.nuget-login.outputs.NUGET_API_KEY", publishSection, StringComparison.Ordinal);
        Assert.Contains("https://api.nuget.org/v3/index.json", publishSection, StringComparison.Ordinal);
        Assert.Contains("--skip-duplicate", publishSection, StringComparison.Ordinal);
        Assert.Contains("Directory.Build.props", publishSection, StringComparison.Ordinal);
        Assert.Contains("$sbomSums[$spkg.Name]", publishSection, StringComparison.Ordinal);
        Assert.Contains("artifacts/*.snupkg", yaml, StringComparison.Ordinal);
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
        if (!IsAsterReleaseBuild(GetAsterReleaseBuildFlag()))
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

    private static readonly Dictionary<string, string> AllowedActionShas = new(StringComparer.Ordinal)
    {
        ["actions/checkout"] = "11d5960a326750d5838078e36cf38b85af677262",
        ["actions/setup-dotnet"] = "67a3573c9a986a3f9c594539f4ab511d57bb3ce9",
        ["actions/upload-artifact"] = "ea165f8d65b6e75b540449e92b4886f43607fa02",
        ["actions/download-artifact"] = "d3f86a106a0bac45b974a628896c90dbdf5c8093",
        ["NuGet/login"] = "8d196754b4036150537f80ac539e15c2f1028841",
    };

    private static List<string> FindDangerousTriggers(string yaml)
    {
        var violations = new List<string>();
        var lines = yaml.Split('\n');
        var inOnBlock = false;
        var inFlowSequenceOrMapping = false;
        int? onChildIndent = null;

        for (var i = 0; i < lines.Length; i++)
        {
            var stripped = StripYamlComment(lines[i].TrimEnd('\r'));
            if (string.IsNullOrWhiteSpace(stripped))
            {
                continue;
            }

            var indent = CountLeadingSpaces(stripped);
            if (!inOnBlock)
            {
                var onHeader = OnTriggerHeaderPattern().Match(stripped);
                if (!onHeader.Success)
                {
                    continue;
                }

                var rest = onHeader.Groups["rest"].Value.Trim();
                if (DangerousTriggerTokenPattern().IsMatch(rest))
                {
                    violations.Add($"line {i + 1}: forbidden trigger in 'on:' ({rest})");
                }

                inFlowSequenceOrMapping = (rest.Contains('[') && !rest.Contains(']'))
                    || (rest.Contains('{') && !rest.Contains('}'));
                inOnBlock = string.IsNullOrEmpty(rest) || inFlowSequenceOrMapping;
                onChildIndent = null;
                continue;
            }

            var trimmed = stripped.Trim();
            if (indent == 0
                && !trimmed.StartsWith("- ", StringComparison.Ordinal)
                && !trimmed.Equals("-", StringComparison.Ordinal)
                && !trimmed.StartsWith("---", StringComparison.Ordinal))
            {
                inOnBlock = false;
                inFlowSequenceOrMapping = false;
                onChildIndent = null;
                i--;
                continue;
            }

            if (trimmed.StartsWith('[') || trimmed.StartsWith('{'))
            {
                inFlowSequenceOrMapping = true;
            }

            if (inFlowSequenceOrMapping)
            {
                if (DangerousTriggerTokenPattern().IsMatch(trimmed))
                {
                    violations.Add($"line {i + 1}: forbidden trigger in 'on:' ({trimmed})");
                }

                if (trimmed.Contains(']') || trimmed.Contains('}'))
                {
                    inFlowSequenceOrMapping = false;
                }

                continue;
            }

            onChildIndent ??= indent;
            if (indent == onChildIndent.Value)
            {
                var keyMatch = YamlSequenceItemOrKeyPattern().Match(trimmed);
                if (keyMatch.Success && DangerousTriggerTokenPattern().IsMatch(keyMatch.Groups["key"].Value))
                {
                    violations.Add($"line {i + 1}: forbidden trigger '{keyMatch.Groups["key"].Value}'");
                }
            }
        }

        return violations;
    }

    private static List<string> FindRunInterpolationViolations(string yaml)
    {
        var violations = new List<string>();
        var lines = yaml.Split('\n');
        var inRunScalar = false;
        var runKeyIndent = 0;

        for (var i = 0; i < lines.Length; i++)
        {
            var rawLine = lines[i].TrimEnd('\r');

            if (inRunScalar)
            {
                if (string.IsNullOrWhiteSpace(rawLine))
                {
                    continue;
                }

                var indent = CountLeadingSpaces(rawLine);
                if (indent <= runKeyIndent)
                {
                    inRunScalar = false;
                    i--;
                    continue;
                }

                if (rawLine.Contains("${{", StringComparison.Ordinal))
                {
                    violations.Add($"line {i + 1}: '${{{{' expression inside 'run:' block is forbidden");
                }

                continue;
            }

            var stripped = StripYamlComment(rawLine);
            if (string.IsNullOrWhiteSpace(stripped))
            {
                continue;
            }

            var runMatch = RunKeyLinePattern().Match(stripped);
            if (!runMatch.Success)
            {
                continue;
            }

            runKeyIndent = runMatch.Groups["prefix"].Length;
            var rest = runMatch.Groups["rest"].Value;
            if (BlockScalarHeaderPattern().IsMatch(rest))
            {
                inRunScalar = true;
                continue;
            }

            if (rest.Contains("${{", StringComparison.Ordinal))
            {
                violations.Add($"line {i + 1}: '${{{{' expression inside 'run:' is forbidden");
            }

            inRunScalar = true;
        }

        return violations;
    }

    private static int CountLeadingSpaces(string line)
    {
        var count = 0;
        while (count < line.Length && line[count] == ' ')
        {
            count++;
        }

        return count;
    }

    private static string StripYamlComment(string line)
    {
        var inSingleQuote = false;
        var inDoubleQuote = false;

        for (var i = 0; i < line.Length; i++)
        {
            var ch = line[i];
            if (inSingleQuote)
            {
                if (ch == '\'')
                {
                    if (i + 1 < line.Length && line[i + 1] == '\'')
                    {
                        i++;
                    }
                    else
                    {
                        inSingleQuote = false;
                    }
                }
            }
            else if (inDoubleQuote)
            {
                if (ch == '\\')
                {
                    i++;
                }
                else if (ch == '"')
                {
                    inDoubleQuote = false;
                }
            }
            else if (ch == '\'')
            {
                inSingleQuote = true;
            }
            else if (ch == '"')
            {
                inDoubleQuote = true;
            }
            else if (ch == '#' && (i == 0 || char.IsWhiteSpace(line[i - 1])))
            {
                return line[..i];
            }
        }

        return line;
    }

    internal static string? GetAsterReleaseBuildFlag() =>
        typeof(ReleaseWorkflowAndApiBaselineTests).Assembly
            .GetCustomAttributes<AssemblyMetadataAttribute>()
            .FirstOrDefault(a => string.Equals(a.Key, "AsterReleaseBuild", StringComparison.Ordinal))
            ?.Value;

    internal static bool IsAsterReleaseBuild(string? releaseFlag) =>
        string.Equals(releaseFlag, "true", StringComparison.OrdinalIgnoreCase);

    internal static bool ShouldEnforceShippedBaseline(string? releaseFlag, string version) =>
        IsAsterReleaseBuild(releaseFlag)
        && !version.Contains("-preview", StringComparison.OrdinalIgnoreCase);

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
            var workflowsRoot = Path.GetFullPath(Path.Combine(repoRoot, ".github", "workflows"));
            var localPath = Path.GetFullPath(Path.Combine(repoRoot, target[2..]));
            if (!target.StartsWith("./.github/workflows/", StringComparison.Ordinal)
                || !localPath.StartsWith(workflowsRoot + Path.DirectorySeparatorChar, StringComparison.OrdinalIgnoreCase)
                || !File.Exists(localPath))
            {
                reason = "local workflow path must resolve to an existing file under ./.github/workflows/";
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

        var action = shaMatch.Groups["action"].Value;
        var sha = shaMatch.Groups["sha"].Value;
        if (sha == "0000000000000000000000000000000000000000")
        {
            reason = "placeholder all-zero commit SHA is forbidden";
            return false;
        }

        if (!AllowedActionShas.TryGetValue(action, out var expectedSha))
        {
            reason = $"action '{action}' is not in the allowlist";
            return false;
        }

        if (!string.Equals(sha, expectedSha, StringComparison.Ordinal))
        {
            reason = $"action '{action}' must use allowlisted SHA '{expectedSha}'";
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

    [GeneratedRegex(@"^(?<action>[A-Za-z0-9_.-]+/[A-Za-z0-9_.-]+(?:/[A-Za-z0-9_./-]+)?)@(?<sha>[0-9a-f]{40})$")]
    private static partial Regex ExternalActionShaPattern();

    [GeneratedRegex(@"^['""]?on['""]?\s*:(?<rest>.*)$")]
    private static partial Regex OnTriggerHeaderPattern();

    [GeneratedRegex(@"(?<![A-Za-z0-9_-])(?:pull_request_target|workflow_run)(?![A-Za-z0-9_-])")]
    private static partial Regex DangerousTriggerTokenPattern();

    [GeneratedRegex(@"^(?:-\s+)?['""]?(?<key>[A-Za-z0-9_.-]+)['""]?(?:\s*:.*)?$")]
    private static partial Regex YamlSequenceItemOrKeyPattern();

    [GeneratedRegex(@"^(?<prefix>\s*(?:-\s+)?)['""]?run['""]?\s*:(?<rest>.*)$")]
    private static partial Regex RunKeyLinePattern();

    [GeneratedRegex(@"^\s*[|>][+\-0-9]*\s*$")]
    private static partial Regex BlockScalarHeaderPattern();

    private static List<(int LineNumber, string RawLine)> FindIdTokenWriteLines(string yaml)
    {
        var matches = new List<(int LineNumber, string RawLine)>();
        var lines = yaml.Split('\n');
        for (var i = 0; i < lines.Length; i++)
        {
            var rawLine = lines[i].TrimEnd('\r');
            var stripped = StripYamlComment(rawLine);
            if (!string.IsNullOrWhiteSpace(stripped) && IdTokenWritePattern().IsMatch(stripped))
            {
                matches.Add((i + 1, rawLine));
            }
        }

        return matches;
    }

    private static (int StartLine, int EndLine, string Section) ExtractJobSection(string yaml, string jobName)
    {
        var lines = yaml.Split('\n').Select(l => l.TrimEnd('\r')).ToArray();
        var startIdx = -1;
        for (var i = 0; i < lines.Length; i++)
        {
            if (string.Equals(StripYamlComment(lines[i]).TrimEnd(), $"  {jobName}:", StringComparison.Ordinal))
            {
                startIdx = i;
                break;
            }
        }

        Assert.True(startIdx >= 0, $"Missing '{jobName}' job in workflow.");

        var endIdx = lines.Length;
        for (var i = startIdx + 1; i < lines.Length; i++)
        {
            if (NextJobHeaderPattern().IsMatch(StripYamlComment(lines[i])))
            {
                endIdx = i;
                break;
            }
        }

        var section = string.Join('\n', lines[startIdx..endIdx]);
        return (startIdx + 1, endIdx + 1, section);
    }

    private static string ExtractJobIfExpression(string jobSection)
    {
        var lines = jobSection.Split('\n');
        for (var i = 0; i < lines.Length; i++)
        {
            var stripped = StripYamlComment(lines[i].TrimEnd('\r'));
            var match = JobIfPattern().Match(stripped);
            if (match.Success)
            {
                return match.Groups["expr"].Value.Trim();
            }
        }

        return string.Empty;
    }

    private static string ExtractPublishCheckoutStep(string publishSection)
    {
        var lines = publishSection.Split('\n').Select(l => l.TrimEnd('\r')).ToArray();
        var stepStarts = new List<int>();
        for (var i = 0; i < lines.Length; i++)
        {
            if (StepItemStartPattern().IsMatch(StripYamlComment(lines[i])))
            {
                stepStarts.Add(i);
            }
        }

        for (var s = 0; s < stepStarts.Count; s++)
        {
            var start = stepStarts[s];
            var end = s + 1 < stepStarts.Count ? stepStarts[s + 1] : lines.Length;
            var block = string.Join('\n', lines[start..end].Select(StripYamlComment));
            if (block.Contains("actions/checkout@", StringComparison.Ordinal))
            {
                return block;
            }
        }

        return string.Empty;
    }

    [GeneratedRegex(@"(?:^|[{,\s])(?:id-token|'id-token'|""id-token"")\s*:\s*(?:write|'write'|""write"")(?=$|[\s,}#])")]
    private static partial Regex IdTokenWritePattern();

    [GeneratedRegex(@"^  [A-Za-z0-9_-]+:\s*$")]
    private static partial Regex NextJobHeaderPattern();

    [GeneratedRegex(@"^    ['""]?if['""]?\s*:\s*(?<expr>.+)$")]
    private static partial Regex JobIfPattern();

    [GeneratedRegex(@"^      -\s+")]
    private static partial Regex StepItemStartPattern();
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

        if (!ReleaseWorkflowAndApiBaselineTests.ShouldEnforceShippedBaseline(
            ReleaseWorkflowAndApiBaselineTests.GetAsterReleaseBuildFlag(),
            version))
        {
            // Coordinator ruling R5-1 (01/12): §R1 (NIT17) > §6 — only enforce empty Unshipped when AsterReleaseBuild=true AND Version has no -preview suffix.
            return;
        }

        ReleaseWorkflowAndApiBaselineTests.AssertPublicApiUnshippedIsEmpty();
    }

    [Theory]
    [InlineData("true", "1.0.0-rc.1", true)]
    [InlineData("true", "1.0.0", true)]
    [InlineData("TRUE", "1.0.0-rc.2", true)]
    [InlineData("true", "0.1.0-preview.1", false)]
    [InlineData(null, "1.0.0-rc.1", false)]
    [InlineData("", "1.0.0-rc.1", false)]
    [InlineData("false", "1.0.0-rc.1", false)]
    [InlineData("false", "1.0.0", false)]
    public void ShouldEnforceShippedBaseline_RequiresBothReleaseBuildAndNonPreviewVersion(
        string? releaseBuildFlag,
        string version,
        bool expected)
    {
        Assert.Equal(expected, ReleaseWorkflowAndApiBaselineTests.ShouldEnforceShippedBaseline(releaseBuildFlag, version));
    }
}
