using System.Diagnostics;
using System.Globalization;
using System.Text.Json;

namespace Aster.LoadHarness.Tests;

public sealed class PerfCompareScriptTests
{
    private static readonly string RepoRoot = FindRepoRoot();
    private static readonly string ScriptPath = Path.Combine(RepoRoot, "eng", "scripts", "perf-compare.ps1");
    private static readonly JsonSerializerOptions JsonOptions = new() { WriteIndented = true };

    [Fact]
    public async Task StoreAndCompare_ByCommit_PassesWhenWithinThreshold()
    {
        using var temp = new TempDir();
        var baselineStore = Path.Combine(temp.Path, "baselines");

        var baseRunDir = Path.Combine(temp.Path, "run-base");
        var candRunDir = Path.Combine(temp.Path, "run-cand");
        Directory.CreateDirectory(baseRunDir);
        Directory.CreateDirectory(candRunDir);

        WriteMicroSummary(
            Path.Combine(baseRunDir, "summary.json"),
            [
                ("Aster.Benchmarks.Messaging.A4AsterSerializerBenchmarks.Baseline_StjDirect", "A4AsterSerializerBenchmarks", "Baseline_StjDirect", 220.0, 215.0, 226.0, 232.0),
                ("Aster.Benchmarks.Mediator.MediatorBenchmarks.Send_NoBehavior", "MediatorBenchmarks", "Send_NoBehavior", 40.0, 39.0, 41.0, 248.0),
            ]);
        WriteEnvironmentMd(Path.Combine(baseRunDir, "environment.md"), "1111111", "Intel Core i7-13700H", "Linux 6.8");

        WriteMicroSummary(
            Path.Combine(candRunDir, "summary.json"),
            [
                ("Aster.Benchmarks.Messaging.A4AsterSerializerBenchmarks.Baseline_StjDirect", "A4AsterSerializerBenchmarks", "Baseline_StjDirect", 225.0, 220.0, 230.0, 232.0),
                ("Aster.Benchmarks.Mediator.MediatorBenchmarks.Send_NoBehavior", "MediatorBenchmarks", "Send_NoBehavior", 41.5, 41.2, 42.0, 248.0), // +3.75% (< 5%) even though non-overlapping
            ]);
        WriteEnvironmentMd(Path.Combine(candRunDir, "environment.md"), "2222222", "Intel Core i7-13700H", "Linux 6.8");

        var storeResult = await RunPerfCompareAsync(
            "-Action", "Store",
            "-InputPath", baseRunDir,
            "-Commit", "1111111",
            "-BaselineDir", baselineStore);

        Assert.Equal(0, storeResult.ExitCode);
        Assert.True(File.Exists(Path.Combine(baselineStore, "1111111", "micro", "summary.json")));

        var outDir = Path.Combine(temp.Path, "compare-out");
        var compareResult = await RunPerfCompareAsync(
            "-Action", "Compare",
            "-Baseline", "1111111",
            "-Candidate", candRunDir,
            "-BaselineDir", baselineStore,
            "-OutDir", outDir,
            "-RequireControl");

        Assert.Equal(0, compareResult.ExitCode);
        Assert.True(File.Exists(Path.Combine(outDir, "perf-compare.md")));
        Assert.True(File.Exists(Path.Combine(outDir, "perf-compare.json")));

        using var doc = JsonDocument.Parse(await File.ReadAllTextAsync(Path.Combine(outDir, "perf-compare.json")));
        Assert.Equal("PASS", doc.RootElement.GetProperty("status").GetString());
        Assert.True(doc.RootElement.GetProperty("valid").GetBoolean());
        Assert.Equal(0, doc.RootElement.GetProperty("summary").GetProperty("microRegressions").GetInt32());

        var md = await File.ReadAllTextAsync(Path.Combine(outDir, "perf-compare.md"));
        Assert.Contains("Send_NoBehavior", md, StringComparison.Ordinal);
        Assert.Contains("Baseline_StjDirect", md, StringComparison.Ordinal);
    }

    [Fact]
    public async Task CompareMicro_FlagsRegressionOnlyWhenRangesDoNotOverlapAndMedianDeltaExceedsThreshold()
    {
        using var temp = new TempDir();
        var basePath = Path.Combine(temp.Path, "base.json");
        var candPath = Path.Combine(temp.Path, "cand.json");
        var outDir = Path.Combine(temp.Path, "out");

        WriteMicroSummary(
            basePath,
            [
                ("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 220.0, 215.0, 225.0, 232.0),
                // Non-overlapping AND +10% (> 5% default) -> REGRESSION
                ("M.Slow_Disjoint", "M", "Slow_Disjoint", 100.0, 95.0, 105.0, 128.0),
                // Median +10% (> 5%) BUT min-max overlaps [95, 115] vs [104, 120] -> OVERLAPPING (not regression)
                ("M.Slow_Overlapping", "M", "Slow_Overlapping", 100.0, 95.0, 115.0, 128.0),
                // Non-overlapping [95, 102] vs [103, 106] BUT median +4% (< 5%) -> PASS (not regression)
                ("M.Slow_WithinThreshold", "M", "Slow_WithinThreshold", 100.0, 95.0, 102.0, 128.0),
            ]);

        WriteMicroSummary(
            candPath,
            [
                ("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 222.0, 218.0, 226.0, 232.0),
                ("M.Slow_Disjoint", "M", "Slow_Disjoint", 110.0, 106.0, 114.0, 128.0),
                ("M.Slow_Overlapping", "M", "Slow_Overlapping", 110.0, 104.0, 120.0, 128.0),
                ("M.Slow_WithinThreshold", "M", "Slow_WithinThreshold", 104.0, 103.0, 106.0, 128.0),
            ]);

        var result = await RunPerfCompareAsync(
            "-Baseline", basePath,
            "-Candidate", candPath,
            "-OutDir", outDir,
            "-RequireControl");

        Assert.Equal(1, result.ExitCode);

        using var doc = JsonDocument.Parse(await File.ReadAllTextAsync(Path.Combine(outDir, "perf-compare.json")));
        Assert.Equal("REGRESSION", doc.RootElement.GetProperty("status").GetString());
        Assert.Equal(1, doc.RootElement.GetProperty("summary").GetProperty("microRegressions").GetInt32());

        var rows = doc.RootElement.GetProperty("micro").EnumerateArray().ToList();
        Assert.Equal("REGRESSION", rows.Single(r => r.GetProperty("methodName").GetString() == "Slow_Disjoint").GetProperty("verdict").GetString());
        Assert.Equal("OVERLAPPING", rows.Single(r => r.GetProperty("methodName").GetString() == "Slow_Overlapping").GetProperty("verdict").GetString());
        Assert.Equal("PASS", rows.Single(r => r.GetProperty("methodName").GetString() == "Slow_WithinThreshold").GetProperty("verdict").GetString());
    }

    [Fact]
    public async Task CompareLoad_FlagsRegressionWhenThroughputDropsNonOverlappingOver10Percent()
    {
        using var temp = new TempDir();
        var basePath = Path.Combine(temp.Path, "load-base.json");
        var candPath = Path.Combine(temp.Path, "load-cand.json");
        var outDir = Path.Combine(temp.Path, "out");

        WriteLoadSummary(
            basePath,
            commit: "1111111",
            cpu: "AMD EPYC 7763",
            os: "Ubuntu 24.04",
            scenarios:
            [
                ("rabbitmq.e2e", "PASSED", 20000.0, 19500.0, 20500.0, 150.0, 300.0),
                ("kafka.e2e", "PASSED", 40000.0, 38000.0, 42000.0, 30.0, 60.0),
            ]);

        WriteLoadSummary(
            candPath,
            commit: "2222222",
            cpu: "AMD EPYC 7763",
            os: "Ubuntu 24.04",
            scenarios:
            [
                // Non-overlapping throughput drop: [17000, 17800] < 19500 AND -12.5% (> 10%) -> REGRESSION
                ("rabbitmq.e2e", "PASSED", 17500.0, 17000.0, 17800.0, 210.0, 420.0),
                // -12.5% median drop BUT overlaps [38000, 42000] at 38500 -> OVERLAPPING
                ("kafka.e2e", "PASSED", 35000.0, 34000.0, 38500.0, 35.0, 70.0),
            ]);

        var result = await RunPerfCompareAsync(
            "-Baseline", basePath,
            "-Candidate", candPath,
            "-OutDir", outDir);

        Assert.Equal(1, result.ExitCode);

        using var doc = JsonDocument.Parse(await File.ReadAllTextAsync(Path.Combine(outDir, "perf-compare.json")));
        Assert.Equal("REGRESSION", doc.RootElement.GetProperty("status").GetString());
        Assert.Equal(1, doc.RootElement.GetProperty("summary").GetProperty("loadRegressions").GetInt32());

        var rows = doc.RootElement.GetProperty("load").EnumerateArray().ToList();
        Assert.Equal("REGRESSION", rows.Single(r => r.GetProperty("scenario").GetString() == "rabbitmq.e2e").GetProperty("verdict").GetString());
        Assert.Equal("OVERLAPPING", rows.Single(r => r.GetProperty("scenario").GetString() == "kafka.e2e").GetProperty("verdict").GetString());
    }

    [Fact]
    public async Task CompareMicro_MarksComparisonInvalid_WhenBaselineStjDirectDriftsBeyond20Percent()
    {
        using var temp = new TempDir();
        var basePath = Path.Combine(temp.Path, "base.json");
        var candPath = Path.Combine(temp.Path, "cand.json");
        var outDir = Path.Combine(temp.Path, "out");

        WriteMicroSummary(
            basePath,
            [
                ("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 220.0, 215.0, 225.0, 232.0),
                // Even if a benchmark looks regressed, noisy machine control > +-20% must mark INVALID instead of pass/fail.
                ("M.Send_NoBehavior", "M", "Send_NoBehavior", 40.0, 38.0, 42.0, 248.0),
            ]);

        WriteMicroSummary(
            candPath,
            [
                // +27.3% drift (> 20%)
                ("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 280.0, 270.0, 290.0, 232.0),
                ("M.Send_NoBehavior", "M", "Send_NoBehavior", 52.0, 50.0, 55.0, 248.0),
            ]);

        var result = await RunPerfCompareAsync(
            "-Baseline", basePath,
            "-Candidate", candPath,
            "-OutDir", outDir,
            "-RequireControl");

        Assert.Equal(2, result.ExitCode);

        using var doc = JsonDocument.Parse(await File.ReadAllTextAsync(Path.Combine(outDir, "perf-compare.json")));
        Assert.Equal("INVALID", doc.RootElement.GetProperty("status").GetString());
        Assert.False(doc.RootElement.GetProperty("valid").GetBoolean());
        Assert.Equal("INVALID", doc.RootElement.GetProperty("controlCheck").GetProperty("status").GetString());

        var md = await File.ReadAllTextAsync(Path.Combine(outDir, "perf-compare.md"));
        Assert.Contains("INVALID", md, StringComparison.Ordinal);
        Assert.Contains("Baseline_StjDirect", md, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Compare_MarksInvalid_WhenMachinesDiffer()
    {
        using var temp = new TempDir();
        var baseDir = Path.Combine(temp.Path, "base");
        var candDir = Path.Combine(temp.Path, "cand");
        var outDir = Path.Combine(temp.Path, "out");
        Directory.CreateDirectory(baseDir);
        Directory.CreateDirectory(candDir);

        WriteMicroSummary(
            Path.Combine(baseDir, "summary.json"),
            [("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 220.0, 215.0, 225.0, 232.0)]);
        WriteEnvironmentMd(Path.Combine(baseDir, "environment.md"), "1111111", "Intel Core i7-13700H", "Windows 11");

        WriteMicroSummary(
            Path.Combine(candDir, "summary.json"),
            [("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 221.0, 216.0, 226.0, 232.0)]);
        WriteEnvironmentMd(Path.Combine(candDir, "environment.md"), "2222222", "AMD EPYC 7763", "Ubuntu 24.04");

        var result = await RunPerfCompareAsync(
            "-Baseline", baseDir,
            "-Candidate", candDir,
            "-OutDir", outDir);

        Assert.Equal(2, result.ExitCode);

        using var doc = JsonDocument.Parse(await File.ReadAllTextAsync(Path.Combine(outDir, "perf-compare.json")));
        Assert.Equal("INVALID", doc.RootElement.GetProperty("status").GetString());
        Assert.False(doc.RootElement.GetProperty("valid").GetBoolean());
    }

    [Fact]
    public async Task CompareMicro_NegativeControlDriftBeyond20Percent_MarksInvalid()
    {
        using var temp = new TempDir();
        var basePath = Path.Combine(temp.Path, "base.json");
        var candPath = Path.Combine(temp.Path, "cand.json");
        var outDir = Path.Combine(temp.Path, "out");

        WriteMicroSummary(
            basePath,
            [
                ("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 250.0, 240.0, 260.0, 232.0),
                ("M.Send_NoBehavior", "M", "Send_NoBehavior", 40.0, 38.0, 42.0, 248.0),
            ]);

        WriteMicroSummary(
            candPath,
            [
                // -24% faster (> 20% absolute deviation)
                ("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 190.0, 185.0, 195.0, 232.0),
                ("M.Send_NoBehavior", "M", "Send_NoBehavior", 39.0, 38.0, 40.0, 248.0),
            ]);

        var result = await RunPerfCompareAsync(
            "-Baseline", basePath,
            "-Candidate", candPath,
            "-OutDir", outDir,
            "-RequireControl");

        Assert.Equal(2, result.ExitCode);
        using var doc = JsonDocument.Parse(await File.ReadAllTextAsync(Path.Combine(outDir, "perf-compare.json")));
        Assert.Equal("INVALID", doc.RootElement.GetProperty("status").GetString());
        Assert.Equal("INVALID", doc.RootElement.GetProperty("controlCheck").GetProperty("status").GetString());
    }

    [Fact]
    public async Task CompareMicro_MissingRequiredControl_MarksInvalid()
    {
        using var temp = new TempDir();
        var basePath = Path.Combine(temp.Path, "base.json");
        var candPath = Path.Combine(temp.Path, "cand.json");
        var outDir = Path.Combine(temp.Path, "out");

        WriteMicroSummary(
            basePath,
            [("M.Send_NoBehavior", "M", "Send_NoBehavior", 40.0, 38.0, 42.0, 248.0)]);
        WriteMicroSummary(
            candPath,
            [("M.Send_NoBehavior", "M", "Send_NoBehavior", 40.0, 38.0, 42.0, 248.0)]);

        var result = await RunPerfCompareAsync(
            "-Baseline", basePath,
            "-Candidate", candPath,
            "-OutDir", outDir,
            "-RequireControl");

        Assert.Equal(2, result.ExitCode);
        using var doc = JsonDocument.Parse(await File.ReadAllTextAsync(Path.Combine(outDir, "perf-compare.json")));
        Assert.Equal("INVALID", doc.RootElement.GetProperty("status").GetString());
        Assert.Equal("NOT_PRESENT", doc.RootElement.GetProperty("controlCheck").GetProperty("status").GetString());
    }

    [Fact]
    public async Task CompareLoad_FailedCandidateScenario_FlagsRegression()
    {
        using var temp = new TempDir();
        var basePath = Path.Combine(temp.Path, "load-base.json");
        var candPath = Path.Combine(temp.Path, "load-cand.json");
        var outDir = Path.Combine(temp.Path, "out");

        WriteLoadSummary(
            basePath,
            commit: "1111111",
            cpu: "AMD EPYC 7763",
            os: "Ubuntu 24.04",
            scenarios: [("rabbitmq.e2e", "PASSED", 20000.0, 19500.0, 20500.0, 150.0, 300.0)]);

        WriteLoadSummary(
            candPath,
            commit: "2222222",
            cpu: "AMD EPYC 7763",
            os: "Ubuntu 24.04",
            scenarios: [("rabbitmq.e2e", "FAILED", 0.0, 0.0, 0.0, 0.0, 0.0)]);

        var result = await RunPerfCompareAsync(
            "-Baseline", basePath,
            "-Candidate", candPath,
            "-OutDir", outDir);

        Assert.Equal(1, result.ExitCode);
        using var doc = JsonDocument.Parse(await File.ReadAllTextAsync(Path.Combine(outDir, "perf-compare.json")));
        Assert.Equal("REGRESSION", doc.RootElement.GetProperty("status").GetString());
        var row = Assert.Single(doc.RootElement.GetProperty("load").EnumerateArray());
        Assert.Equal("FAILED", row.GetProperty("verdict").GetString());
    }

    [Fact]
    public async Task StoreAndCompare_CombinedMicroAndLoad_SupportsJsonStdoutAndMarkdownOutput()
    {
        using var temp = new TempDir();
        var baselineStore = Path.Combine(temp.Path, "baselines");
        var baseMicro = Path.Combine(temp.Path, "base-micro.json");
        var baseLoad = Path.Combine(temp.Path, "base-load.json");
        var candDir = Path.Combine(temp.Path, "cand");
        Directory.CreateDirectory(Path.Combine(candDir, "micro"));
        Directory.CreateDirectory(Path.Combine(candDir, "load"));

        WriteMicroSummary(
            baseMicro,
            [
                ("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 220.0, 215.0, 225.0, 232.0),
                ("M.Send", "M", "Send", 40.0, 39.0, 41.0, 248.0),
            ]);
        WriteLoadSummary(
            baseLoad,
            commit: "aaaa111",
            cpu: "AMD EPYC 7763",
            os: "Ubuntu 24.04",
            scenarios: [("rabbitmq.e2e", "PASSED", 20000.0, 19500.0, 20500.0, 150.0, 300.0)]);

        var storeMicro = await RunPerfCompareAsync(
            "-Action", "Store",
            "-MicroPath", baseMicro,
            "-Commit", "aaaa111",
            "-BaselineDir", baselineStore);
        Assert.Equal(0, storeMicro.ExitCode);

        var storeLoad = await RunPerfCompareAsync(
            "-Action", "Store",
            "-LoadPath", baseLoad,
            "-Commit", "aaaa111",
            "-BaselineDir", baselineStore);
        Assert.Equal(0, storeLoad.ExitCode);

        WriteMicroSummary(
            Path.Combine(candDir, "micro", "summary.json"),
            [
                ("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 224.0, 218.0, 229.0, 232.0),
                ("M.Send", "M", "Send", 35.0, 34.0, 36.0, 248.0),
            ]);
        WriteLoadSummary(
            Path.Combine(candDir, "load", "summary.json"),
            commit: "bbbb222",
            cpu: "AMD EPYC 7763",
            os: "Ubuntu 24.04",
            scenarios: [("rabbitmq.e2e", "PASSED", 22500.0, 21800.0, 23200.0, 120.0, 250.0)]);

        var result = await RunPerfCompareAsync(
            "-Baseline", "aaaa111",
            "-Candidate", candDir,
            "-BaselineDir", baselineStore,
            "-OutputFormat", "Json",
            "-RequireControl");

        Assert.Equal(0, result.ExitCode);
        using var doc = JsonDocument.Parse(result.StdOut);
        Assert.Equal("PASS", doc.RootElement.GetProperty("status").GetString());
        Assert.Equal(1, doc.RootElement.GetProperty("summary").GetProperty("microImprovements").GetInt32());
        Assert.Equal(1, doc.RootElement.GetProperty("summary").GetProperty("loadImprovements").GetInt32());

        var mdResult = await RunPerfCompareAsync(
            "-Baseline", "aaaa111",
            "-Candidate", candDir,
            "-BaselineDir", baselineStore,
            "-OutputFormat", "Markdown",
            "-RequireControl");
        Assert.Equal(0, mdResult.ExitCode);
        Assert.Contains("## Microbenchmarks (BenchmarkDotNet)", mdResult.StdOut, StringComparison.Ordinal);
        Assert.Contains("## Load Harness", mdResult.StdOut, StringComparison.Ordinal);
        Assert.Contains("rabbitmq.e2e", mdResult.StdOut, StringComparison.Ordinal);

        var bothResult = await RunPerfCompareAsync(
            "-Baseline", "aaaa111",
            "-Candidate", candDir,
            "-BaselineDir", baselineStore,
            "-OutputFormat", "Both",
            "-RequireControl");
        Assert.Equal(0, bothResult.ExitCode);
        Assert.Contains("## Load Harness", bothResult.StdOut, StringComparison.Ordinal);
        Assert.Contains("## JSON", bothResult.StdOut, StringComparison.Ordinal);
        Assert.Contains("\"status\": \"PASS\"", bothResult.StdOut, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Compare_InvalidDueToMachineMismatch_DoesNotReportRowRegressions()
    {
        using var temp = new TempDir();
        var baseDir = Path.Combine(temp.Path, "base");
        var candDir = Path.Combine(temp.Path, "cand");
        var outDir = Path.Combine(temp.Path, "out");
        Directory.CreateDirectory(baseDir);
        Directory.CreateDirectory(candDir);

        WriteMicroSummary(
            Path.Combine(baseDir, "summary.json"),
            [
                ("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 220.0, 215.0, 225.0, 232.0),
                ("M.Send", "M", "Send", 40.0, 38.0, 42.0, 248.0),
            ]);
        WriteEnvironmentMd(Path.Combine(baseDir, "environment.md"), "1111111", "Intel Core i7-13700H", "Windows 11");

        WriteMicroSummary(
            Path.Combine(candDir, "summary.json"),
            [
                ("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 221.0, 216.0, 226.0, 232.0),
                ("M.Send", "M", "Send", 60.0, 58.0, 62.0, 248.0), // Would look like +50% regression if machines matched
            ]);
        WriteEnvironmentMd(Path.Combine(candDir, "environment.md"), "2222222", "AMD EPYC 7763", "Ubuntu 24.04");

        var result = await RunPerfCompareAsync(
            "-Baseline", baseDir,
            "-Candidate", candDir,
            "-OutDir", outDir,
            "-RequireControl");

        Assert.Equal(2, result.ExitCode);
        using var doc = JsonDocument.Parse(await File.ReadAllTextAsync(Path.Combine(outDir, "perf-compare.json")));
        Assert.Equal("INVALID", doc.RootElement.GetProperty("status").GetString());
        Assert.Equal(0, doc.RootElement.GetProperty("summary").GetProperty("microRegressions").GetInt32());
        var row = doc.RootElement.GetProperty("micro").EnumerateArray().Single(r => r.GetProperty("methodName").GetString() == "Send");
        Assert.Equal("INVALID", row.GetProperty("verdict").GetString());
    }

    [Fact]
    public async Task CompareLoadOnlyCandidateAgainstCombinedBaseline_DoesNotInvalidateOnBaselineMicroControl()
    {
        using var temp = new TempDir();
        var baselineStore = Path.Combine(temp.Path, "baselines");
        var baseMicro = Path.Combine(temp.Path, "base-micro.json");
        var baseLoad = Path.Combine(temp.Path, "base-load.json");
        var candLoad = Path.Combine(temp.Path, "cand-load.json");

        WriteMicroSummary(
            baseMicro,
            [
                ("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 220.0, 215.0, 225.0, 232.0),
                ("M.Send", "M", "Send", 40.0, 39.0, 41.0, 248.0),
            ]);
        WriteLoadSummary(
            baseLoad,
            commit: "aaaa111",
            cpu: "AMD EPYC 7763",
            os: "Ubuntu 24.04",
            scenarios: [("rabbitmq.e2e", "PASSED", 20000.0, 19500.0, 20500.0, 150.0, 300.0)]);

        Assert.Equal(0, (await RunPerfCompareAsync("-Action", "Store", "-MicroPath", baseMicro, "-LoadPath", baseLoad, "-Commit", "aaaa111", "-BaselineDir", baselineStore)).ExitCode);

        WriteLoadSummary(
            candLoad,
            commit: "bbbb222",
            cpu: "AMD EPYC 7763",
            os: "Ubuntu 24.04",
            scenarios: [("rabbitmq.e2e", "PASSED", 19800.0, 19400.0, 20200.0, 152.0, 305.0)]);

        var result = await RunPerfCompareAsync(
            "-Baseline", "aaaa111",
            "-Candidate", candLoad,
            "-BaselineDir", baselineStore,
            "-AllowMissing",
            "-OutputFormat", "Json");

        Assert.Equal(0, result.ExitCode);
        using var doc = JsonDocument.Parse(result.StdOut);
        Assert.Equal("PASS", doc.RootElement.GetProperty("status").GetString());
        Assert.True(doc.RootElement.GetProperty("valid").GetBoolean());
        Assert.Equal(1, doc.RootElement.GetProperty("summary").GetProperty("loadTotal").GetInt32());
        var warnings = doc.RootElement.GetProperty("warnings").EnumerateArray().Select(e => e.GetString()).ToArray();
        Assert.Contains(warnings, w => w is not null && w.Contains("M.Send", StringComparison.Ordinal));
    }

    [Fact]
    public async Task CompareBoundaries_ExactControlAndMinMaxOverlapAndThresholds_BehaveDeterministically()
    {
        using var temp = new TempDir();
        var baseMicro = Path.Combine(temp.Path, "base-micro.json");
        var candMicro = Path.Combine(temp.Path, "cand-micro.json");
        var baseLoad = Path.Combine(temp.Path, "base-load.json");
        var candLoad = Path.Combine(temp.Path, "cand-load.json");

        WriteMicroSummary(
            baseMicro,
            [
                // Exactly +20.0% (220 -> 264) is still within +/-20%
                ("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 220.0, 215.0, 225.0, 232.0),
                // Touching range boundary: [95, 105] vs [105, 115] -> OVERLAPPING (not regression)
                ("M.TouchingRange", "M", "TouchingRange", 100.0, 95.0, 105.0, 128.0),
                // Disjoint [95, 100] vs [101, 109], median exactly +5.0% -> PASS (> 5% required)
                ("M.ExactFivePercent", "M", "ExactFivePercent", 100.0, 95.0, 100.0, 128.0),
            ]);

        WriteMicroSummary(
            candMicro,
            [
                ("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 264.0, 260.0, 268.0, 232.0),
                ("M.TouchingRange", "M", "TouchingRange", 110.0, 105.0, 115.0, 128.0),
                ("M.ExactFivePercent", "M", "ExactFivePercent", 105.0, 101.0, 109.0, 128.0),
            ]);

        WriteLoadSummary(
            baseLoad,
            commit: "1111111",
            cpu: "AMD EPYC 7763",
            os: "Ubuntu 24.04",
            scenarios:
            [
                // Disjoint [19000, 21000] vs [17000, 18999], median exactly -10.0% -> PASS (> 10% required)
                ("rabbitmq.e2e", "PASSED", 20000.0, 19000.0, 21000.0, 100.0, 200.0),
            ]);

        WriteLoadSummary(
            candLoad,
            commit: "2222222",
            cpu: "AMD EPYC 7763",
            os: "Ubuntu 24.04",
            scenarios:
            [
                ("rabbitmq.e2e", "PASSED", 18000.0, 17000.0, 18999.0, 110.0, 220.0),
            ]);

        var result = await RunPerfCompareAsync(
            "-MicroBaseline", baseMicro,
            "-MicroCandidate", candMicro,
            "-LoadBaseline", baseLoad,
            "-LoadCandidate", candLoad,
            "-OutputFormat", "Json",
            "-RequireControl");

        Assert.Equal(0, result.ExitCode);
        using var doc = JsonDocument.Parse(result.StdOut);
        Assert.Equal("PASS", doc.RootElement.GetProperty("status").GetString());
        Assert.Equal("PASS", doc.RootElement.GetProperty("controlCheck").GetProperty("status").GetString());

        var microRows = doc.RootElement.GetProperty("micro").EnumerateArray().ToList();
        Assert.Equal("OVERLAPPING", microRows.Single(r => r.GetProperty("methodName").GetString() == "TouchingRange").GetProperty("verdict").GetString());
        Assert.Equal("PASS", microRows.Single(r => r.GetProperty("methodName").GetString() == "ExactFivePercent").GetProperty("verdict").GetString());

        var loadRow = Assert.Single(doc.RootElement.GetProperty("load").EnumerateArray());
        Assert.Equal("PASS", loadRow.GetProperty("verdict").GetString());
    }

    [Fact]
    public async Task CompareMicro_ControlMissingInCandidate_MarksInvalidAndReportsReasonInMarkdown()
    {
        using var temp = new TempDir();
        var basePath = Path.Combine(temp.Path, "base.json");
        var candPath = Path.Combine(temp.Path, "cand.json");
        var outDir = Path.Combine(temp.Path, "out");

        WriteMicroSummary(
            basePath,
            [
                ("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 220.0, 215.0, 225.0, 232.0),
                ("M.Send", "M", "Send", 40.0, 39.0, 41.0, 248.0),
            ]);

        WriteMicroSummary(
            candPath,
            [
                ("M.Send", "M", "Send", 40.0, 39.0, 41.0, 248.0),
            ]);

        var result = await RunPerfCompareAsync(
            "-Baseline", basePath,
            "-Candidate", candPath,
            "-OutDir", outDir);

        Assert.Equal(2, result.ExitCode);

        using var doc = JsonDocument.Parse(await File.ReadAllTextAsync(Path.Combine(outDir, "perf-compare.json")));
        Assert.Equal("INVALID", doc.RootElement.GetProperty("status").GetString());
        Assert.Equal("INVALID", doc.RootElement.GetProperty("controlCheck").GetProperty("status").GetString());

        var md = await File.ReadAllTextAsync(Path.Combine(outDir, "perf-compare.md"));
        Assert.Contains("present in baseline but missing in candidate", md, StringComparison.Ordinal);
        Assert.DoesNotContain("vs Candidate `0.00 ns`", md, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(".")]
    [InlineData("..")]
    [InlineData("a..b")]
    [InlineData("../escape")]
    public async Task Store_RejectsPathTraversalCommit(string badCommit)
    {
        using var temp = new TempDir();
        var storeRoot = Path.Combine(temp.Path, "store");
        var microPath = Path.Combine(temp.Path, "micro.json");
        WriteMicroSummary(
            microPath,
            [("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 220.0, 215.0, 225.0, 232.0)]);

        var result = await RunPerfCompareAsync(
            "-Action", "Store",
            "-MicroPath", microPath,
            "-Commit", badCommit,
            "-BaselineDir", storeRoot);

        Assert.NotEqual(0, result.ExitCode);
        Assert.False(File.Exists(Path.Combine(temp.Path, "metadata.json")));
        Assert.False(File.Exists(Path.Combine(storeRoot, "metadata.json")));
    }

    [Fact]
    public async Task Store_RejectsPathTraversalCommitFromMetadata_AndShortensFullSha()
    {
        using var temp = new TempDir();
        var storeRoot = Path.Combine(temp.Path, "store");
        var badDir = Path.Combine(temp.Path, "bad-run");
        Directory.CreateDirectory(badDir);
        WriteMicroSummary(
            Path.Combine(badDir, "summary.json"),
            [("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 220.0, 215.0, 225.0, 232.0)]);
        WriteEnvironmentMd(Path.Combine(badDir, "environment.md"), "..", "AMD EPYC 7763", "Ubuntu 24.04");

        var badResult = await RunPerfCompareAsync(
            "-Action", "Store",
            "-InputPath", badDir,
            "-BaselineDir", storeRoot);

        Assert.NotEqual(0, badResult.ExitCode);
        Assert.False(File.Exists(Path.Combine(temp.Path, "metadata.json")));

        var goodDir = Path.Combine(temp.Path, "good-run");
        Directory.CreateDirectory(goodDir);
        const string fullSha = "abcdef1234567890abcdef1234567890abcdef12";
        WriteMicroSummary(
            Path.Combine(goodDir, "summary.json"),
            [("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 220.0, 215.0, 225.0, 232.0)]);
        WriteEnvironmentMd(Path.Combine(goodDir, "environment.md"), fullSha, "AMD EPYC 7763", "Ubuntu 24.04");

        var goodResult = await RunPerfCompareAsync(
            "-Action", "Store",
            "-InputPath", goodDir,
            "-BaselineDir", storeRoot);

        Assert.Equal(0, goodResult.ExitCode);
        Assert.True(File.Exists(Path.Combine(storeRoot, "abcdef1", "micro", "summary.json")));
        using var meta = JsonDocument.Parse(await File.ReadAllTextAsync(Path.Combine(storeRoot, "abcdef1", "metadata.json")));
        Assert.Equal(fullSha, meta.RootElement.GetProperty("commit").GetString());
    }

    [Fact]
    public async Task Compare_RejectsTraversalAndNonHexPrefixInBaselineStoreLookup()
    {
        using var temp = new TempDir();
        var storeRoot = Path.Combine(temp.Path, "store");
        var outsideDir = Path.Combine(temp.Path, "outside");
        var releaseDir = Path.Combine(storeRoot, "rel");
        Directory.CreateDirectory(outsideDir);
        Directory.CreateDirectory(releaseDir);

        WriteMicroSummary(
            Path.Combine(outsideDir, "summary.json"),
            [("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 220.0, 215.0, 225.0, 232.0)]);
        WriteMicroSummary(
            Path.Combine(releaseDir, "summary.json"),
            [("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 220.0, 215.0, 225.0, 232.0)]);

        var candPath = Path.Combine(temp.Path, "cand.json");
        WriteMicroSummary(
            candPath,
            [("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 220.0, 215.0, 225.0, 232.0)]);

        // "../outside" does not exist in CWD/repoRoot, must NOT resolve via Join-Path $StoreRoot "../outside"
        var traversalResult = await RunPerfCompareAsync(
            "-Baseline", "../outside",
            "-Candidate", candPath,
            "-BaselineDir", storeRoot,
            "-OutputFormat", "Json");

        Assert.Equal(2, traversalResult.ExitCode);
        using var tDoc = JsonDocument.Parse(traversalResult.StdOut);
        Assert.Equal("INVALID", tDoc.RootElement.GetProperty("status").GetString());

        // "rel-typo" must NOT prefix-match non-hex folder "rel"
        var nonHexPrefixResult = await RunPerfCompareAsync(
            "-Baseline", "rel-typo",
            "-Candidate", candPath,
            "-BaselineDir", storeRoot,
            "-OutputFormat", "Json");

        Assert.Equal(2, nonHexPrefixResult.ExitCode);
        using var pDoc = JsonDocument.Parse(nonHexPrefixResult.StdOut);
        Assert.Equal("INVALID", pDoc.RootElement.GetProperty("status").GetString());
    }

    [Fact]
    public async Task Compare_InvalidNumericAndNullInputs_MarksInvalidCleanly()
    {
        using var temp = new TempDir();
        var basePath = Path.Combine(temp.Path, "base.json");
        var candPath = Path.Combine(temp.Path, "cand.json");

        await File.WriteAllTextAsync(basePath, """
        {
          "driftThresholdPercent": 20.0,
          "rows": [
            {
              "fullName": "A4.Baseline_StjDirect",
              "className": "A4",
              "methodName": "Baseline_StjDirect",
              "medianMeanNs": 220.0,
              "minMeanNs": 215.0,
              "maxMeanNs": 225.0,
              "medianAllocatedBytes": 232.0
            },
            {
              "fullName": "M.Corrupt",
              "className": "M",
              "methodName": "Corrupt",
              "medianMeanNs": 100.0,
              "minMeanNs": 110.0,
              "maxMeanNs": 90.0
            }
          ],
          "warnings": null
        }
        """);

        await File.WriteAllTextAsync(candPath, """
        {
          "driftThresholdPercent": 20.0,
          "rows": [
            {
              "fullName": "A4.Baseline_StjDirect",
              "className": "A4",
              "methodName": "Baseline_StjDirect",
              "medianMeanNs": 220.0,
              "minMeanNs": 215.0,
              "maxMeanNs": 225.0
            },
            {
              "fullName": "M.Corrupt",
              "className": "M",
              "methodName": "Corrupt",
              "medianMeanNs": "NaN",
              "minMeanNs": 95.0,
              "maxMeanNs": 105.0
            }
          ],
          "warnings": null
        }
        """);

        var result = await RunPerfCompareAsync(
            "-Baseline", basePath,
            "-Candidate", candPath,
            "-OutputFormat", "Json",
            "-RequireControl");

        Assert.Equal(2, result.ExitCode);
        using var doc = JsonDocument.Parse(result.StdOut);
        Assert.Equal("INVALID", doc.RootElement.GetProperty("status").GetString());
        Assert.False(doc.RootElement.GetProperty("valid").GetBoolean());
    }

    [Fact]
    public async Task CompareLoad_BaselineFailed_MarksInvalidInsteadOfPass()
    {
        using var temp = new TempDir();
        var basePath = Path.Combine(temp.Path, "load-base.json");
        var candPath = Path.Combine(temp.Path, "load-cand.json");

        WriteLoadSummary(
            basePath,
            commit: "1111111",
            cpu: "AMD EPYC 7763",
            os: "Ubuntu 24.04",
            scenarios: [("rabbitmq.e2e", "FAILED", 0.0, 0.0, 0.0, 0.0, 0.0)]);

        WriteLoadSummary(
            candPath,
            commit: "2222222",
            cpu: "AMD EPYC 7763",
            os: "Ubuntu 24.04",
            scenarios: [("rabbitmq.e2e", "PASSED", 12000.0, 11500.0, 12500.0, 150.0, 300.0)]);

        var result = await RunPerfCompareAsync(
            "-Baseline", basePath,
            "-Candidate", candPath,
            "-OutputFormat", "Json");

        Assert.Equal(2, result.ExitCode);
        using var doc = JsonDocument.Parse(result.StdOut);
        Assert.Equal("INVALID", doc.RootElement.GetProperty("status").GetString());
        Assert.False(doc.RootElement.GetProperty("valid").GetBoolean());
    }

    [Fact]
    public async Task Compare_AllowDifferentMachine_PassesWhenCpuAndOsDiffer()
    {
        using var temp = new TempDir();
        var baseMicro = Path.Combine(temp.Path, "base-micro.json");
        var candMicro = Path.Combine(temp.Path, "cand-micro.json");
        var baseLoad = Path.Combine(temp.Path, "base-load.json");
        var candLoad = Path.Combine(temp.Path, "cand-load.json");
        var outDir = Path.Combine(temp.Path, "out");

        WriteMicroSummary(
            baseMicro,
            [
                ("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 220.0, 215.0, 225.0, 232.0),
                ("M.Send", "M", "Send", 50.0, 48.0, 52.0, 128.0),
            ]);
        WriteMicroSummary(
            candMicro,
            [
                ("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 221.0, 216.0, 226.0, 232.0),
                ("M.Send", "M", "Send", 49.0, 47.0, 51.0, 128.0),
            ]);

        WriteLoadSummary(
            baseLoad,
            commit: "1111111",
            cpu: "Intel Core i7-13700H",
            os: "Windows 11",
            scenarios: [("rabbitmq.e2e", "PASSED", 20000.0, 19500.0, 20500.0, 150.0, 300.0)]);
        WriteLoadSummary(
            candLoad,
            commit: "2222222",
            cpu: "AMD EPYC 7763",
            os: "Ubuntu 24.04",
            scenarios: [("rabbitmq.e2e", "PASSED", 20100.0, 19600.0, 20600.0, 149.0, 295.0)]);

        var result = await RunPerfCompareAsync(
            "-MicroBaseline", baseMicro,
            "-MicroCandidate", candMicro,
            "-LoadBaseline", baseLoad,
            "-LoadCandidate", candLoad,
            "-AllowDifferentMachine",
            "-OutDir", outDir,
            "-RequireControl");

        Assert.Equal(0, result.ExitCode);
        using var doc = JsonDocument.Parse(await File.ReadAllTextAsync(Path.Combine(outDir, "perf-compare.json")));
        Assert.Equal("PASS", doc.RootElement.GetProperty("status").GetString());
        Assert.True(doc.RootElement.GetProperty("valid").GetBoolean());
    }

    [Fact]
    public async Task Compare_NewInCandidate_PassesAndReportsUnmatched()
    {
        using var temp = new TempDir();
        var baseMicro = Path.Combine(temp.Path, "base-micro.json");
        var candMicro = Path.Combine(temp.Path, "cand-micro.json");
        var outDir = Path.Combine(temp.Path, "out");

        WriteMicroSummary(
            baseMicro,
            [
                ("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 220.0, 215.0, 225.0, 232.0),
                ("M.Keep", "M", "Keep", 50.0, 48.0, 52.0, 128.0),
            ]);
        WriteMicroSummary(
            candMicro,
            [
                ("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 220.0, 215.0, 225.0, 232.0),
                ("M.Keep", "M", "Keep", 50.0, 48.0, 52.0, 128.0),
                ("M.AddedBench", "M", "AddedBench", 30.0, 28.0, 32.0, 64.0),
            ]);

        var result = await RunPerfCompareAsync(
            "-Baseline", baseMicro,
            "-Candidate", candMicro,
            "-OutDir", outDir,
            "-RequireControl");

        Assert.Equal(0, result.ExitCode);
        using var doc = JsonDocument.Parse(await File.ReadAllTextAsync(Path.Combine(outDir, "perf-compare.json")));
        Assert.Equal("PASS", doc.RootElement.GetProperty("status").GetString());

        var newInCand = doc.RootElement.GetProperty("unmatched").GetProperty("newInCandidate").EnumerateArray().Select(e => e.GetString()).ToArray();
        var missingFromCand = doc.RootElement.GetProperty("unmatched").GetProperty("missingFromCandidate").EnumerateArray().Select(e => e.GetString()).ToArray();
        Assert.Contains("M.AddedBench", newInCand);
        Assert.Empty(missingFromCand);

        var md = await File.ReadAllTextAsync(Path.Combine(outDir, "perf-compare.md"));
        Assert.Contains("## Unmatched Entries", md, StringComparison.Ordinal);
        Assert.Contains("M.AddedBench", md, StringComparison.Ordinal);
    }

    [Fact]
    public async Task CompareLoad_CandidateStatusPassedWithTotalMissing_FlagsFailure()
    {
        using var temp = new TempDir();
        var baseLoad = Path.Combine(temp.Path, "base-load.json");
        var candLoad = Path.Combine(temp.Path, "cand-load.json");
        var outDir = Path.Combine(temp.Path, "out");

        WriteLoadSummary(
            baseLoad,
            commit: "1111111",
            cpu: "AMD EPYC 7763",
            os: "Ubuntu 24.04",
            scenarios: [("rabbitmq.e2e", "PASSED", 20000.0, 19500.0, 20500.0, 150.0, 300.0)]);

        // Candidate claims status PASSED but has totalMissing = 3 -> must still fail
        await File.WriteAllTextAsync(candLoad, """
        {
          "commit": "2222222",
          "environment": {
            "cpu": "AMD EPYC 7763",
            "os": "Ubuntu 24.04"
          },
          "summaries": [
            {
              "scenario": "rabbitmq.e2e",
              "status": "PASSED",
              "medianMsgPerSec": 20100.0,
              "minMsgPerSec": 19600.0,
              "maxMsgPerSec": 20600.0,
              "medianP50Ms": 149.0,
              "medianP99Ms": 295.0,
              "totalMissing": 3
            }
          ]
        }
        """);

        var result = await RunPerfCompareAsync(
            "-Baseline", baseLoad,
            "-Candidate", candLoad,
            "-OutDir", outDir);

        Assert.Equal(1, result.ExitCode);
        using var doc = JsonDocument.Parse(await File.ReadAllTextAsync(Path.Combine(outDir, "perf-compare.json")));
        Assert.Equal("REGRESSION", doc.RootElement.GetProperty("status").GetString());
        Assert.Equal(1, doc.RootElement.GetProperty("summary").GetProperty("loadFailures").GetInt32());
        var row = Assert.Single(doc.RootElement.GetProperty("load").EnumerateArray());
        Assert.Equal("FAILED", row.GetProperty("verdict").GetString());
    }

    [Fact]
    public async Task CompareMicro_MissingBenchmarkFromCandidate_MarksInvalidWithReason()
    {
        using var temp = new TempDir();
        var basePath = Path.Combine(temp.Path, "base.json");
        var candPath = Path.Combine(temp.Path, "cand.json");
        var outDir = Path.Combine(temp.Path, "out");

        WriteMicroSummary(
            basePath,
            [
                ("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 220.0, 215.0, 225.0, 232.0),
                ("M.Hot", "M", "Hot", 40.0, 38.0, 42.0, 128.0),
                ("M.Other", "M", "Other", 60.0, 58.0, 62.0, 128.0),
            ]);
        WriteMicroSummary(
            candPath,
            [
                ("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 221.0, 216.0, 226.0, 232.0),
                ("M.Other", "M", "Other", 60.0, 58.0, 62.0, 128.0),
            ]);

        var result = await RunPerfCompareAsync(
            "-Baseline", basePath,
            "-Candidate", candPath,
            "-OutDir", outDir,
            "-RequireControl");

        Assert.Equal(2, result.ExitCode);
        using var doc = JsonDocument.Parse(await File.ReadAllTextAsync(Path.Combine(outDir, "perf-compare.json")));
        Assert.Equal("INVALID", doc.RootElement.GetProperty("status").GetString());
        Assert.False(doc.RootElement.GetProperty("valid").GetBoolean());
        var reasons = doc.RootElement.GetProperty("invalidReasons").EnumerateArray().Select(e => e.GetString()).ToArray();
        Assert.Contains(reasons, r => r is not null && r.Contains("M.Hot", StringComparison.Ordinal));
        var md = await File.ReadAllTextAsync(Path.Combine(outDir, "perf-compare.md"));
        Assert.Contains("M.Hot", md, StringComparison.Ordinal);
    }

    [Fact]
    public async Task CompareMicro_OnlyControlLeftInCandidate_MarksInvalid()
    {
        using var temp = new TempDir();
        var basePath = Path.Combine(temp.Path, "base.json");
        var candPath = Path.Combine(temp.Path, "cand.json");

        WriteMicroSummary(
            basePath,
            [
                ("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 220.0, 215.0, 225.0, 232.0),
                ("M.Hot", "M", "Hot", 40.0, 38.0, 42.0, 128.0),
            ]);
        WriteMicroSummary(
            candPath,
            [
                ("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 221.0, 216.0, 226.0, 232.0),
            ]);

        var result = await RunPerfCompareAsync(
            "-Baseline", basePath,
            "-Candidate", candPath,
            "-OutputFormat", "Json",
            "-RequireControl");

        Assert.Equal(2, result.ExitCode);
        using var doc = JsonDocument.Parse(result.StdOut);
        Assert.Equal("INVALID", doc.RootElement.GetProperty("status").GetString());
        var reasons = doc.RootElement.GetProperty("invalidReasons").EnumerateArray().Select(e => e.GetString()).ToArray();
        Assert.Contains(reasons, r => r is not null && r.Contains("M.Hot", StringComparison.Ordinal));
    }

    [Fact]
    public async Task CompareLoad_MissingScenarioFromCandidate_MarksInvalidWithReason()
    {
        using var temp = new TempDir();
        var basePath = Path.Combine(temp.Path, "load-base.json");
        var candPath = Path.Combine(temp.Path, "load-cand.json");

        WriteLoadSummary(
            basePath,
            commit: "1111111",
            cpu: "AMD EPYC 7763",
            os: "Ubuntu 24.04",
            scenarios:
            [
                ("rabbitmq.e2e", "PASSED", 20000.0, 19500.0, 20500.0, 150.0, 300.0),
                ("kafka.e2e", "PASSED", 40000.0, 38000.0, 42000.0, 30.0, 60.0),
            ]);
        WriteLoadSummary(
            candPath,
            commit: "2222222",
            cpu: "AMD EPYC 7763",
            os: "Ubuntu 24.04",
            scenarios:
            [
                ("rabbitmq.e2e", "PASSED", 20100.0, 19600.0, 20600.0, 148.0, 298.0),
            ]);

        var result = await RunPerfCompareAsync(
            "-Baseline", basePath,
            "-Candidate", candPath,
            "-OutputFormat", "Json");

        Assert.Equal(2, result.ExitCode);
        using var doc = JsonDocument.Parse(result.StdOut);
        Assert.Equal("INVALID", doc.RootElement.GetProperty("status").GetString());
        var reasons = doc.RootElement.GetProperty("invalidReasons").EnumerateArray().Select(e => e.GetString()).ToArray();
        Assert.Contains(reasons, r => r is not null && r.Contains("kafka.e2e", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Compare_AllowMissing_AllowsMissingBenchmarksAndScenariosWithWarning()
    {
        using var temp = new TempDir();
        var baseMicro = Path.Combine(temp.Path, "base-micro.json");
        var candMicro = Path.Combine(temp.Path, "cand-micro.json");
        var baseLoad = Path.Combine(temp.Path, "base-load.json");
        var candLoad = Path.Combine(temp.Path, "cand-load.json");
        var outDir = Path.Combine(temp.Path, "out");

        WriteMicroSummary(
            baseMicro,
            [
                ("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 220.0, 215.0, 225.0, 232.0),
                ("M.Hot", "M", "Hot", 40.0, 38.0, 42.0, 128.0),
                ("M.Other", "M", "Other", 60.0, 58.0, 62.0, 128.0),
            ]);
        WriteMicroSummary(
            candMicro,
            [
                ("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 221.0, 216.0, 226.0, 232.0),
                ("M.Other", "M", "Other", 60.0, 58.0, 62.0, 128.0),
            ]);

        WriteLoadSummary(
            baseLoad,
            commit: "1111111",
            cpu: "AMD EPYC 7763",
            os: "Ubuntu 24.04",
            scenarios:
            [
                ("rabbitmq.e2e", "PASSED", 20000.0, 19500.0, 20500.0, 150.0, 300.0),
                ("kafka.e2e", "PASSED", 40000.0, 38000.0, 42000.0, 30.0, 60.0),
            ]);
        WriteLoadSummary(
            candLoad,
            commit: "2222222",
            cpu: "AMD EPYC 7763",
            os: "Ubuntu 24.04",
            scenarios:
            [
                ("rabbitmq.e2e", "PASSED", 20100.0, 19600.0, 20600.0, 148.0, 298.0),
            ]);

        var result = await RunPerfCompareAsync(
            "-MicroBaseline", baseMicro,
            "-MicroCandidate", candMicro,
            "-LoadBaseline", baseLoad,
            "-LoadCandidate", candLoad,
            "-AllowMissing",
            "-OutDir", outDir,
            "-RequireControl");

        Assert.NotEqual(2, result.ExitCode);
        Assert.Equal(0, result.ExitCode);

        using var doc = JsonDocument.Parse(await File.ReadAllTextAsync(Path.Combine(outDir, "perf-compare.json")));
        Assert.Equal("PASS", doc.RootElement.GetProperty("status").GetString());
        var warnings = doc.RootElement.GetProperty("warnings").EnumerateArray().Select(e => e.GetString()).ToArray();
        Assert.Contains(warnings, w => w is not null && w.Contains("M.Hot", StringComparison.Ordinal));
        Assert.Contains(warnings, w => w is not null && w.Contains("kafka.e2e", StringComparison.Ordinal));

        var missing = doc.RootElement.GetProperty("unmatched").GetProperty("missingFromCandidate").EnumerateArray().Select(e => e.GetString()).ToArray();
        Assert.Contains("M.Hot", missing);
        Assert.Contains("kafka.e2e", missing);

        var md = await File.ReadAllTextAsync(Path.Combine(outDir, "perf-compare.md"));
        Assert.Contains("### Warnings", md, StringComparison.Ordinal);
        Assert.Contains("M.Hot", md, StringComparison.Ordinal);
        Assert.Contains("kafka.e2e", md, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Compare_MissingBaselineArgument_Exits3ToolingError()
    {
        using var temp = new TempDir();
        var candPath = Path.Combine(temp.Path, "cand.json");
        WriteMicroSummary(
            candPath,
            [("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 220.0, 215.0, 225.0, 232.0)]);

        var result = await RunPerfCompareAsync(
            "-Action", "Compare",
            "-Candidate", candPath);

        Assert.Equal(3, result.ExitCode);
        Assert.False(string.IsNullOrWhiteSpace(result.StdErr));
    }

    [Fact]
    public async Task Compare_BadOutDir_Exits3ToolingError()
    {
        using var temp = new TempDir();
        var basePath = Path.Combine(temp.Path, "base.json");
        var candPath = Path.Combine(temp.Path, "cand.json");
        var blockingFile = Path.Combine(temp.Path, "not-a-dir");

        WriteMicroSummary(
            basePath,
            [("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 220.0, 215.0, 225.0, 232.0)]);
        WriteMicroSummary(
            candPath,
            [("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 221.0, 216.0, 226.0, 232.0)]);
        await File.WriteAllTextAsync(blockingFile, "file blocking directory creation");

        var result = await RunPerfCompareAsync(
            "-Baseline", basePath,
            "-Candidate", candPath,
            "-OutDir", blockingFile,
            "-OutputFormat", "None");

        Assert.Equal(3, result.ExitCode);
        Assert.False(string.IsNullOrWhiteSpace(result.StdErr));
    }

    [Theory]
    [InlineData("-MicroThresholdPct", "abc")]
    [InlineData("-MicroThresholdPct", "5000")]
    [InlineData("-MicroThresholdPct", "5,5")]
    [InlineData("-MicroThresholdPct", "-1")]
    [InlineData("-MicroThresholdPct", "")]
    [InlineData("-MicroThresholdPct", "   ")]
    [InlineData("-LoadThresholdPct", "abc")]
    [InlineData("-LoadThresholdPct", "5000")]
    [InlineData("-LoadThresholdPct", "5,5")]
    [InlineData("-LoadThresholdPct", "-1")]
    [InlineData("-LoadThresholdPct", "")]
    [InlineData("-LoadThresholdPct", "   ")]
    [InlineData("-ControlThresholdPct", "abc")]
    [InlineData("-ControlThresholdPct", "5000")]
    [InlineData("-ControlThresholdPct", "5,5")]
    [InlineData("-ControlThresholdPct", "-1")]
    [InlineData("-ControlThresholdPct", "")]
    [InlineData("-ControlThresholdPct", "   ")]
    public async Task Compare_InvalidThresholdParameter_Exits3ToolingError(string paramName, string badValue)
    {
        using var temp = new TempDir();
        var basePath = Path.Combine(temp.Path, "base.json");
        var candPath = Path.Combine(temp.Path, "cand.json");
        var outDir = Path.Combine(temp.Path, "out");

        WriteMicroSummary(
            basePath,
            [("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 220.0, 215.0, 225.0, 232.0)]);
        WriteMicroSummary(
            candPath,
            [("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 221.0, 216.0, 226.0, 232.0)]);

        var result = await RunPerfCompareAsync(
            "-Baseline", basePath,
            "-Candidate", candPath,
            paramName, badValue,
            "-OutDir", outDir,
            "-OutputFormat", "None");

        Assert.Equal(3, result.ExitCode);
        Assert.False(string.IsNullOrWhiteSpace(result.StdErr));
        Assert.False(File.Exists(Path.Combine(outDir, "perf-compare.json")));
    }

    [Theory]
    [InlineData("-Action", "Foo")]
    [InlineData("-Action", "")]
    [InlineData("-Action", "   ")]
    [InlineData("-OutputFormat", "Xml")]
    [InlineData("-OutputFormat", "")]
    [InlineData("-OutputFormat", "   ")]
    public async Task Compare_InvalidActionOrOutputFormat_Exits3ToolingError(string paramName, string badValue)
    {
        using var temp = new TempDir();
        var basePath = Path.Combine(temp.Path, "base.json");
        var candPath = Path.Combine(temp.Path, "cand.json");

        WriteMicroSummary(
            basePath,
            [("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 220.0, 215.0, 225.0, 232.0)]);
        WriteMicroSummary(
            candPath,
            [("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 221.0, 216.0, 226.0, 232.0)]);

        var args = paramName == "-Action"
            ? new[] { "-Action", badValue, "-Baseline", basePath, "-Candidate", candPath }
            : new[] { "-Action", "Compare", "-Baseline", basePath, "-Candidate", candPath, paramName, badValue };

        var result = await RunPerfCompareAsync(args);

        Assert.Equal(3, result.ExitCode);
        Assert.False(string.IsNullOrWhiteSpace(result.StdErr));
    }

    [Theory]
    [InlineData("")]
    [InlineData("   ")]
    public async Task Compare_InvalidControlBenchmark_Exits3ToolingError(string badValue)
    {
        using var temp = new TempDir();
        var basePath = Path.Combine(temp.Path, "base.json");
        var candPath = Path.Combine(temp.Path, "cand.json");
        var outDir = Path.Combine(temp.Path, "out");

        WriteMicroSummary(
            basePath,
            [("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 220.0, 215.0, 225.0, 232.0)]);
        WriteMicroSummary(
            candPath,
            [("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 221.0, 216.0, 226.0, 232.0)]);

        var result = await RunPerfCompareAsync(
            "-Baseline", basePath,
            "-Candidate", candPath,
            "-ControlBenchmark", badValue,
            "-OutDir", outDir,
            "-OutputFormat", "None");

        Assert.Equal(3, result.ExitCode);
        Assert.False(string.IsNullOrWhiteSpace(result.StdErr));
        Assert.False(File.Exists(Path.Combine(outDir, "perf-compare.json")));
    }

    [Fact]
    public async Task CompareMicro_ValidDecimalThreshold_Works()
    {
        using var temp = new TempDir();
        var basePath = Path.Combine(temp.Path, "base.json");
        var candPath = Path.Combine(temp.Path, "cand.json");

        // Disjoint [95, 100] vs [101, 109], median +5.3% (> default 5.0%, <= 5.5%)
        WriteMicroSummary(
            basePath,
            [
                ("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 220.0, 215.0, 225.0, 232.0),
                ("M.Borderline", "M", "Borderline", 100.0, 95.0, 100.0, 128.0),
            ]);
        WriteMicroSummary(
            candPath,
            [
                ("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 221.0, 216.0, 226.0, 232.0),
                ("M.Borderline", "M", "Borderline", 105.3, 101.0, 109.0, 128.0),
            ]);

        var result = await RunPerfCompareAsync(
            "-Baseline", basePath,
            "-Candidate", candPath,
            "-MicroThresholdPct", "5.5",
            "-LoadThresholdPct", "12.5",
            "-ControlThresholdPct", "25.5",
            "-OutputFormat", "Json",
            "-RequireControl");

        Assert.Equal(0, result.ExitCode);
        using var doc = JsonDocument.Parse(result.StdOut);
        Assert.Equal("PASS", doc.RootElement.GetProperty("status").GetString());
        var thresholds = doc.RootElement.GetProperty("thresholds");
        Assert.Equal(5.5, thresholds.GetProperty("microPercent").GetDouble(), 3);
        Assert.Equal(12.5, thresholds.GetProperty("loadPercent").GetDouble(), 3);
        Assert.Equal(25.5, thresholds.GetProperty("controlPercent").GetDouble(), 3);
        var row = Assert.Single(doc.RootElement.GetProperty("micro").EnumerateArray(), r => r.GetProperty("methodName").GetString() == "Borderline");
        Assert.Equal("PASS", row.GetProperty("verdict").GetString());
    }

    [Fact]
    public async Task CompareLoad_PassedNoConsumerMatched_Passes()
    {
        using var temp = new TempDir();
        var basePath = Path.Combine(temp.Path, "load-base.json");
        var candPath = Path.Combine(temp.Path, "load-cand.json");

        WriteLoadSummary(
            basePath,
            commit: "1111111",
            cpu: "AMD EPYC 7763",
            os: "Ubuntu 24.04",
            scenarios: [("outbox.sqlserver.enqueue-batch", "PASSED_NO_CONSUMER", 30000.0, 29000.0, 31000.0, 5.0, 15.0)]);
        WriteLoadSummary(
            candPath,
            commit: "2222222",
            cpu: "AMD EPYC 7763",
            os: "Ubuntu 24.04",
            scenarios: [("outbox.sqlserver.enqueue-batch", "PASSED_NO_CONSUMER", 30200.0, 29200.0, 31200.0, 4.9, 14.5)]);

        var result = await RunPerfCompareAsync(
            "-Baseline", basePath,
            "-Candidate", candPath,
            "-OutputFormat", "Json");

        Assert.Equal(0, result.ExitCode);
        using var doc = JsonDocument.Parse(result.StdOut);
        Assert.Equal("PASS", doc.RootElement.GetProperty("status").GetString());
    }

    [Fact]
    public async Task CompareLoad_BaselinePassedVsCandidatePassedNoConsumer_MarksInvalid()
    {
        using var temp = new TempDir();
        var basePath = Path.Combine(temp.Path, "load-base.json");
        var candPath = Path.Combine(temp.Path, "load-cand.json");

        WriteLoadSummary(
            basePath,
            commit: "1111111",
            cpu: "AMD EPYC 7763",
            os: "Ubuntu 24.04",
            scenarios: [("rabbitmq.e2e", "PASSED", 20000.0, 19500.0, 20500.0, 150.0, 300.0)]);
        WriteLoadSummary(
            candPath,
            commit: "2222222",
            cpu: "AMD EPYC 7763",
            os: "Ubuntu 24.04",
            scenarios: [("rabbitmq.e2e", "PASSED_NO_CONSUMER", 25000.0, 24000.0, 26000.0, 100.0, 200.0)]);

        var result = await RunPerfCompareAsync(
            "-Baseline", basePath,
            "-Candidate", candPath,
            "-OutputFormat", "Json");

        Assert.Equal(2, result.ExitCode);
        using var doc = JsonDocument.Parse(result.StdOut);
        Assert.Equal("INVALID", doc.RootElement.GetProperty("status").GetString());
        Assert.False(doc.RootElement.GetProperty("valid").GetBoolean());
    }

    [Theory]
    [InlineData("SKIPPED")]
    [InlineData("ERROR")]
    [InlineData(null)]
    public async Task CompareLoad_NonAllowlistedCandidateStatus_MarksInvalid(string? badStatus)
    {
        using var temp = new TempDir();
        var basePath = Path.Combine(temp.Path, "load-base.json");
        var candPath = Path.Combine(temp.Path, "load-cand.json");

        WriteLoadSummary(
            basePath,
            commit: "1111111",
            cpu: "AMD EPYC 7763",
            os: "Ubuntu 24.04",
            scenarios: [("rabbitmq.e2e", "PASSED", 20000.0, 19500.0, 20500.0, 150.0, 300.0)]);

        var statusLine = badStatus is null ? string.Empty : $"\"status\": \"{badStatus}\",";
        await File.WriteAllTextAsync(candPath, $$"""
        {
          "commit": "2222222",
          "environment": { "cpu": "AMD EPYC 7763", "os": "Ubuntu 24.04" },
          "summaries": [
            {
              "scenario": "rabbitmq.e2e",
              {{statusLine}}
              "medianMsgPerSec": 20100.0,
              "minMsgPerSec": 19600.0,
              "maxMsgPerSec": 20600.0,
              "medianP50Ms": 149.0,
              "medianP99Ms": 295.0,
              "totalMissing": 0
            }
          ]
        }
        """);

        var result = await RunPerfCompareAsync(
            "-Baseline", basePath,
            "-Candidate", candPath,
            "-OutputFormat", "Json");

        Assert.Equal(2, result.ExitCode);
        using var doc = JsonDocument.Parse(result.StdOut);
        Assert.Equal("INVALID", doc.RootElement.GetProperty("status").GetString());
        Assert.False(doc.RootElement.GetProperty("valid").GetBoolean());
    }

    [Theory]
    [InlineData("SKIPPED")]
    [InlineData(null)]
    public async Task CompareLoad_NonAllowlistedBaselineStatus_MarksInvalid(string? badStatus)
    {
        using var temp = new TempDir();
        var basePath = Path.Combine(temp.Path, "load-base.json");
        var candPath = Path.Combine(temp.Path, "load-cand.json");

        var statusLine = badStatus is null ? string.Empty : $"\"status\": \"{badStatus}\",";
        await File.WriteAllTextAsync(basePath, $$"""
        {
          "commit": "1111111",
          "environment": { "cpu": "AMD EPYC 7763", "os": "Ubuntu 24.04" },
          "summaries": [
            {
              "scenario": "rabbitmq.e2e",
              {{statusLine}}
              "medianMsgPerSec": 20000.0,
              "minMsgPerSec": 19500.0,
              "maxMsgPerSec": 20500.0,
              "medianP50Ms": 150.0,
              "medianP99Ms": 300.0,
              "totalMissing": 0
            }
          ]
        }
        """);

        WriteLoadSummary(
            candPath,
            commit: "2222222",
            cpu: "AMD EPYC 7763",
            os: "Ubuntu 24.04",
            scenarios: [("rabbitmq.e2e", "PASSED", 20100.0, 19600.0, 20600.0, 149.0, 295.0)]);

        var result = await RunPerfCompareAsync(
            "-Baseline", basePath,
            "-Candidate", candPath,
            "-OutputFormat", "Json");

        Assert.Equal(2, result.ExitCode);
        using var doc = JsonDocument.Parse(result.StdOut);
        Assert.Equal("INVALID", doc.RootElement.GetProperty("status").GetString());
    }

    [Fact]
    public async Task CompareMicro_MultipleControlRows_ZeroBaselineOrDriftMarksInvalid()
    {
        using var temp = new TempDir();
        var baseZero = Path.Combine(temp.Path, "base-zero.json");
        var candZero = Path.Combine(temp.Path, "cand-zero.json");

        // Pair 1 has bMed = 0.0 (invalid!), Pair 2 has +1% drift (within threshold).
        WriteMicroSummary(
            baseZero,
            [
                ("A4.Baseline_StjDirect(Size: 64)", "A4", "Baseline_StjDirect [Size=64]", 0.0, 0.0, 0.0, 232.0),
                ("A4.Baseline_StjDirect(Size: 1024)", "A4", "Baseline_StjDirect [Size=1024]", 500.0, 490.0, 510.0, 512.0),
                ("M.Send", "M", "Send", 40.0, 39.0, 41.0, 128.0),
            ]);
        WriteMicroSummary(
            candZero,
            [
                ("A4.Baseline_StjDirect(Size: 64)", "A4", "Baseline_StjDirect [Size=64]", 220.0, 215.0, 225.0, 232.0),
                ("A4.Baseline_StjDirect(Size: 1024)", "A4", "Baseline_StjDirect [Size=1024]", 505.0, 495.0, 515.0, 512.0),
                ("M.Send", "M", "Send", 40.0, 39.0, 41.0, 128.0),
            ]);

        var zeroResult = await RunPerfCompareAsync(
            "-Baseline", baseZero,
            "-Candidate", candZero,
            "-OutputFormat", "Json",
            "-RequireControl");

        Assert.Equal(2, zeroResult.ExitCode);
        using var zeroDoc = JsonDocument.Parse(zeroResult.StdOut);
        Assert.Equal("INVALID", zeroDoc.RootElement.GetProperty("status").GetString());
        Assert.Equal("INVALID", zeroDoc.RootElement.GetProperty("controlCheck").GetProperty("status").GetString());

        // Pair 1 drifts +30% while Pair 2 is within +1% -> must be INVALID
        var baseDrift = Path.Combine(temp.Path, "base-drift.json");
        var candDrift = Path.Combine(temp.Path, "cand-drift.json");
        WriteMicroSummary(
            baseDrift,
            [
                ("A4.Baseline_StjDirect(Size: 64)", "A4", "Baseline_StjDirect [Size=64]", 200.0, 195.0, 205.0, 232.0),
                ("A4.Baseline_StjDirect(Size: 1024)", "A4", "Baseline_StjDirect [Size=1024]", 500.0, 490.0, 510.0, 512.0),
            ]);
        WriteMicroSummary(
            candDrift,
            [
                ("A4.Baseline_StjDirect(Size: 64)", "A4", "Baseline_StjDirect [Size=64]", 260.0, 255.0, 265.0, 232.0),
                ("A4.Baseline_StjDirect(Size: 1024)", "A4", "Baseline_StjDirect [Size=1024]", 505.0, 495.0, 515.0, 512.0),
            ]);

        var driftResult = await RunPerfCompareAsync(
            "-Baseline", baseDrift,
            "-Candidate", candDrift,
            "-OutputFormat", "Json",
            "-RequireControl");

        Assert.Equal(2, driftResult.ExitCode);
        using var driftDoc = JsonDocument.Parse(driftResult.StdOut);
        Assert.Equal("INVALID", driftDoc.RootElement.GetProperty("status").GetString());
        Assert.Equal("INVALID", driftDoc.RootElement.GetProperty("controlCheck").GetProperty("status").GetString());
    }

    [Fact]
    public async Task CompareMicro_ZeroBaselineMedian_MarksInvalid()
    {
        using var temp = new TempDir();
        var basePath = Path.Combine(temp.Path, "base.json");
        var candPath = Path.Combine(temp.Path, "cand.json");

        WriteMicroSummary(
            basePath,
            [
                ("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 220.0, 215.0, 225.0, 232.0),
                ("M.Zero", "M", "Zero", 0.0, 0.0, 0.0, 0.0),
            ]);
        WriteMicroSummary(
            candPath,
            [
                ("A4.Baseline_StjDirect", "A4", "Baseline_StjDirect", 221.0, 216.0, 226.0, 232.0),
                ("M.Zero", "M", "Zero", 10.0, 9.0, 11.0, 0.0),
            ]);

        var result = await RunPerfCompareAsync(
            "-Baseline", basePath,
            "-Candidate", candPath,
            "-OutputFormat", "Json",
            "-RequireControl");

        Assert.Equal(2, result.ExitCode);
        using var doc = JsonDocument.Parse(result.StdOut);
        Assert.Equal("INVALID", doc.RootElement.GetProperty("status").GetString());
    }

    [Fact]
    public async Task Compare_DuplicateKeys_And_SingleRepeatRun_EmitWarnings_And_ReportTotalDuplicates()
    {
        using var temp = new TempDir();
        var baseMicro = Path.Combine(temp.Path, "base-micro.json");
        var candMicro = Path.Combine(temp.Path, "cand-micro.json");
        var baseLoad = Path.Combine(temp.Path, "base-load.json");
        var candLoad = Path.Combine(temp.Path, "cand-load.json");
        var outDir = Path.Combine(temp.Path, "out");

        await File.WriteAllTextAsync(baseMicro, """
        {
          "driftThresholdPercent": 20.0,
          "rows": [
            { "fullName": "A4.Baseline_StjDirect", "className": "A4", "methodName": "Baseline_StjDirect", "runCount": 1, "medianMeanNs": 220.0, "minMeanNs": 220.0, "maxMeanNs": 220.0, "medianAllocatedBytes": 232.0 },
            { "fullName": "M.Dup", "className": "M", "methodName": "Dup", "runCount": 1, "medianMeanNs": 50.0, "minMeanNs": 50.0, "maxMeanNs": 50.0, "medianAllocatedBytes": 128.0 },
            { "fullName": "M.Dup", "className": "M", "methodName": "Dup", "runCount": 1, "medianMeanNs": 51.0, "minMeanNs": 51.0, "maxMeanNs": 51.0, "medianAllocatedBytes": 128.0 }
          ],
          "warnings": []
        }
        """);
        await File.WriteAllTextAsync(candMicro, """
        {
          "driftThresholdPercent": 20.0,
          "rows": [
            { "fullName": "A4.Baseline_StjDirect", "className": "A4", "methodName": "Baseline_StjDirect", "runCount": 1, "medianMeanNs": 221.0, "minMeanNs": 221.0, "maxMeanNs": 221.0, "medianAllocatedBytes": 232.0 },
            { "fullName": "M.Dup", "className": "M", "methodName": "Dup", "runCount": 1, "medianMeanNs": 51.0, "minMeanNs": 51.0, "maxMeanNs": 51.0, "medianAllocatedBytes": 128.0 }
          ],
          "warnings": []
        }
        """);

        await File.WriteAllTextAsync(baseLoad, """
        {
          "commit": "1111111",
          "environment": { "cpu": "AMD EPYC 7763", "os": "Ubuntu 24.04" },
          "summaries": [
            {
              "scenario": "rabbitmq.e2e",
              "status": "PASSED",
              "totalRuns": 1,
              "medianMsgPerSec": 20000.0,
              "minMsgPerSec": 20000.0,
              "maxMsgPerSec": 20000.0,
              "medianP50Ms": 150.0,
              "medianP99Ms": 300.0,
              "totalDuplicates": 2,
              "totalMissing": 0
            }
          ]
        }
        """);
        await File.WriteAllTextAsync(candLoad, """
        {
          "commit": "2222222",
          "environment": { "cpu": "AMD EPYC 7763", "os": "Ubuntu 24.04" },
          "summaries": [
            {
              "scenario": "rabbitmq.e2e",
              "status": "PASSED",
              "totalRuns": 1,
              "medianMsgPerSec": 20100.0,
              "minMsgPerSec": 20100.0,
              "maxMsgPerSec": 20100.0,
              "medianP50Ms": 149.0,
              "medianP99Ms": 295.0,
              "totalDuplicates": 5,
              "totalMissing": 0
            }
          ]
        }
        """);

        var result = await RunPerfCompareAsync(
            "-MicroBaseline", baseMicro,
            "-MicroCandidate", candMicro,
            "-LoadBaseline", baseLoad,
            "-LoadCandidate", candLoad,
            "-OutDir", outDir,
            "-RequireControl");

        Assert.Equal(0, result.ExitCode);
        using var doc = JsonDocument.Parse(await File.ReadAllTextAsync(Path.Combine(outDir, "perf-compare.json")));
        var warnings = doc.RootElement.GetProperty("warnings").EnumerateArray().Select(e => e.GetString()).ToArray();
        Assert.Contains(warnings, w => w is not null && w.Contains("Duplicate", StringComparison.OrdinalIgnoreCase) && w.Contains("M.Dup", StringComparison.Ordinal));
        Assert.Contains(warnings, w => w is not null && w.Contains("Repeat 1", StringComparison.OrdinalIgnoreCase));

        var loadRow = Assert.Single(doc.RootElement.GetProperty("load").EnumerateArray());
        Assert.Equal(2L, loadRow.GetProperty("baselineTotalDuplicates").GetInt64());
        Assert.Equal(5L, loadRow.GetProperty("candidateTotalDuplicates").GetInt64());

        var md = await File.ReadAllTextAsync(Path.Combine(outDir, "perf-compare.md"));
        Assert.Contains("2 -> 5", md, StringComparison.Ordinal);
    }

    [Fact]
    public async Task RunPwshAsync_InteractivePrompt_FailsPromptlyWithoutHanging()
    {
        var result = await RunPwshAsync(
            TimeSpan.FromSeconds(10),
            "-Command",
            "$ErrorActionPreference = 'Stop'; Read-Host 'prompt'");

        Assert.NotEqual(0, result.ExitCode);
        Assert.False(string.IsNullOrWhiteSpace(result.StdErr));
    }

    [Fact]
    public async Task RunPwshAsync_OnTimeout_KillsProcessTreeAndIncludesCapturedOutput()
    {
        var ex = await Assert.ThrowsAsync<TimeoutException>(() => RunPwshAsync(
            TimeSpan.FromSeconds(8),
            "-Command",
            "[Console]::Out.WriteLine('before-sleep-stdout'); [Console]::Out.Flush(); [Console]::Error.WriteLine('before-sleep-stderr'); [Console]::Error.Flush(); Start-Sleep -Seconds 30"));

        Assert.Contains("before-sleep-stdout", ex.Message, StringComparison.Ordinal);
        Assert.Contains("before-sleep-stderr", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task RunPwshAsync_OrphanedGrandchildHoldingPipe_ThrowsTimeoutExceptionAndKillsTree()
    {
        using var temp = new TempDir();
        var pidFile = Path.Combine(temp.Path, "grandchild.pid");
        var grandchildEncoded = Convert.ToBase64String(System.Text.Encoding.Unicode.GetBytes("Start-Sleep -Seconds 25"));
        var parentScript = $"""
            $psi = [System.Diagnostics.ProcessStartInfo]::new('pwsh', '-NoProfile -NonInteractive -EncodedCommand {grandchildEncoded}')
            $psi.UseShellExecute = $false
            $child = [System.Diagnostics.Process]::Start($psi)
            [System.IO.File]::WriteAllText('{pidFile.Replace("'", "''", StringComparison.Ordinal)}', $child.Id.ToString([System.Globalization.CultureInfo]::InvariantCulture))
            [Console]::Out.WriteLine('child-stdout')
            [Console]::Out.Flush()
            """;
        var parentEncoded = Convert.ToBase64String(System.Text.Encoding.Unicode.GetBytes(parentScript));

        try
        {
            var ex = await Assert.ThrowsAsync<TimeoutException>(() => RunPwshAsync(
                TimeSpan.FromSeconds(8),
                "-EncodedCommand",
                parentEncoded).WaitAsync(TimeSpan.FromSeconds(18)));

            Assert.Contains("pwsh timed out", ex.Message, StringComparison.Ordinal);
            Assert.Contains("child-stdout", ex.Message, StringComparison.Ordinal);

            if (OperatingSystem.IsWindows())
            {
                Assert.True(File.Exists(pidFile));
                var pid = int.Parse(File.ReadAllText(pidFile).Trim(), CultureInfo.InvariantCulture);
                try
                {
                    using var proc = Process.GetProcessById(pid);
                    Assert.True(proc.HasExited || proc.WaitForExit(1000));
                }
                catch (ArgumentException)
                {
                    // Already exited.
                }
            }
        }
        finally
        {
            if (File.Exists(pidFile) &&
                int.TryParse(File.ReadAllText(pidFile).Trim(), NumberStyles.Integer, CultureInfo.InvariantCulture, out var pid))
            {
                try
                {
                    using var proc = Process.GetProcessById(pid);
                    if (!proc.HasExited)
                    {
                        proc.Kill(entireProcessTree: true);
                    }
                }
                catch
                {
                    // Best-effort cleanup.
                }
            }
        }
    }

    private static Task<(int ExitCode, string StdOut, string StdErr)> RunPerfCompareAsync(params string[] args)
    {
        var pwshArgs = new string[args.Length + 2];
        pwshArgs[0] = "-File";
        pwshArgs[1] = ScriptPath;
        args.CopyTo(pwshArgs, 2);
        return RunPwshAsync(TimeSpan.FromSeconds(60), pwshArgs);
    }

    private static async Task<(int ExitCode, string StdOut, string StdErr)> RunPwshAsync(
        TimeSpan timeout,
        params string[] pwshArgs)
    {
        var psi = new ProcessStartInfo("pwsh")
        {
            WorkingDirectory = RepoRoot,
            UseShellExecute = false,
            RedirectStandardInput = true,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        psi.ArgumentList.Add("-NoProfile");
        psi.ArgumentList.Add("-NonInteractive");
        foreach (var arg in pwshArgs)
        {
            psi.ArgumentList.Add(arg);
        }

        using var process = Process.Start(psi) ?? throw new InvalidOperationException("Failed to start pwsh.");
        process.StandardInput.Close();
        var stdoutBuffer = new System.Text.StringBuilder();
        var stderrBuffer = new System.Text.StringBuilder();
        var streamGate = new object();
        var stdoutTask = DrainReaderAsync(process.StandardOutput, stdoutBuffer, streamGate);
        var stderrTask = DrainReaderAsync(process.StandardError, stderrBuffer, streamGate);
        using var cts = new CancellationTokenSource(timeout);

        try
        {
            await process.WaitForExitAsync(cts.Token);
            await Task.WhenAll(stdoutTask, stderrTask).WaitAsync(cts.Token);
        }
        catch (OperationCanceledException) when (cts.IsCancellationRequested)
        {
            try
            {
                // Do not guard on HasExited: descendants can outlive pwsh while holding stdout/stderr open.
                process.Kill(entireProcessTree: true);
            }
            catch
            {
                // Best-effort cleanup of the child process tree on timeout.
            }

            try
            {
                using var drainCts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
                await Task.WhenAll(process.WaitForExitAsync(drainCts.Token), stdoutTask, stderrTask)
                    .WaitAsync(drainCts.Token);
            }
            catch
            {
                // Ignore stream drain failures/timeouts after killing the process tree; observe any residual faults.
                ObserveTaskFault(stdoutTask);
                ObserveTaskFault(stderrTask);
            }

            string capturedOut;
            string capturedErr;
            lock (streamGate)
            {
                capturedOut = stdoutBuffer.ToString();
                capturedErr = stderrBuffer.ToString();
            }

            var argsSummary = string.Join(" ", psi.ArgumentList.Select(a => $"\"{a}\""));
            throw new TimeoutException(
                $"pwsh timed out after {timeout.TotalSeconds:F1}s (args: {argsSummary}).{Environment.NewLine}" +
                $"StdOut:{Environment.NewLine}{capturedOut}{Environment.NewLine}" +
                $"StdErr:{Environment.NewLine}{capturedErr}");
        }

        lock (streamGate)
        {
            return (process.ExitCode, stdoutBuffer.ToString(), stderrBuffer.ToString());
        }
    }

    private static async Task DrainReaderAsync(StreamReader reader, System.Text.StringBuilder buffer, object gate)
    {
        var chunk = new char[4096];
        while (true)
        {
            var read = await reader.ReadAsync(chunk.AsMemory());
            if (read == 0)
            {
                break;
            }

            lock (gate)
            {
                buffer.Append(chunk, 0, read);
            }
        }
    }

    private static void ObserveTaskFault(Task task)
    {
        _ = task.ContinueWith(
            static t => _ = t.Exception,
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }

    private static void WriteMicroSummary(
        string path,
        IEnumerable<(string FullName, string ClassName, string MethodName, double MedianNs, double MinNs, double MaxNs, double Alloc)> rows)
    {
        var payload = new
        {
            driftThresholdPercent = 20.0,
            rows = rows.Select(r => new
            {
                fullName = r.FullName,
                className = r.ClassName,
                methodName = r.MethodName,
                runCount = 3,
                medianMeanNs = r.MedianNs,
                minMeanNs = r.MinNs,
                maxMeanNs = r.MaxNs,
                spreadPercent = r.MinNs > 0 ? ((r.MaxNs - r.MinNs) / r.MinNs) * 100.0 : 0.0,
                medianErrorNs = 1.5,
                medianAllocatedBytes = r.Alloc,
                runs = Array.Empty<object>(),
            }).ToArray(),
            warnings = Array.Empty<string>(),
        };

        File.WriteAllText(path, JsonSerializer.Serialize(payload, JsonOptions));
    }

    private static void WriteLoadSummary(
        string path,
        string commit,
        string cpu,
        string os,
        IEnumerable<(string Scenario, string Status, double MedianTps, double MinTps, double MaxTps, double P50Ms, double P99Ms)> scenarios)
    {
        var payload = new
        {
            commit,
            label = "test",
            environment = new
            {
                cpu,
                isHybridCpu = false,
                affinity = "auto -> none",
                powerSource = "AC",
                powerPlan = "Performance",
                ram = "32.0 GiB",
                os,
                dotnetSdk = "10.0.100",
                runtime = ".NET 10.0",
                dockerVersion = "27.0",
                wsl2Kernel = "n/a",
                images = Array.Empty<string>(),
            },
            summaries = scenarios.Select(s =>
            {
                var isPassed = s.Status is "PASSED" or "PASSED_NO_CONSUMER";
                return new
                {
                    scenario = s.Scenario,
                    status = s.Status,
                    passedRuns = isPassed ? 3 : 0,
                    totalRuns = 3,
                    medianMsgPerSec = s.MedianTps,
                    minMsgPerSec = s.MinTps,
                    maxMsgPerSec = s.MaxTps,
                    medianP50Ms = s.P50Ms,
                    medianP90Ms = s.P50Ms * 1.5,
                    medianP99Ms = s.P99Ms,
                    maxLatencyMs = s.P99Ms * 1.2,
                    medianClientCpuPercent = 10.0,
                    medianAllocBytesPerMessage = 8000.0,
                    totalDuplicates = 0L,
                    totalMissing = isPassed ? 0L : 10L,
                };
            }).ToArray(),
            runs = Array.Empty<object>(),
        };

        File.WriteAllText(path, JsonSerializer.Serialize(payload, JsonOptions));
    }

    private static void WriteEnvironmentMd(string path, string commit, string cpu, string os)
    {
        var content = $"""
            # Benchmark environment

            | Item | Value |
            |---|---|
            | Project | `tests/Benchmarks/Aster.Benchmarks.Messaging` (net10.0, Release) |
            | Commit | `{commit}` |
            | OS | {os} |
            | CPU | {cpu} |
            | Affinity | auto -> 0xFFF |
            | Power plan | High performance |
            | Power source (AC/Battery) | AC (100%) |
            """;
        File.WriteAllText(path, content);
    }

    private static string FindRepoRoot()
    {
        var dir = new DirectoryInfo(AppContext.BaseDirectory);
        while (dir is not null)
        {
            if (File.Exists(Path.Combine(dir.FullName, "Aster.slnx")))
            {
                return dir.FullName;
            }
            dir = dir.Parent;
        }
        throw new InvalidOperationException("Could not locate Aster.slnx.");
    }

    private sealed class TempDir : IDisposable
    {
        public string Path { get; } = System.IO.Path.Combine(
            System.IO.Path.GetTempPath(),
            $"aster-perf-compare-{Guid.NewGuid().ToString("N", CultureInfo.InvariantCulture)}");

        public TempDir() => Directory.CreateDirectory(Path);

        public void Dispose()
        {
            if (Directory.Exists(Path))
            {
                Directory.Delete(Path, recursive: true);
            }
        }
    }
}
