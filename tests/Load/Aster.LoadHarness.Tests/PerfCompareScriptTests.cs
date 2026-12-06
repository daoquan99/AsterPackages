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
    }

    private static async Task<(int ExitCode, string StdOut, string StdErr)> RunPerfCompareAsync(params string[] args)
    {
        var psi = new ProcessStartInfo("pwsh")
        {
            WorkingDirectory = RepoRoot,
            UseShellExecute = false,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
        };
        psi.ArgumentList.Add("-NoProfile");
        psi.ArgumentList.Add("-File");
        psi.ArgumentList.Add(ScriptPath);
        foreach (var arg in args)
        {
            psi.ArgumentList.Add(arg);
        }

        using var process = Process.Start(psi) ?? throw new InvalidOperationException("Failed to start pwsh.");
        var stdoutTask = process.StandardOutput.ReadToEndAsync();
        var stderrTask = process.StandardError.ReadToEndAsync();
        await process.WaitForExitAsync();
        return (process.ExitCode, await stdoutTask, await stderrTask);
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
            summaries = scenarios.Select(s => new
            {
                scenario = s.Scenario,
                status = s.Status,
                passedRuns = s.Status == "PASSED" ? 3 : 0,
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
                totalMissing = s.Status == "PASSED" ? 0L : 10L,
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
