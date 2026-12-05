using System.Diagnostics;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using Aster.BenchTools;

namespace Aster.LoadHarness.Reporting;

/// <summary>
/// Environment metadata captured for load harness reports (tech-design-p10 §3.3, ADR-025).
/// </summary>
public sealed record LoadEnvironmentSnapshot
{
    public required string CommitSha { get; init; }
    public required string OsDescription { get; init; }
    public required string Architecture { get; init; }
    public required string RuntimeDescription { get; init; }
    public required int LogicalCpuCount { get; init; }
    public required string CpuModel { get; init; }
    public required string TotalRam { get; init; }
    public required string DockerVersion { get; init; }
    public required string Wsl2Kernel { get; init; }
    public bool IsHybridCpu { get; init; }
    public string Affinity { get; init; } = "none";
    public string PowerSource { get; init; } = "unknown";
    public string PowerPlan { get; init; } = "n/a";
    public string ContainerLimits { get; init; } =
        "2 CPU (NanoCPUs=2000000000), 2 GiB RAM (Memory=2147483648; MSSQL_MEMORY_LIMIT_MB=2048 for SQL Server); Ryuk enabled";

    public static LoadEnvironmentSnapshot Collect(string commitSha, string affinitySpec = "auto")
    {
        var dockerVersion = RunQuickCommand("docker", "version --format \"{{.Server.Version}}\"") ?? "unknown";
        var wslKernel = RunQuickCommand("docker", "info --format \"{{.KernelVersion}}\"") ?? "unknown";
        var cpu = "unknown";
        var ram = "unknown";
        var powerPlan = "n/a";

        if (OperatingSystem.IsWindows())
        {
            cpu = RunQuickCommand(
                "powershell",
                "-NoProfile -Command \"(Get-CimInstance Win32_Processor | Select-Object -First 1).Name.Trim()\"") ?? "unknown";
            var ramBytesText = RunQuickCommand(
                "powershell",
                "-NoProfile -Command \"(Get-CimInstance Win32_ComputerSystem).TotalPhysicalMemory\"");
            if (long.TryParse(ramBytesText, NumberStyles.Integer, CultureInfo.InvariantCulture, out var ramBytes) && ramBytes > 0)
            {
                ram = string.Create(CultureInfo.InvariantCulture, $"{ramBytes / (1024.0 * 1024.0 * 1024.0):F1} GiB");
            }

            powerPlan = RunQuickCommand("powercfg", "/getactivescheme") ?? "n/a";
        }

        var topology = CpuTopologyDetector.Detect();
        var affinityRes = CpuTopologyDetector.ResolveAffinity(affinitySpec, topology);
        var powerSource = CpuTopologyDetector.GetPowerSource();
        var affinityDisplay = affinityRes.Applied
            ? $"{affinityRes.Mode} -> {affinityRes.HexMask} ({affinityRes.Reason})"
            : $"{affinityRes.Mode} -> none ({affinityRes.Reason})";

        return new LoadEnvironmentSnapshot
        {
            CommitSha = commitSha,
            OsDescription = RuntimeInformation.OSDescription,
            Architecture = RuntimeInformation.OSArchitecture.ToString(),
            RuntimeDescription = RuntimeInformation.FrameworkDescription,
            LogicalCpuCount = Environment.ProcessorCount,
            CpuModel = cpu,
            TotalRam = ram,
            DockerVersion = dockerVersion,
            Wsl2Kernel = wslKernel,
            IsHybridCpu = topology.IsHybrid,
            Affinity = affinityDisplay,
            PowerSource = powerSource.DisplayText,
            PowerPlan = powerPlan,
        };
    }

    private static string? RunQuickCommand(string fileName, string arguments)
    {
        try
        {
            var psi = new ProcessStartInfo(fileName, arguments)
            {
                UseShellExecute = false,
                RedirectStandardOutput = true,
                RedirectStandardError = true,
            };
            using var p = Process.Start(psi);
            if (p is null)
            {
                return null;
            }

            var output = p.StandardOutput.ReadToEnd().Trim();
            p.WaitForExit(4000);
            return p.ExitCode == 0 && !string.IsNullOrWhiteSpace(output) ? output : null;
        }
        catch
        {
            return null;
        }
    }
}

/// <summary>
/// Aggregated median and min-max metrics across repeated runs of a single scenario (ADR-025 §5).
/// </summary>
public sealed record LoadScenarioAggregate
{
    public required string Scenario { get; init; }
    public required int PassedRuns { get; init; }
    public required int TotalRuns { get; init; }
    public bool HasNoConsumerRuns { get; init; }
    public bool AllPassed => TotalRuns > 0 && PassedRuns == TotalRuns;
    public double MedianMsgPerSec { get; init; }
    public double? MedianDrainMsgPerSec { get; init; }
    public double MinMsgPerSec { get; init; }
    public double MaxMsgPerSec { get; init; }
    public double MedianP50Ms { get; init; }
    public double MinP50Ms { get; init; }
    public double MaxP50Ms { get; init; }
    public double MedianP90Ms { get; init; }
    public double MedianP99Ms { get; init; }
    public double MinP99Ms { get; init; }
    public double MaxP99Ms { get; init; }
    public double MaxLatencyMs { get; init; }
    public double MedianClientCpuPercent { get; init; }
    public double MedianAllocBytesPerMessage { get; init; }
    public long TotalDuplicates { get; init; }
    public long TotalMissing { get; init; }
    public IReadOnlyList<string> ContainerImages { get; init; } = [];
}

/// <summary>
/// Consolidated Markdown and JSON report formatter for ASTER load harness results (§3.3, ADR-025).
/// </summary>
public static class LoadReportSummary
{
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        WriteIndented = true,
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
    };

    public static double ComputeMedian(IReadOnlyList<double> values)
    {
        if (values.Count == 0)
        {
            return 0.0;
        }

        var sorted = values.OrderBy(static v => v).ToArray();
        var mid = sorted.Length / 2;
        return sorted.Length % 2 == 0
            ? (sorted[mid - 1] + sorted[mid]) / 2.0
            : sorted[mid];
    }

    public static LoadScenarioAggregate AggregateScenario(string scenario, IReadOnlyList<LoadRunResult> runs)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(scenario);
        ArgumentNullException.ThrowIfNull(runs);

        var validRuns = runs.Where(static r => r.Passed && r.MissingMessages == 0).ToArray();
        var throughputSource = validRuns.Length > 0 ? validRuns : [.. runs];
        var throughputValues = throughputSource.Select(static r => r.MessagesPerSecond).ToArray();
        var p50Values = runs.Select(static r => r.LatencyP50Ms).ToArray();
        var p90Values = runs.Select(static r => r.LatencyP90Ms).ToArray();
        var p99Values = runs.Select(static r => r.LatencyP99Ms).ToArray();
        var cpuValues = runs.Select(static r => r.ClientCpuPercent).ToArray();
        var allocValues = runs.Select(static r => r.AllocBytesPerMessage).ToArray();

        var drainValues = validRuns
            .Select(static r => r.DrainMessagesPerSecond)
            .Where(static d => d.HasValue)
            .Select(static d => d!.Value)
            .ToArray();

        return new LoadScenarioAggregate
        {
            Scenario = scenario,
            PassedRuns = validRuns.Length,
            TotalRuns = runs.Count,
            HasNoConsumerRuns = runs.Any(static r => r.NoConsumer),
            MedianMsgPerSec = validRuns.Length == runs.Count && runs.Count > 0 ? ComputeMedian(throughputValues) : 0.0,
            MedianDrainMsgPerSec = validRuns.Length == runs.Count && drainValues.Length == runs.Count && runs.Count > 0
                ? ComputeMedian(drainValues)
                : null,
            MinMsgPerSec = throughputValues.Length > 0 ? throughputValues.Min() : 0.0,
            MaxMsgPerSec = throughputValues.Length > 0 ? throughputValues.Max() : 0.0,
            MedianP50Ms = ComputeMedian(p50Values),
            MinP50Ms = p50Values.Length > 0 ? p50Values.Min() : 0.0,
            MaxP50Ms = p50Values.Length > 0 ? p50Values.Max() : 0.0,
            MedianP90Ms = ComputeMedian(p90Values),
            MedianP99Ms = ComputeMedian(p99Values),
            MinP99Ms = p99Values.Length > 0 ? p99Values.Min() : 0.0,
            MaxP99Ms = p99Values.Length > 0 ? p99Values.Max() : 0.0,
            MaxLatencyMs = runs.Count > 0 ? runs.Max(static r => r.LatencyMaxMs) : 0.0,
            MedianClientCpuPercent = ComputeMedian(cpuValues),
            MedianAllocBytesPerMessage = ComputeMedian(allocValues),
            TotalDuplicates = runs.Sum(static r => r.DuplicateMessages),
            TotalMissing = runs.Sum(static r => r.MissingMessages),
            ContainerImages = runs.Select(static r => r.ContainerImage)
                .Where(static i => !string.IsNullOrWhiteSpace(i))
                .Cast<string>()
                .Distinct(StringComparer.Ordinal)
                .ToArray(),
        };
    }

    public static string FormatConsolidatedMarkdown(
        LoadEnvironmentSnapshot env,
        LoadOptions options,
        IReadOnlyList<LoadScenarioAggregate> summaries,
        IReadOnlyList<LoadRunResult> allRuns,
        string reproduceCommand,
        string title = "ASTER Load Harness Report")
    {
        var sb = new StringBuilder();
        sb.AppendLine(CultureInfo.InvariantCulture, $"# {title}");
        sb.AppendLine();
        sb.AppendLine("## Environment");
        sb.AppendLine();
        sb.AppendLine(CultureInfo.InvariantCulture, $"- **Commit:** `{env.CommitSha}`");
        sb.AppendLine(CultureInfo.InvariantCulture, $"- **CPU:** {env.CpuModel} ({env.LogicalCpuCount} logical CPUs)");
        sb.AppendLine(CultureInfo.InvariantCulture, $"- **Hybrid CPU:** {(env.IsHybridCpu ? "yes" : "no")}");
        sb.AppendLine(CultureInfo.InvariantCulture, $"- **Process affinity:** {env.Affinity}");
        sb.AppendLine(CultureInfo.InvariantCulture, $"- **Power source / plan:** {env.PowerSource} / {env.PowerPlan}");
        sb.AppendLine(CultureInfo.InvariantCulture, $"- **RAM:** {env.TotalRam}");
        sb.AppendLine(CultureInfo.InvariantCulture, $"- **OS:** {env.OsDescription} ({env.Architecture})");
        sb.AppendLine(CultureInfo.InvariantCulture, $"- **.NET Runtime:** {env.RuntimeDescription}");
        sb.AppendLine(CultureInfo.InvariantCulture, $"- **Docker Engine / Desktop:** {env.DockerVersion}");
        sb.AppendLine(CultureInfo.InvariantCulture, $"- **WSL2 Kernel:** {env.Wsl2Kernel}");
        sb.AppendLine(CultureInfo.InvariantCulture, $"- **Container limits:** {env.ContainerLimits}");
        var prefetchDisplay = options.RabbitAutoPrefetch ? "auto" : options.Prefetch.ToString(CultureInfo.InvariantCulture);
        var budgetDisplay = options.RabbitPrefetchBudgetBytes switch
        {
            null => "default",
            0 => "unlimited",
            { } bytes => bytes.ToString(CultureInfo.InvariantCulture),
        };
        sb.AppendLine(CultureInfo.InvariantCulture, $"- **Knobs:** `messages={options.Messages}`, `warmup={options.Warmup}`, `payload-bytes={options.PayloadBytes}`, `producers={options.Producers}`, `consumer-concurrency={options.ConsumerConcurrency}`, `prefetch={prefetchDisplay}`, `repeat={options.Repeat}`, `publish-mode={(options.PublishMode == PublishMode.Batch ? "batch" : "single")}`, `batch-size={options.BatchSize}`, `outbox-concurrency={options.OutboxConcurrency}`, `outbox-batch={options.OutboxBatch}`, `kafka-linger-ms={options.KafkaLingerMs?.ToString(CultureInfo.InvariantCulture) ?? "default"}`, `kafka-batch-bytes={options.KafkaBatchBytes?.ToString(CultureInfo.InvariantCulture) ?? "default"}`, `kafka-compression={options.KafkaCompression.ToString().ToLowerInvariant()}`, `inbox-duplicates={options.InboxDuplicates.ToString("F2", CultureInfo.InvariantCulture)}`, `inbox-check={(options.InboxCheck == InboxCheckMode.CheckFirst ? "check-first" : "insert-first")}`, `affinity={options.Affinity}`, `rabbit-separate-connections={(options.RabbitSeparateConnections is { } sep ? (sep ? "true" : "false") : "default")}`, `rabbit-publisher-channels={options.RabbitPublisherChannels?.ToString(CultureInfo.InvariantCulture) ?? "default"}`, `rabbit-prefetch-budget-bytes={budgetDisplay}`, `rabbit-max-message-bytes={options.RabbitMaxMessageBytes?.ToString(CultureInfo.InvariantCulture) ?? "default"}`");

        var images = summaries.SelectMany(static s => s.ContainerImages).Distinct(StringComparer.Ordinal).ToArray();
        if (images.Length > 0)
        {
            sb.AppendLine("- **Container images (with digests):**");
            foreach (var img in images)
            {
                sb.AppendLine(CultureInfo.InvariantCulture, $"  - `{img}`");
            }
        }

        sb.AppendLine();
        sb.AppendLine("## Summary (Median and Min-Max)");
        sb.AppendLine();
        var includeDrainColumn = summaries.Any(static s => s.MedianDrainMsgPerSec.HasValue)
            || allRuns.Any(static r => r.DrainMessagesPerSecond.HasValue);
        if (includeDrainColumn)
        {
            sb.AppendLine("| Scenario | Status | Passed | Msg/s median (min-max) | Drain Msg/s | p50 ms (min-max) | p90 ms | p99 ms (min-max) | Max ms | Client CPU% | Alloc B/msg | Duplicates | Missing |");
            sb.AppendLine("|---|---|---:|---|---:|---|---:|---|---:|---:|---:|---:|---:|");
        }
        else
        {
            sb.AppendLine("| Scenario | Status | Passed | Msg/s median (min-max) | p50 ms (min-max) | p90 ms | p99 ms (min-max) | Max ms | Client CPU% | Alloc B/msg | Duplicates | Missing |");
            sb.AppendLine("|---|---|---:|---|---:|---:|---|---:|---:|---:|---:|---:|");
        }

        foreach (var s in summaries)
        {
            var status = s.AllPassed
                ? (s.HasNoConsumerRuns ? "PASSED_NO_CONSUMER" : "PASSED")
                : "FAILED";
            var msgPerSec = s.AllPassed
                ? string.Create(CultureInfo.InvariantCulture, $"{s.MedianMsgPerSec:F1} ({s.MinMsgPerSec:F1}-{s.MaxMsgPerSec:F1})")
                : "n/a";
            var p50 = string.Create(CultureInfo.InvariantCulture, $"{s.MedianP50Ms:F2} ({s.MinP50Ms:F2}-{s.MaxP50Ms:F2})");
            var p99 = string.Create(CultureInfo.InvariantCulture, $"{s.MedianP99Ms:F2} ({s.MinP99Ms:F2}-{s.MaxP99Ms:F2})");
            if (includeDrainColumn)
            {
                var drainCell = s.AllPassed && s.MedianDrainMsgPerSec is { } drain
                    ? drain.ToString("F1", CultureInfo.InvariantCulture)
                    : "n/a";
                sb.AppendLine(string.Create(
                    CultureInfo.InvariantCulture,
                    $"| `{s.Scenario}` | {status} | {s.PassedRuns}/{s.TotalRuns} | {msgPerSec} | {drainCell} | {p50} | {s.MedianP90Ms:F2} | {p99} | {s.MaxLatencyMs:F2} | {s.MedianClientCpuPercent:F1} | {s.MedianAllocBytesPerMessage:F0} | {s.TotalDuplicates} | {s.TotalMissing} |"));
            }
            else
            {
                sb.AppendLine(string.Create(
                    CultureInfo.InvariantCulture,
                    $"| `{s.Scenario}` | {status} | {s.PassedRuns}/{s.TotalRuns} | {msgPerSec} | {p50} | {s.MedianP90Ms:F2} | {p99} | {s.MaxLatencyMs:F2} | {s.MedianClientCpuPercent:F1} | {s.MedianAllocBytesPerMessage:F0} | {s.TotalDuplicates} | {s.TotalMissing} |"));
            }
        }

        sb.AppendLine();
        sb.AppendLine("## Per-Run Results");
        sb.AppendLine();
        if (includeDrainColumn)
        {
            sb.AppendLine("| Scenario | Run | Status | Expected | Received | Duplicates | Missing | Msg/s | Drain Msg/s | p50 (ms) | p90 (ms) | p99 (ms) | Max (ms) | Client CPU% | Alloc (B/msg) |");
            sb.AppendLine("|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|");
        }
        else
        {
            sb.AppendLine("| Scenario | Run | Status | Expected | Received | Duplicates | Missing | Msg/s | p50 (ms) | p90 (ms) | p99 (ms) | Max (ms) | Client CPU% | Alloc (B/msg) |");
            sb.AppendLine("|---|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|");
        }

        foreach (var r in allRuns)
        {
            var status = r.EffectiveStatus;
            var isPassedStatus = status is "PASSED" or "PASSED_NO_CONSUMER";
            var throughput = isPassedStatus ? r.MessagesPerSecond.ToString("F1", CultureInfo.InvariantCulture) : "n/a";
            if (includeDrainColumn)
            {
                var drainCell = isPassedStatus && r.DrainMessagesPerSecond is { } drain
                    ? drain.ToString("F1", CultureInfo.InvariantCulture)
                    : "n/a";
                sb.AppendLine(string.Create(
                    CultureInfo.InvariantCulture,
                    $"| `{r.Scenario}` | {r.RunIndex} | {status} | {r.ExpectedMessages} | {r.UniqueReceivedMessages} | {r.DuplicateMessages} | {r.MissingMessages} | {throughput} | {drainCell} | {r.LatencyP50Ms:F2} | {r.LatencyP90Ms:F2} | {r.LatencyP99Ms:F2} | {r.LatencyMaxMs:F2} | {r.ClientCpuPercent:F1} | {r.AllocBytesPerMessage:F0} |"));
            }
            else
            {
                sb.AppendLine(string.Create(
                    CultureInfo.InvariantCulture,
                    $"| `{r.Scenario}` | {r.RunIndex} | {status} | {r.ExpectedMessages} | {r.UniqueReceivedMessages} | {r.DuplicateMessages} | {r.MissingMessages} | {throughput} | {r.LatencyP50Ms:F2} | {r.LatencyP90Ms:F2} | {r.LatencyP99Ms:F2} | {r.LatencyMaxMs:F2} | {r.ClientCpuPercent:F1} | {r.AllocBytesPerMessage:F0} |"));
            }
        }

        sb.AppendLine();
        sb.AppendLine("## Limits");
        sb.AppendLine();
        sb.AppendLine("- Measured on a single laptop with Docker Desktop (VM/WSL2); client and broker share the same host and virtual network.");
        sb.AppendLine("- Broker and database container CPU usage is not reported by Testcontainers (client process CPU% only).");
        sb.AppendLine("- Process affinity is applied after startup; .NET ThreadPool sizing reflects the startup logical processor count (`Environment.ProcessorCount`).");
        sb.AppendLine("- Numbers are not production capacity claims; compare only before/after runs on the same machine and configuration.");
        sb.AppendLine();
        sb.AppendLine("## Reproduce");
        sb.AppendLine();
        sb.AppendLine("```powershell");
        sb.AppendLine(reproduceCommand);
        sb.AppendLine("```");

        return sb.ToString();
    }

    public static string FormatJsonReport(
        LoadEnvironmentSnapshot env,
        LoadOptions options,
        IReadOnlyList<LoadScenarioAggregate> summaries,
        IReadOnlyList<LoadRunResult> allRuns) =>
        JsonSerializer.Serialize(new
        {
            environment = env,
            knobs = options,
            summaries,
            runs = allRuns,
        }, JsonOptions);
}
