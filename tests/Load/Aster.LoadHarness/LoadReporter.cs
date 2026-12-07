using System.Globalization;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;
using Aster.BenchTools;

namespace Aster.LoadHarness;

public static class LoadReporter
{
    private static readonly UTF8Encoding Utf8NoBom = new(encoderShouldEmitUTF8Identifier: false);
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        WriteIndented = false,
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
    };

    public static string GetJsonLinesPath(string outputDirectory, string scenario)
        => Path.Combine(outputDirectory, $"{scenario}.jsonl");

    public static void InitializeJsonLinesFile(string outputDirectory, string scenario)
    {
        Directory.CreateDirectory(outputDirectory);
        File.WriteAllText(GetJsonLinesPath(outputDirectory, scenario), string.Empty, Utf8NoBom);
    }

    public static async Task AppendJsonLineAsync(
        string outputDirectory,
        string commitSha,
        LoadOptions options,
        LoadRunResult run)
    {
        Directory.CreateDirectory(outputDirectory);
        var jsonLinesPath = GetJsonLinesPath(outputDirectory, options.Scenario);
        var line = SerializeJsonLine(commitSha, options, run);
        await File.AppendAllTextAsync(jsonLinesPath, line + "\n", Utf8NoBom, CancellationToken.None).ConfigureAwait(false);
    }

    public static async Task WriteSummaryMarkdownAsync(
        string outputDirectory,
        string commitSha,
        LoadOptions options,
        IReadOnlyList<LoadRunResult> runs,
        string reproduceCommand)
    {
        Directory.CreateDirectory(outputDirectory);
        var mdPath = Path.Combine(outputDirectory, "summary.md");
        var md = BuildSummaryMarkdown(commitSha, options, runs, reproduceCommand);
        await File.WriteAllTextAsync(mdPath, md, Utf8NoBom, CancellationToken.None).ConfigureAwait(false);
    }

    public static async Task WriteReportsAsync(
        string outputDirectory,
        string commitSha,
        LoadOptions options,
        IReadOnlyList<LoadRunResult> runs,
        string reproduceCommand)
    {
        InitializeJsonLinesFile(outputDirectory, options.Scenario);
        foreach (var run in runs)
        {
            await AppendJsonLineAsync(outputDirectory, commitSha, options, run).ConfigureAwait(false);
        }

        await WriteSummaryMarkdownAsync(outputDirectory, commitSha, options, runs, reproduceCommand).ConfigureAwait(false);
    }

    private static string SerializeJsonLine(string commitSha, LoadOptions options, LoadRunResult run)
    {
        var dto = new JsonRunLine(
            Commit: commitSha,
            Scenario: run.Scenario,
            RunIndex: run.RunIndex,
            Status: run.EffectiveStatus,
            NoConsumer: run.NoConsumer,
            FailureReason: run.FailureReason,
            ExpectedMessages: run.ExpectedMessages,
            UniqueReceivedMessages: run.UniqueReceivedMessages,
            DuplicateMessages: run.DuplicateMessages,
            MissingMessages: run.MissingMessages,
            ElapsedSeconds: run.ElapsedSeconds,
            MessagesPerSecond: run.MessagesPerSecond,
            DrainMessagesPerSecond: run.DrainMessagesPerSecond,
            LatencyP50Ms: run.LatencyP50Ms,
            LatencyP90Ms: run.LatencyP90Ms,
            LatencyP99Ms: run.LatencyP99Ms,
            LatencyMaxMs: run.LatencyMaxMs,
            ClientCpuPercent: run.ClientCpuPercent,
            AllocBytesPerMessage: run.AllocBytesPerMessage,
            Gen0Collections: run.Gen0Collections,
            Gen1Collections: run.Gen1Collections,
            Gen2Collections: run.Gen2Collections,
            ContainerImage: run.ContainerImage,
            Soak: run.Soak,
            Chaos: run.Chaos,
            Knobs: new JsonRunKnobs(
                PublishMode: options.PublishMode == PublishMode.Batch ? "batch" : "single",
                BatchSize: options.BatchSize,
                OutboxConcurrency: options.ResolveOutboxConcurrency(),
                OutboxBatch: options.ResolveOutboxBatch(),
                KafkaLingerMs: options.KafkaLingerMs,
                KafkaBatchBytes: options.KafkaBatchBytes,
                KafkaCompression: options.KafkaCompression.ToString().ToLowerInvariant(),
                InboxDuplicates: options.InboxDuplicates,
                InboxCheck: options.InboxCheck == InboxCheckMode.CheckFirst ? "check-first" : "insert-first",
                Affinity: options.Affinity,
                RabbitSeparateConnections: options.RabbitSeparateConnections,
                RabbitPublisherChannels: options.RabbitPublisherChannels,
                RabbitAutoPrefetch: options.RabbitAutoPrefetch ? true : null,
                RabbitPrefetchBudgetBytes: options.RabbitPrefetchBudgetBytes,
                RabbitMaxMessageBytes: options.RabbitMaxMessageBytes));

        return JsonSerializer.Serialize(dto, JsonOptions);
    }

    private sealed record JsonRunLine(
        string Commit,
        string Scenario,
        int RunIndex,
        string Status,
        [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)] bool NoConsumer,
        string? FailureReason,
        long ExpectedMessages,
        long UniqueReceivedMessages,
        long DuplicateMessages,
        long MissingMessages,
        double ElapsedSeconds,
        double MessagesPerSecond,
        [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] double? DrainMessagesPerSecond,
        double LatencyP50Ms,
        double LatencyP90Ms,
        double LatencyP99Ms,
        double LatencyMaxMs,
        double ClientCpuPercent,
        double AllocBytesPerMessage,
        int Gen0Collections,
        int Gen1Collections,
        int Gen2Collections,
        string? ContainerImage,
        [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] SoakSummary? Soak,
        [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] ChaosSummary? Chaos,
        JsonRunKnobs Knobs);

    private sealed record JsonRunKnobs(
        string PublishMode,
        int BatchSize,
        int OutboxConcurrency,
        int OutboxBatch,
        int? KafkaLingerMs,
        int? KafkaBatchBytes,
        string KafkaCompression,
        double InboxDuplicates,
        string InboxCheck,
        string Affinity,
        [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] bool? RabbitSeparateConnections,
        [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] int? RabbitPublisherChannels,
        [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] bool? RabbitAutoPrefetch,
        [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] long? RabbitPrefetchBudgetBytes,
        [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] int? RabbitMaxMessageBytes);

    public static string BuildSummaryMarkdown(
        string commitSha,
        LoadOptions options,
        IReadOnlyList<LoadRunResult> runs,
        string reproduceCommand)
    {
        var sb = new StringBuilder();
        var includeDrainColumn = runs.Any(static r => r.DrainMessagesPerSecond.HasValue);
        var hasNoConsumer = runs.Any(static r => r.NoConsumer);
        var headerScenario = hasNoConsumer && runs.All(static r => r.NoConsumer)
            ? runs[0].Scenario
            : options.Scenario;

        sb.AppendLine(CultureInfo.InvariantCulture, $"# ASTER Load Harness Report (`{headerScenario}`)");
        if (hasNoConsumer)
        {
            sb.AppendLine();
            sb.AppendLine("> **No-consumer mode (`ASTER_LOAD_NO_CONSUMER=1`):** Outbox drain measured without consumer verification (`PASSED_NO_CONSUMER`).");
        }
        var topology = CpuTopologyDetector.Detect();
        var affinityRes = ResolveAffinitySafe(options.Affinity, topology);
        var power = CpuTopologyDetector.GetPowerSource();
        var groupNote = topology.IsGroup0Only
            ? $" (group 0 only: {topology.TotalLogicalCount}/{topology.SystemLogicalCount} logical CPUs across {topology.GroupCount} groups)"
            : string.Empty;
        var hybridText = topology.IsHybrid
            ? $"yes ({topology.PCorePhysicalCount}P/{topology.PCoreLogicalCount}T P-mask {topology.PCoreHexMask}, {topology.ECorePhysicalCount}E/{topology.ECoreLogicalCount}T E-mask {topology.ECoreHexMask}){groupNote}"
            : $"no{groupNote}";
        var affinityText = affinityRes.Applied
            ? $"{affinityRes.Mode} -> {affinityRes.HexMask} ({affinityRes.Reason})"
            : $"{affinityRes.Mode} -> none ({affinityRes.Reason})";

        sb.AppendLine();
        sb.AppendLine("## Environment");
        sb.AppendLine();
        sb.AppendLine(CultureInfo.InvariantCulture, $"- **Commit:** `{commitSha}`");
        sb.AppendLine(CultureInfo.InvariantCulture, $"- **OS:** {RuntimeInformation.OSDescription} ({RuntimeInformation.OSArchitecture})");
        sb.AppendLine(CultureInfo.InvariantCulture, $"- **.NET Runtime:** {RuntimeInformation.FrameworkDescription} (logical CPUs: {Environment.ProcessorCount})");
        sb.AppendLine(CultureInfo.InvariantCulture, $"- **Hybrid CPU:** {hybridText}");
        sb.AppendLine(CultureInfo.InvariantCulture, $"- **Process affinity:** {affinityText}");
        sb.AppendLine(CultureInfo.InvariantCulture, $"- **Power source:** {power.DisplayText}");
        var containerMb = options.ResolveContainerMemoryMb();
        var ramDisplay = containerMb % 1024 == 0
            ? $"{containerMb / 1024} GiB RAM"
            : $"{containerMb} MiB RAM";
        sb.AppendLine(CultureInfo.InvariantCulture, $"- **Container limits:** 2 CPU (`NanoCPUs=2000000000`), {ramDisplay} (`MSSQL_MEMORY_LIMIT_MB={options.ResolveSqlMemoryMb()}` for SQL Server)");
        var prefetchDisplay = options.FormatEffectivePrefetch();
        var budgetDisplay = options.RabbitPrefetchBudgetBytes switch
        {
            null => "default",
            0 => "unlimited",
            { } bytes => bytes.ToString(CultureInfo.InvariantCulture),
        };
        sb.AppendLine(CultureInfo.InvariantCulture, $"- **Knobs:** `publish-mode={(options.PublishMode == PublishMode.Batch ? "batch" : "single")}`, `batch-size={options.BatchSize}`, `outbox-concurrency={options.ResolveOutboxConcurrency()}`, `outbox-batch={options.ResolveOutboxBatch()}`, `kafka-linger-ms={options.KafkaLingerMs?.ToString(CultureInfo.InvariantCulture) ?? "default"}`, `kafka-batch-bytes={options.KafkaBatchBytes?.ToString(CultureInfo.InvariantCulture) ?? "default"}`, `kafka-compression={options.KafkaCompression.ToString().ToLowerInvariant()}`, `inbox-check={(options.InboxCheck == InboxCheckMode.CheckFirst ? "check-first" : "insert-first")}`, `affinity={options.Affinity}`, `prefetch={prefetchDisplay}`, `rabbit-separate-connections={(options.RabbitSeparateConnections is { } sep ? (sep ? "true" : "false") : "default")}`, `rabbit-publisher-channels={options.RabbitPublisherChannels?.ToString(CultureInfo.InvariantCulture) ?? "default"}`, `rabbit-prefetch-budget-bytes={budgetDisplay}`, `rabbit-max-message-bytes={options.RabbitMaxMessageBytes?.ToString(CultureInfo.InvariantCulture) ?? "default"}`");
        sb.AppendLine();
        sb.AppendLine("## Results");
        sb.AppendLine();
        if (includeDrainColumn)
        {
            sb.AppendLine("| Run | Status | Expected | Received | Duplicates | Missing | Msg/s | Drain Msg/s | p50 (ms) | p90 (ms) | p99 (ms) | Max (ms) | Client CPU% | Alloc (B/msg) |");
            sb.AppendLine("|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|");
        }
        else
        {
            sb.AppendLine("| Run | Status | Expected | Received | Duplicates | Missing | Msg/s | p50 (ms) | p90 (ms) | p99 (ms) | Max (ms) | Client CPU% | Alloc (B/msg) |");
            sb.AppendLine("|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|");
        }

        foreach (var r in runs)
        {
            var status = r.EffectiveStatus;
            var isPassedStatus = status is "PASSED" or "PASSED_NO_CONSUMER";
            var throughput = isPassedStatus ? r.MessagesPerSecond.ToString("F1", CultureInfo.InvariantCulture) : "n/a";
            if (includeDrainColumn)
            {
                var drainText = isPassedStatus && r.DrainMessagesPerSecond is { } drain
                    ? drain.ToString("F1", CultureInfo.InvariantCulture)
                    : "n/a";
                sb.AppendLine(string.Create(
                    CultureInfo.InvariantCulture,
                    $"| {r.RunIndex} | {status} | {r.ExpectedMessages} | {r.UniqueReceivedMessages} | {r.DuplicateMessages} | {r.MissingMessages} | {throughput} | {drainText} | {r.LatencyP50Ms:F2} | {r.LatencyP90Ms:F2} | {r.LatencyP99Ms:F2} | {r.LatencyMaxMs:F2} | {r.ClientCpuPercent:F1} | {r.AllocBytesPerMessage:F0} |"));
            }
            else
            {
                sb.AppendLine(string.Create(
                    CultureInfo.InvariantCulture,
                    $"| {r.RunIndex} | {status} | {r.ExpectedMessages} | {r.UniqueReceivedMessages} | {r.DuplicateMessages} | {r.MissingMessages} | {throughput} | {r.LatencyP50Ms:F2} | {r.LatencyP90Ms:F2} | {r.LatencyP99Ms:F2} | {r.LatencyMaxMs:F2} | {r.ClientCpuPercent:F1} | {r.AllocBytesPerMessage:F0} |"));
            }
        }

        if (runs.Any(static r => r.Soak is not null))
        {
            sb.AppendLine();
            sb.AppendLine("## Soak Metrics & Leak Check");
            sb.AppendLine();
            sb.AppendLine("| Run | Duration (s) | Warmup (s) | Target Msg/s | Samples | RSS Base (MiB) | RSS Peak (MiB) | RSS Final (MiB) | RSS Net (%) | RSS Slope (%/h) | Gen2 Delta | Handles (Base/Peak/Final) | TCP (Base/Peak/Final) | Broker Conn (Base/Peak/Final) | Broker Ch (Base/Peak/Final) |");
            sb.AppendLine("|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---|---|---|---|");
            foreach (var r in runs.Where(static r => r.Soak is not null))
            {
                var s = r.Soak!;
                var connText = s.BaselineBrokerConnections.HasValue
                    ? $"{s.BaselineBrokerConnections}/{s.PeakBrokerConnections}/{s.FinalBrokerConnections}"
                    : "n/a";
                var chText = s.BaselineBrokerChannels.HasValue
                    ? $"{s.BaselineBrokerChannels}/{s.PeakBrokerChannels}/{s.FinalBrokerChannels}"
                    : "n/a";
                sb.AppendLine(string.Create(
                    CultureInfo.InvariantCulture,
                    $"| {r.RunIndex} | {s.DurationSeconds:F1} | {s.WarmupSeconds:F1} | {s.TargetRateMsgPerSec:F1} | {s.SampleCount} | {s.BaselineRssBytes / (1024.0 * 1024.0):F1} | {s.PeakRssBytes / (1024.0 * 1024.0):F1} | {s.FinalRssBytes / (1024.0 * 1024.0):F1} | {s.RssNetGrowthPercent:F2} | {s.RssGrowthPercentPerHour:F2} | {s.Gen2Delta} | {s.BaselineHandles}/{s.PeakHandles}/{s.FinalHandles} | {s.BaselineTcpConnections}/{s.PeakTcpConnections}/{s.FinalTcpConnections} | {connText} | {chText} |"));
            }

            if (runs.Any(static r => r.Soak?.LatencyWindows is { Count: > 0 }))
            {
                sb.AppendLine();
                sb.AppendLine("### Soak Latency Windows");
                sb.AppendLine();
                sb.AppendLine("| Run | Window | Elapsed (s) | Samples | p50 (ms) | p90 (ms) | p99 (ms) | Max (ms) |");
                sb.AppendLine("|---:|---|---|---:|---:|---:|---:|---:|");
                foreach (var r in runs.Where(static r => r.Soak?.LatencyWindows is { Count: > 0 }))
                {
                    foreach (var w in r.Soak!.LatencyWindows!)
                    {
                        var windowLabel = string.Create(CultureInfo.InvariantCulture, $"{w.StartSeconds / 60.0:0.#}–{w.EndSeconds / 60.0:0.#}m");
                        var elapsedLabel = string.Create(CultureInfo.InvariantCulture, $"{w.StartSeconds:F0}–{w.EndSeconds:F0}");
                        sb.AppendLine(string.Create(
                            CultureInfo.InvariantCulture,
                            $"| {r.RunIndex} | {windowLabel} | {elapsedLabel} | {w.SampleCount} | {w.P50Ms:F2} | {w.P90Ms:F2} | {w.P99Ms:F2} | {w.MaxMs:F2} |"));
                    }
                }
            }

            if (runs.Any(static r => r.Soak is { } s && (s.OutboxIdMode is not null || s.CleanupDeadlockCount.HasValue || s.TotalWarningCount.HasValue || s.OutboxIndexStats is { Count: > 0 })))
            {
                sb.AppendLine();
                sb.AppendLine("### Outbox Soak Diagnostics");
                sb.AppendLine();
                sb.AppendLine("| Run | Outbox ID Mode | Cleanup Deadlocks (3202) | BatchMarkFailed (3061) | MarkPublishedFailed (2002) | LeaseLost (2001/3062) | Total Warnings |");
                sb.AppendLine("|---:|---|---:|---:|---:|---:|---:|");
                foreach (var r in runs.Where(static r => r.Soak is not null))
                {
                    var s = r.Soak!;
                    if (s.OutboxIdMode is null && !s.CleanupDeadlockCount.HasValue && !s.TotalWarningCount.HasValue)
                    {
                        continue;
                    }

                    sb.AppendLine(string.Create(
                        CultureInfo.InvariantCulture,
                        $"| {r.RunIndex} | {s.OutboxIdMode ?? "n/a"} | {s.CleanupDeadlockCount ?? 0} | {s.BatchMarkFailedCount ?? 0} | {s.MarkPublishedFailedCount ?? 0} | {s.LeaseLostCount ?? 0} | {s.TotalWarningCount ?? 0} |"));
                }

                if (runs.Any(static r => r.Soak?.OutboxIndexStats is { Count: > 0 }))
                {
                    sb.AppendLine();
                    sb.AppendLine("| Run | Table.Index | Frag (%) | Space Used (%) | Pages | Leaf Allocations | Leaf Inserts |");
                    sb.AppendLine("|---:|---|---:|---:|---:|---:|---:|");
                    foreach (var r in runs.Where(static r => r.Soak?.OutboxIndexStats is { Count: > 0 }))
                    {
                        foreach (var idx in r.Soak!.OutboxIndexStats!)
                        {
                            sb.AppendLine(string.Create(
                                CultureInfo.InvariantCulture,
                                $"| {r.RunIndex} | `{idx.TableName}.{idx.IndexName}` | {idx.AvgFragmentationPercent:F2} | {idx.AvgPageSpaceUsedPercent:F2} | {idx.PageCount} | {idx.LeafAllocationCount} | {idx.LeafInsertCount} |"));
                        }
                    }
                }
            }
        }

        if (runs.Any(static r => r.Chaos is not null))
        {
            sb.AppendLine();
            sb.AppendLine("## Chaos Fault & Recovery");
            sb.AppendLine();
            sb.AppendLine("| Run | Round | Fault | Target | Fault (s) | Recovery (s) | Recovered | Sent Before | Recv Before | Sent After | Recv After | Notes |");
            sb.AppendLine("|---:|---:|---|---|---:|---:|---|---:|---:|---:|---:|---|");
            foreach (var r in runs.Where(static r => r.Chaos is not null))
            {
                foreach (var e in r.Chaos!.Events)
                {
                    sb.AppendLine(string.Create(
                        CultureInfo.InvariantCulture,
                        $"| {r.RunIndex} | {e.Round} | {e.FaultType} | {e.Target} | {e.FaultDurationSeconds:F2} | {e.RecoverySeconds:F2} | {(e.Recovered ? "yes" : "NO")} | {e.SentBefore} | {e.ReceivedBefore} | {e.SentAfterRecovery} | {e.ReceivedAfterRecovery} | {e.Notes ?? "-"} |"));
                }
            }
        }

        sb.AppendLine();
        sb.AppendLine("## Limits");
        sb.AppendLine();
        sb.AppendLine("- Measured on a single workstation with Docker Desktop (VM/WSL2); client and broker share the same host and virtual network.");
        sb.AppendLine("- Broker container CPU is not reported by Testcontainers (client process CPU% only).");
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

    private static AffinityResolution ResolveAffinitySafe(string spec, CpuTopologyInfo topology)
    {
        try
        {
            return CpuTopologyDetector.ResolveAffinity(spec, topology);
        }
        catch (ArgumentException ex)
        {
            return new AffinityResolution
            {
                RequestedSpec = spec,
                Mode = "invalid",
                Applied = false,
                Mask = null,
                Reason = ex.Message,
            };
        }
    }
}
