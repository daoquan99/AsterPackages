using System.Globalization;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json;

namespace Aster.LoadHarness;

public static class LoadReporter
{
    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        WriteIndented = false,
        PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
    };

    public static async Task WriteReportsAsync(
        string outputDirectory,
        string commitSha,
        LoadOptions options,
        IReadOnlyList<LoadRunResult> runs,
        string reproduceCommand)
    {
        Directory.CreateDirectory(outputDirectory);

        var jsonLinesPath = Path.Combine(outputDirectory, $"{options.Scenario}.jsonl");
        var sbJson = new StringBuilder();
        foreach (var run in runs)
        {
            sbJson.AppendLine(JsonSerializer.Serialize(new
            {
                commit = commitSha,
                run.Scenario,
                run.RunIndex,
                status = run.Passed ? "PASSED" : "FAILED",
                run.FailureReason,
                run.ExpectedMessages,
                run.UniqueReceivedMessages,
                run.DuplicateMessages,
                run.MissingMessages,
                run.ElapsedSeconds,
                run.MessagesPerSecond,
                run.LatencyP50Ms,
                run.LatencyP90Ms,
                run.LatencyP99Ms,
                run.LatencyMaxMs,
                run.ClientCpuPercent,
                run.AllocBytesPerMessage,
                run.Gen0Collections,
                run.Gen1Collections,
                run.Gen2Collections,
                run.ContainerImage,
                knobs = new
                {
                    publishMode = options.PublishMode == PublishMode.Batch ? "batch" : "single",
                    options.BatchSize,
                    options.OutboxConcurrency,
                    options.OutboxBatch,
                    options.KafkaLingerMs,
                    options.KafkaBatchBytes,
                    kafkaCompression = options.KafkaCompression.ToString().ToLowerInvariant(),
                    options.InboxDuplicates,
                    inboxCheck = options.InboxCheck == InboxCheckMode.CheckFirst ? "check-first" : "insert-first",
                },
            }, JsonOptions));
        }

        await File.WriteAllTextAsync(jsonLinesPath, sbJson.ToString(), new UTF8Encoding(false)).ConfigureAwait(false);

        var mdPath = Path.Combine(outputDirectory, "summary.md");
        var md = BuildSummaryMarkdown(commitSha, options, runs, reproduceCommand);
        await File.WriteAllTextAsync(mdPath, md, new UTF8Encoding(false)).ConfigureAwait(false);
    }

    public static string BuildSummaryMarkdown(
        string commitSha,
        LoadOptions options,
        IReadOnlyList<LoadRunResult> runs,
        string reproduceCommand)
    {
        var sb = new StringBuilder();
        sb.AppendLine(CultureInfo.InvariantCulture, $"# ASTER Load Harness Report (`{options.Scenario}`)");
        sb.AppendLine();
        sb.AppendLine("## Environment");
        sb.AppendLine();
        sb.AppendLine(CultureInfo.InvariantCulture, $"- **Commit:** `{commitSha}`");
        sb.AppendLine(CultureInfo.InvariantCulture, $"- **OS:** {RuntimeInformation.OSDescription} ({RuntimeInformation.OSArchitecture})");
        sb.AppendLine(CultureInfo.InvariantCulture, $"- **Runtime:** {RuntimeInformation.FrameworkDescription} (logical CPUs: {Environment.ProcessorCount})");
        sb.AppendLine("- **Container limits:** 2 CPU (`NanoCPUs=2000000000`), 2 GiB RAM (`MSSQL_MEMORY_LIMIT_MB=2048` for SQL Server)");
        sb.AppendLine(CultureInfo.InvariantCulture, $"- **Knobs:** `publish-mode={(options.PublishMode == PublishMode.Batch ? "batch" : "single")}`, `batch-size={options.BatchSize}`, `outbox-concurrency={options.OutboxConcurrency}`, `outbox-batch={options.OutboxBatch}`, `kafka-linger-ms={options.KafkaLingerMs?.ToString(CultureInfo.InvariantCulture) ?? "default"}`, `kafka-batch-bytes={options.KafkaBatchBytes?.ToString(CultureInfo.InvariantCulture) ?? "default"}`, `kafka-compression={options.KafkaCompression.ToString().ToLowerInvariant()}`, `inbox-check={(options.InboxCheck == InboxCheckMode.CheckFirst ? "check-first" : "insert-first")}`");
        sb.AppendLine();
        sb.AppendLine("## Results");
        sb.AppendLine();
        sb.AppendLine("| Run | Status | Expected | Received | Duplicates | Missing | Msg/s | p50 (ms) | p90 (ms) | p99 (ms) | Max (ms) | Client CPU% | Alloc (B/msg) |");
        sb.AppendLine("|---:|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|---:|");

        foreach (var r in runs)
        {
            var status = r.Passed && r.MissingMessages == 0 ? "PASSED" : "FAILED";
            var throughput = status == "PASSED" ? r.MessagesPerSecond.ToString("F1", CultureInfo.InvariantCulture) : "n/a";
            sb.AppendLine(string.Create(
                CultureInfo.InvariantCulture,
                $"| {r.RunIndex} | {status} | {r.ExpectedMessages} | {r.UniqueReceivedMessages} | {r.DuplicateMessages} | {r.MissingMessages} | {throughput} | {r.LatencyP50Ms:F2} | {r.LatencyP90Ms:F2} | {r.LatencyP99Ms:F2} | {r.LatencyMaxMs:F2} | {r.ClientCpuPercent:F1} | {r.AllocBytesPerMessage:F0} |"));
        }

        sb.AppendLine();
        sb.AppendLine("## Limits");
        sb.AppendLine();
        sb.AppendLine("- Measured on a single workstation with Docker Desktop (VM/WSL2); client and broker share the same host and virtual network.");
        sb.AppendLine("- Broker container CPU is not reported by Testcontainers (client process CPU% only).");
        sb.AppendLine("- Numbers are not production capacity claims; compare only before/after runs on the same machine and configuration.");
        sb.AppendLine();
        sb.AppendLine("## Reproduce");
        sb.AppendLine();
        sb.AppendLine("```powershell");
        sb.AppendLine(reproduceCommand);
        sb.AppendLine("```");

        return sb.ToString();
    }
}
