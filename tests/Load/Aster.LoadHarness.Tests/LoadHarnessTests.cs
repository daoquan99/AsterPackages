using System.Diagnostics;
using System.Text.Json;
using Aster.LoadHarness.Reporting;

namespace Aster.LoadHarness.Tests;

public sealed class LoadHarnessTests
{
    [Fact]
    public void Histogram_Percentiles_WithinOnePercent()
    {
        const int sampleCount = 20_000;
        var rng = new Random(20261201);
        var samples = new long[sampleCount];
        var histogram = new LatencyHistogram();

        for (var i = 0; i < sampleCount; i++)
        {
            var u = rng.NextDouble();
            var value = u switch
            {
                < 0.50 => 1_000L + rng.Next(0, 4_000),
                < 0.90 => 5_000L + rng.Next(0, 45_000),
                _ => 50_000L + rng.Next(0, 450_000),
            };

            samples[i] = value;
            histogram.Record(value);
        }

        Array.Sort(samples);
        Assert.Equal(sampleCount, histogram.Count);
        Assert.Equal(samples[0], histogram.Min);
        Assert.Equal(samples[^1], histogram.Max);
        Assert.Equal(samples[0], histogram.GetPercentile(0.0));
        Assert.Equal(samples[^1], histogram.GetPercentile(1.0));

        foreach (var p in new[] { 0.50, 0.90, 0.99 })
        {
            var rank = Math.Clamp((int)Math.Ceiling(p * sampleCount), 1, sampleCount);
            var exact = samples[rank - 1];
            var estimated = histogram.GetPercentile(p);
            var relativeError = Math.Abs(estimated - exact) / (double)exact;
            Assert.True(
                relativeError <= 0.01,
                $"Percentile p{p * 100:0}: expected {exact}, got {estimated} (relative error {relativeError:P4} > 1%).");
        }
    }

    [Fact]
    public async Task Cli_InvalidArgs_Exit2()
    {
        string[][] invalidInvocations =
        [
            ["--bad-flag"],
            ["--messages", "10"],
            ["--scenario", "unknown.scenario"],
            ["--scenario", "rabbitmq.publish", "--messages", "0"],
            ["--scenario", "rabbitmq.publish", "--publish-mode", "invalid"],
        ];

        foreach (var args in invalidInvocations)
        {
            using var output = new StringWriter();
            using var error = new StringWriter();

            var exitCode = await Program.RunAsync(args, output, error);

            Assert.Equal(2, exitCode);
            Assert.False(string.IsNullOrWhiteSpace(error.ToString()));
        }
    }

    [Fact]
    public async Task Cli_UnimplementedMode_Exit3()
    {
        using var output = new StringWriter();
        using var error = new StringWriter();

        var args = SelectUnimplementedCliInvocation(out var discoverOverride);
        var exitCode = await Program.RunAsync(args, output, error, discoverOverride);

        Assert.Equal(3, exitCode);
        Assert.False(string.IsNullOrWhiteSpace(error.ToString()));
    }

    [Fact]
    public void Run_MissingMessage_MarkedFailed()
    {
        const int expected = 10;
        var tracker = new LoadCorrectnessTracker(expected);
        var startTimestamp = Stopwatch.GetTimestamp();

        // Deliver 9 of 10 unique messages (sequence 9 missing) plus 1 duplicate of sequence 0.
        for (var seq = 0; seq < expected - 1; seq++)
        {
            tracker.RecordDelivery(seq, startTimestamp);
        }

        tracker.RecordDelivery(0, startTimestamp);

        Assert.Equal(expected - 1, tracker.UniqueReceived);
        Assert.Equal(1, tracker.DuplicateDeliveries);
        Assert.False(tracker.AllUniqueReceivedTask.IsCompleted);

        var delta = new LoadRunContext.MeasurementDelta(
            ElapsedSeconds: 1.5,
            MessagesPerSecond: 6.0,
            ClientCpuPercent: 12.5,
            AllocBytesPerMessage: 256.0,
            Gen0: 1,
            Gen1: 0,
            Gen2: 0);

        var result = LoadCorrectnessTracker.EvaluateResult(
            scenario: "rabbitmq.publish",
            runIndex: 1,
            expectedMessages: tracker.ExpectedUnique,
            uniqueReceivedMessages: tracker.UniqueReceived,
            duplicateMessages: tracker.DuplicateDeliveries,
            metrics: delta,
            latencyMs: tracker.GetLatencySummaryMs(),
            containerImage: "rabbitmq:4.1-management");

        Assert.False(result.Passed);
        Assert.Equal(1, result.MissingMessages);
        Assert.Equal(9, result.UniqueReceivedMessages);
        Assert.Equal(1, result.DuplicateMessages);
        Assert.Equal(0.0, result.MessagesPerSecond);
        Assert.NotNull(result.FailureReason);
        Assert.Contains("Missing 1 of 10", result.FailureReason, StringComparison.Ordinal);

        var aggregate = LoadReportSummary.AggregateScenario("rabbitmq.publish", [result]);
        Assert.False(aggregate.AllPassed);
        Assert.Equal(0, aggregate.PassedRuns);
        Assert.Equal(1, aggregate.TotalMissing);
        Assert.Equal(0.0, aggregate.MedianMsgPerSec);

        var singleMd = LoadReporter.BuildSummaryMarkdown(
            "abc1234",
            new LoadOptions { Scenario = "rabbitmq.publish", Messages = expected, Repeat = 1 },
            [result],
            "dotnet run -c Release --project tests/Load/Aster.LoadHarness -- --scenario rabbitmq.publish");

        Assert.Contains("| 1 | FAILED | 10 | 9 | 1 | 1 | n/a |", singleMd, StringComparison.Ordinal);
    }

    [Fact]
    public void Report_ContainsEnvironmentAndLimits()
    {
        var env = new LoadEnvironmentSnapshot
        {
            CommitSha = "724e0be",
            OsDescription = "Microsoft Windows 10.0.26100",
            Architecture = "X64",
            RuntimeDescription = ".NET 10.0.0",
            LogicalCpuCount = 16,
            CpuModel = "Test CPU Model 16-Core",
            TotalRam = "32.0 GiB",
            DockerVersion = "28.0.1",
            Wsl2Kernel = "5.15.167.4-microsoft-standard-WSL2",
        };

        var options = new LoadOptions
        {
            Scenario = "rabbitmq.publish",
            Messages = 1000,
            Warmup = 100,
            Repeat = 1,
        };

        var run = new LoadRunResult
        {
            Scenario = "rabbitmq.publish",
            RunIndex = 1,
            Passed = true,
            ExpectedMessages = 1000,
            UniqueReceivedMessages = 1000,
            DuplicateMessages = 0,
            ElapsedSeconds = 2.0,
            MessagesPerSecond = 500.0,
            LatencyP50Ms = 1.25,
            LatencyP90Ms = 2.50,
            LatencyP99Ms = 4.75,
            LatencyMaxMs = 8.00,
            ClientCpuPercent = 25.0,
            AllocBytesPerMessage = 512.0,
            ContainerImage = "rabbitmq:4.1-management (rabbitmq@sha256:0123456789abcdef)",
        };

        var summary = LoadReportSummary.AggregateScenario("rabbitmq.publish", [run]);
        var reproduce = "pwsh eng/scripts/load.ps1 -Scenario rabbitmq.publish -Repeat 1";

        var consolidatedMd = LoadReportSummary.FormatConsolidatedMarkdown(env, options, [summary], [run], reproduce);

        Assert.Contains("## Environment", consolidatedMd, StringComparison.Ordinal);
        Assert.Contains("724e0be", consolidatedMd, StringComparison.Ordinal);
        Assert.Contains("Test CPU Model 16-Core (16 logical CPUs)", consolidatedMd, StringComparison.Ordinal);
        Assert.Contains("32.0 GiB", consolidatedMd, StringComparison.Ordinal);
        Assert.Contains("Microsoft Windows 10.0.26100 (X64)", consolidatedMd, StringComparison.Ordinal);
        Assert.Contains(".NET 10.0.0", consolidatedMd, StringComparison.Ordinal);
        Assert.Contains("28.0.1", consolidatedMd, StringComparison.Ordinal);
        Assert.Contains("5.15.167.4-microsoft-standard-WSL2", consolidatedMd, StringComparison.Ordinal);
        Assert.Contains("2 CPU", consolidatedMd, StringComparison.Ordinal);
        Assert.Contains("2 GiB RAM", consolidatedMd, StringComparison.Ordinal);
        Assert.Contains("MSSQL_MEMORY_LIMIT_MB=1280", consolidatedMd, StringComparison.Ordinal);

        Assert.Contains("## Limits", consolidatedMd, StringComparison.Ordinal);
        Assert.Contains("single laptop with Docker Desktop", consolidatedMd, StringComparison.Ordinal);
        Assert.Contains("not reported by Testcontainers", consolidatedMd, StringComparison.Ordinal);
        Assert.Contains("not production capacity claims", consolidatedMd, StringComparison.Ordinal);
        Assert.Contains("## Reproduce", consolidatedMd, StringComparison.Ordinal);
        Assert.Contains(reproduce, consolidatedMd, StringComparison.Ordinal);

        var singleMd = LoadReporter.BuildSummaryMarkdown("724e0be", options, [run], reproduce);
        Assert.Contains("## Environment", singleMd, StringComparison.Ordinal);
        Assert.Contains("724e0be", singleMd, StringComparison.Ordinal);
        Assert.Contains("## Limits", singleMd, StringComparison.Ordinal);
        Assert.Contains("not production capacity claims", singleMd, StringComparison.Ordinal);

        var json = LoadReportSummary.FormatJsonReport(env, options, [summary], [run]);
        using var doc = JsonDocument.Parse(json);
        Assert.Equal("724e0be", doc.RootElement.GetProperty("environment").GetProperty("commitSha").GetString());
        Assert.Equal("Test CPU Model 16-Core", doc.RootElement.GetProperty("environment").GetProperty("cpuModel").GetString());
        Assert.Equal("32.0 GiB", doc.RootElement.GetProperty("environment").GetProperty("totalRam").GetString());
    }

    private static string[] SelectUnimplementedCliInvocation(out Func<Dictionary<string, Type>>? discoverOverride)
    {
        discoverOverride = null;

        if (!IsSupported(() => LoadCapabilities.EnsurePublishModeSupported(PublishMode.Batch, requireNativeRabbitMqBatch: true)))
        {
            return ["--scenario", "rabbitmq.publish", "--publish-mode", "batch"];
        }

        if (!IsSupported(() => LoadCapabilities.EnsureOutboxConcurrencySupported(4)))
        {
            return ["--scenario", "outbox.sqlserver.rabbitmq", "--outbox-concurrency", "4"];
        }

        if (!IsSupported(() => LoadCapabilities.EnsureInboxCheckSupported(InboxCheckMode.CheckFirst)))
        {
            return ["--scenario", "inbox.sqlserver", "--inbox-check", "check-first"];
        }

        if (!IsSupported(() => LoadCapabilities.EnsureKafkaTuningSupported(new LoadOptions { KafkaLingerMs = 5 })))
        {
            return ["--scenario", "kafka.publish", "--kafka-linger-ms", "5"];
        }

        var implemented = Program.DiscoverScenarios();
        var unimplementedScenario = ParseResult.KnownScenarioIds
            .OrderBy(static id => id, StringComparer.Ordinal)
            .FirstOrDefault(id => !implemented.ContainsKey(id));

        if (unimplementedScenario is not null)
        {
            return ["--scenario", unimplementedScenario];
        }

        // If all throughput capabilities and catalog scenarios are already implemented post-W4,
        // exercise the unimplemented-scenario branch without spawning any container.
        var fallbackScenario = ParseResult.KnownScenarioIds.OrderBy(static id => id, StringComparer.Ordinal).First();
        discoverOverride = static () => new Dictionary<string, Type>(StringComparer.Ordinal);
        return ["--scenario", fallbackScenario];
    }

    private static bool IsSupported(Action check)
    {
        try
        {
            check();
            return true;
        }
        catch (NotImplementedException)
        {
            return false;
        }
    }
}
