using System.Diagnostics;
using System.Text.Json;
using Aster.LoadHarness.Reporting;

namespace Aster.LoadHarness.Tests;

public sealed class LoadStreamingAndCancellationTests
{
    [Fact]
    public async Task Program_StreamsJsonlPerRun_AndAppendsTimeoutRow_WhenMaxDurationCancels()
    {
        var tempDir = Path.Combine(Path.GetTempPath(), $"aster-load-test-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempDir);
        try
        {
            MultiRunCancelScenario.Reset(tempDir, "rabbitmq.publish");
            using var output = new StringWriter();
            using var error = new StringWriter();

            var args = new[]
            {
                "--scenario", "rabbitmq.publish",
                "--messages", "100",
                "--warmup", "0",
                "--repeat", "3",
                // Give runs 1-2 ample headroom under parallel CI load before run 3 blocks and triggers --max-duration.
                "--max-duration", "2s",
                "--out", tempDir,
            };

            var exitCode = await Program.RunAsync(
                args,
                output,
                error,
                static () => new Dictionary<string, Type>(StringComparer.Ordinal)
                {
                    ["rabbitmq.publish"] = typeof(MultiRunCancelScenario),
                });

            Assert.Equal(1, exitCode);
            Assert.Equal(1, MultiRunCancelScenario.ObservedLinesBeforeRun2);
            Assert.Equal(2, MultiRunCancelScenario.ObservedLinesBeforeRun3);

            var jsonlPath = Path.Combine(tempDir, "rabbitmq.publish.jsonl");
            Assert.True(File.Exists(jsonlPath));
            var lines = await File.ReadAllLinesAsync(jsonlPath);
            Assert.Equal(3, lines.Length);

            using (var doc1 = JsonDocument.Parse(lines[0]))
            {
                Assert.Equal(1, doc1.RootElement.GetProperty("runIndex").GetInt32());
                Assert.Equal("PASSED", doc1.RootElement.GetProperty("status").GetString());
                Assert.Equal(100, doc1.RootElement.GetProperty("uniqueReceivedMessages").GetInt64());
            }

            using (var doc2 = JsonDocument.Parse(lines[1]))
            {
                Assert.Equal(2, doc2.RootElement.GetProperty("runIndex").GetInt32());
                Assert.Equal("PASSED", doc2.RootElement.GetProperty("status").GetString());
                Assert.Equal(100, doc2.RootElement.GetProperty("uniqueReceivedMessages").GetInt64());
            }

            using (var doc3 = JsonDocument.Parse(lines[2]))
            {
                Assert.Equal(3, doc3.RootElement.GetProperty("runIndex").GetInt32());
                var status = doc3.RootElement.GetProperty("status").GetString();
                Assert.True(status is "TIMEOUT" or "CANCELLED", $"Unexpected status: {status}");
                Assert.Equal(100, doc3.RootElement.GetProperty("expectedMessages").GetInt64());
                Assert.Equal(37, doc3.RootElement.GetProperty("uniqueReceivedMessages").GetInt64());
                Assert.True(doc3.RootElement.GetProperty("elapsedSeconds").GetDouble() > 0);
            }

            var summaryMd = await File.ReadAllTextAsync(Path.Combine(tempDir, "summary.md"));
            Assert.Contains("TIMEOUT", summaryMd, StringComparison.Ordinal);
            Assert.Contains("| 1 | PASSED |", summaryMd, StringComparison.Ordinal);
            Assert.Contains("| 2 | PASSED |", summaryMd, StringComparison.Ordinal);
            Assert.Contains("| 3 | TIMEOUT |", summaryMd, StringComparison.Ordinal);
        }
        finally
        {
            if (Directory.Exists(tempDir))
            {
                Directory.Delete(tempDir, recursive: true);
            }
        }
    }

    [Fact]
    public async Task Program_CancelledOnFirstRun_WritesTimeoutRowWithReceivedCount()
    {
        var tempDir = Path.Combine(Path.GetTempPath(), $"aster-load-test-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempDir);
        try
        {
            using var output = new StringWriter();
            using var error = new StringWriter();

            var args = new[]
            {
                "--scenario", "kafka.publish",
                "--messages", "50",
                "--warmup", "0",
                "--repeat", "1",
                // Avoid premature cancellation before FirstRunCancelScenario records its 12 deliveries on loaded CI.
                "--max-duration", "500ms",
                "--out", tempDir,
            };

            var exitCode = await Program.RunAsync(
                args,
                output,
                error,
                static () => new Dictionary<string, Type>(StringComparer.Ordinal)
                {
                    ["kafka.publish"] = typeof(FirstRunCancelScenario),
                });

            Assert.Equal(1, exitCode);
            var jsonlPath = Path.Combine(tempDir, "kafka.publish.jsonl");
            Assert.True(File.Exists(jsonlPath));
            var lines = await File.ReadAllLinesAsync(jsonlPath);
            Assert.Single(lines);

            using var doc = JsonDocument.Parse(lines[0]);
            Assert.Equal(1, doc.RootElement.GetProperty("runIndex").GetInt32());
            var status = doc.RootElement.GetProperty("status").GetString();
            Assert.True(status is "TIMEOUT" or "CANCELLED", $"Unexpected status: {status}");
            Assert.Equal(50, doc.RootElement.GetProperty("expectedMessages").GetInt64());
            Assert.Equal(12, doc.RootElement.GetProperty("uniqueReceivedMessages").GetInt64());
            Assert.True(doc.RootElement.GetProperty("elapsedSeconds").GetDouble() > 0);
        }
        finally
        {
            if (Directory.Exists(tempDir))
            {
                Directory.Delete(tempDir, recursive: true);
            }
        }
    }

    [Fact]
    public async Task OutboxDrain_JsonlAndSummary_IncludeDrainMessagesPerSecond()
    {
        var tempDir = Path.Combine(Path.GetTempPath(), $"aster-load-test-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempDir);
        try
        {
            var options = new LoadOptions
            {
                Scenario = "outbox.mongodb.rabbitmq",
                Messages = 1000,
                Warmup = 100,
                Repeat = 1,
            };

            var run = new LoadRunResult
            {
                Scenario = "outbox.mongodb.rabbitmq",
                RunIndex = 1,
                Passed = true,
                ExpectedMessages = 1000,
                UniqueReceivedMessages = 1000,
                DuplicateMessages = 0,
                ElapsedSeconds = 1.187,
                MessagesPerSecond = 842.5,
                DrainMessagesPerSecond = 842.5,
                LatencyP50Ms = 10.0,
                LatencyP90Ms = 20.0,
                LatencyP99Ms = 30.0,
                LatencyMaxMs = 45.0,
                ClientCpuPercent = 5.0,
                AllocBytesPerMessage = 512.0,
            };

            await LoadReporter.WriteReportsAsync(tempDir, "abc1234", options, [run], "repro");

            var jsonlLines = await File.ReadAllLinesAsync(Path.Combine(tempDir, "outbox.mongodb.rabbitmq.jsonl"));
            Assert.Single(jsonlLines);
            using var doc = JsonDocument.Parse(jsonlLines[0]);
            Assert.Equal(842.5, doc.RootElement.GetProperty("drainMessagesPerSecond").GetDouble(), precision: 1);

            var singleSummary = await File.ReadAllTextAsync(Path.Combine(tempDir, "summary.md"));
            Assert.Contains("Drain Msg/s", singleSummary, StringComparison.Ordinal);
            Assert.Contains("842.5", singleSummary, StringComparison.Ordinal);

            var env = new LoadEnvironmentSnapshot
            {
                CommitSha = "abc1234",
                OsDescription = "Windows",
                Architecture = "X64",
                RuntimeDescription = ".NET 10",
                LogicalCpuCount = 8,
                CpuModel = "Test CPU",
                TotalRam = "16.0 GiB",
                DockerVersion = "27.0",
                Wsl2Kernel = "5.15",
            };
            var agg = LoadReportSummary.AggregateScenario("outbox.mongodb.rabbitmq", [run]);
            Assert.Equal(842.5, agg.MedianDrainMsgPerSec);

            var consolidated = LoadReportSummary.FormatConsolidatedMarkdown(env, options, [agg], [run], "repro");
            Assert.Contains("Drain Msg/s", consolidated, StringComparison.Ordinal);
            Assert.Contains("842.5", consolidated, StringComparison.Ordinal);
        }
        finally
        {
            if (Directory.Exists(tempDir))
            {
                Directory.Delete(tempDir, recursive: true);
            }
        }
    }

    [Fact]
    public async Task Program_InternalOperationCanceledException_RecordsFailedWithExceptionType_NotTimeout()
    {
        var tempDir = Path.Combine(Path.GetTempPath(), $"aster-load-test-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempDir);
        try
        {
            using var output = new StringWriter();
            using var error = new StringWriter();

            var args = new[]
            {
                "--scenario", "rabbitmq.publish",
                "--messages", "50",
                "--warmup", "0",
                "--repeat", "1",
                "--max-duration", "60s",
                "--out", tempDir,
            };

            var exitCode = await Program.RunAsync(
                args,
                output,
                error,
                static () => new Dictionary<string, Type>(StringComparer.Ordinal)
                {
                    ["rabbitmq.publish"] = typeof(InternalCancelScenario),
                });

            Assert.Equal(1, exitCode);

            var jsonlPath = Path.Combine(tempDir, "rabbitmq.publish.jsonl");
            Assert.True(File.Exists(jsonlPath));
            var lines = await File.ReadAllLinesAsync(jsonlPath);
            Assert.Single(lines);

            using var doc = JsonDocument.Parse(lines[0]);
            Assert.Equal("FAILED", doc.RootElement.GetProperty("status").GetString());
            var reason = doc.RootElement.GetProperty("failureReason").GetString();
            Assert.NotNull(reason);
            Assert.Contains("TaskCanceledException", reason, StringComparison.Ordinal);
            Assert.Contains("Simulated internal HTTP timeout", reason, StringComparison.Ordinal);
            Assert.DoesNotContain("TIMEOUT", await File.ReadAllTextAsync(Path.Combine(tempDir, "summary.md")), StringComparison.Ordinal);
        }
        finally
        {
            if (Directory.Exists(tempDir))
            {
                Directory.Delete(tempDir, recursive: true);
            }
        }
    }

    [Fact]
    public async Task MeasureDrainPhaseAsync_ComputesDrainMessagesPerSecond_FromDrainWindowOnly()
    {
        // Simulate a 2000ms seed phase before drain starts; drain throughput must exclude seed time.
        var fakeTime = new FakeDrainTimeProvider();
        fakeTime.Advance(TimeSpan.FromMilliseconds(2000));

        var (delta, drainMsgPerSec) = await LoadRunContext.MeasureDrainPhaseAsync(
            100,
            () =>
            {
                fakeTime.Advance(TimeSpan.FromMilliseconds(50));
                return Task.CompletedTask;
            },
            fakeTime);

        Assert.Equal(0.05, delta.ElapsedSeconds, precision: 6);
        Assert.Equal(2000.0, drainMsgPerSec, precision: 6);

        var (defaultDelta, defaultRate) = await LoadRunContext.MeasureDrainPhaseAsync(
            10,
            static () => Task.CompletedTask);
        Assert.True(defaultDelta.ElapsedSeconds > 0);
        Assert.True(defaultRate > 0);
        Assert.Equal(500.0, LoadRunContext.CalculateMessagesPerSecond(1000, TimeSpan.FromSeconds(2)), precision: 6);
        Assert.Equal(0.0, LoadRunContext.CalculateMessagesPerSecond(0, TimeSpan.FromSeconds(1)));
    }

    private sealed class MultiRunCancelScenario : ILoadScenario
    {
        private static string _outDir = string.Empty;
        private static string _scenario = string.Empty;
        private static int _attempt;

        public static int ObservedLinesBeforeRun2 { get; private set; }
        public static int ObservedLinesBeforeRun3 { get; private set; }

        public static void Reset(string outDir, string scenario)
        {
            _outDir = outDir;
            _scenario = scenario;
            _attempt = 0;
            ObservedLinesBeforeRun2 = -1;
            ObservedLinesBeforeRun3 = -1;
        }

        public async Task<LoadRunResult> RunAsync(LoadOptions options, LoadRunContext context, CancellationToken cancellationToken)
        {
            var runNumber = Interlocked.Increment(ref _attempt);
            var jsonlPath = Path.Combine(_outDir, $"{_scenario}.jsonl");

            if (runNumber == 2 && File.Exists(jsonlPath))
            {
                ObservedLinesBeforeRun2 = (await File.ReadAllLinesAsync(jsonlPath, cancellationToken)).Length;
            }
            else if (runNumber == 3 && File.Exists(jsonlPath))
            {
                ObservedLinesBeforeRun3 = (await File.ReadAllLinesAsync(jsonlPath, cancellationToken)).Length;
            }

            if (runNumber <= 2)
            {
                return new LoadRunResult
                {
                    Scenario = _scenario,
                    RunIndex = runNumber,
                    Passed = true,
                    ExpectedMessages = options.Messages,
                    UniqueReceivedMessages = options.Messages,
                    ElapsedSeconds = 0.01,
                    MessagesPerSecond = options.Messages / 0.01,
                };
            }

            var tracker = new LoadCorrectnessTracker(options.Messages);
            context.SetActiveTracker(tracker, options.Messages, "test:1");
            var ts = Stopwatch.GetTimestamp();
            for (var i = 0; i < 37; i++)
            {
                tracker.RecordDelivery(i, ts);
            }

            await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
            throw new InvalidOperationException("Unreachable");
        }
    }

    private sealed class FirstRunCancelScenario : ILoadScenario
    {
        public async Task<LoadRunResult> RunAsync(LoadOptions options, LoadRunContext context, CancellationToken cancellationToken)
        {
            var tracker = new LoadCorrectnessTracker(options.Messages);
            context.SetActiveTracker(tracker, options.Messages, "test:1");
            var ts = Stopwatch.GetTimestamp();
            for (var i = 0; i < 12; i++)
            {
                tracker.RecordDelivery(i, ts);
            }

            await Task.Delay(Timeout.InfiniteTimeSpan, cancellationToken);
            throw new InvalidOperationException("Unreachable");
        }
    }

    private sealed class InternalCancelScenario : ILoadScenario
    {
        public Task<LoadRunResult> RunAsync(LoadOptions options, LoadRunContext context, CancellationToken cancellationToken)
            => throw new TaskCanceledException("Simulated internal HTTP timeout.");
    }

    private sealed class FakeDrainTimeProvider : TimeProvider
    {
        private long _timestampTicks = TimeSpan.TicksPerSecond;

        public override long GetTimestamp() => _timestampTicks;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public void Advance(TimeSpan delta) => _timestampTicks += delta.Ticks;
    }
}
