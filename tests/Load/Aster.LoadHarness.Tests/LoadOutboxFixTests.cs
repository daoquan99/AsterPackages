using System.Diagnostics;
using System.Text.Json;
using Aster.LoadHarness.Reporting;
using Aster.LoadHarness.Scenarios.SqlServer;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Aster.LoadHarness.Tests;

public sealed partial class LoadOutboxFixTests
{
    [Fact]
    public async Task OutboxDrain_WarmupTimeout_DefaultsToTwoMinutes_AndFiveMinutesWithDiag()
    {
        Assert.Equal(TimeSpan.FromMinutes(2), SqlServerOutboxDrainHelper.GetWarmupPublishedTimeout(diagEnabled: false));
        Assert.Equal(TimeSpan.FromMinutes(5), SqlServerOutboxDrainHelper.GetWarmupPublishedTimeout(diagEnabled: true));
        await Task.CompletedTask;
    }

    [Fact]
    public async Task OutboxDrain_DisposeOrder_DiagLoggerSurvivesDrainProviderStopAndDispose()
    {
        var tempDir = Path.Combine(Path.GetTempPath(), $"aster-load-diag-test-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempDir);
        var logPath = Path.Combine(tempDir, "diag.log");

        try
        {
            var diagLoggerProvider = new SqlServerOutboxDrainHelper.DiagnosticFileLoggerProvider(logPath);
            var services = new ServiceCollection();
            services.AddLogging(b =>
            {
                b.ClearProviders();
                b.SetMinimumLevel(LogLevel.Debug);
                b.AddProvider(diagLoggerProvider);
            });
            services.AddHostedService<ShutdownLoggingHostedService>();
            var drainProvider = services.BuildServiceProvider();

            foreach (var hosted in drainProvider.GetServices<IHostedService>())
            {
                await hosted.StartAsync(CancellationToken.None);
            }

            await SqlServerOutboxDrainHelper.DisposeProvidersAndDiagLoggerAsync(
                warmupProvider: null,
                drainProvider: drainProvider,
                diagLoggerProvider: diagLoggerProvider);

            var logContents = await File.ReadAllTextAsync(logPath);
            Assert.Contains("shutdown-log-from-hosted-service", logContents, StringComparison.Ordinal);
            Assert.Contains("dispose-log-from-hosted-service", logContents, StringComparison.Ordinal);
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
    public async Task OutboxDrain_NoConsumerMode_SuffixesScenarioAndMarksPassedNoConsumerAndIncludesDrainRate()
    {
        var tempDir = Path.Combine(Path.GetTempPath(), $"aster-load-noconsumer-test-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempDir);
        try
        {
            var delta = new LoadRunContext.MeasurementDelta(
                ElapsedSeconds: 0.5,
                MessagesPerSecond: 2000.0,
                ClientCpuPercent: 10.0,
                AllocBytesPerMessage: 128.0,
                Gen0: 1,
                Gen1: 0,
                Gen2: 0);

            var run = SqlServerOutboxDrainHelper.BuildOutboxDrainResult(
                scenarioId: "outbox.sqlserver.kafka",
                runIndex: 1,
                expectedMessages: 1000,
                publishedRows: 1000,
                uniqueReceived: 1000,
                duplicateDeliveries: 0,
                measuredDelta: delta,
                measuredDrainRate: 2400.5,
                latency: (0.0, 0.0, 0.0, 0.0),
                combinedImage: "mssql;kafka",
                noConsumer: true);

            Assert.Equal("outbox.sqlserver.kafka-noconsumer", run.Scenario);
            Assert.True(run.Passed);
            Assert.True(run.NoConsumer);
            Assert.Equal("PASSED_NO_CONSUMER", run.EffectiveStatus);
            Assert.Equal(2400.5, run.DrainMessagesPerSecond);

            var options = new LoadOptions
            {
                Scenario = "outbox.sqlserver.kafka",
                Messages = 1000,
                Warmup = 100,
                Repeat = 1,
            };

            await LoadReporter.WriteReportsAsync(tempDir, "abc1234", options, [run], "repro");

            var jsonlLines = await File.ReadAllLinesAsync(Path.Combine(tempDir, "outbox.sqlserver.kafka.jsonl"));
            Assert.Single(jsonlLines);
            using (var doc = JsonDocument.Parse(jsonlLines[0]))
            {
                Assert.Equal("outbox.sqlserver.kafka-noconsumer", doc.RootElement.GetProperty("scenario").GetString());
                Assert.Equal("PASSED_NO_CONSUMER", doc.RootElement.GetProperty("status").GetString());
                Assert.True(doc.RootElement.GetProperty("noConsumer").GetBoolean());
                Assert.Equal(2400.5, doc.RootElement.GetProperty("drainMessagesPerSecond").GetDouble(), precision: 1);
            }

            var summaryMd = await File.ReadAllTextAsync(Path.Combine(tempDir, "summary.md"));
            Assert.Contains("PASSED_NO_CONSUMER", summaryMd, StringComparison.Ordinal);
            Assert.Contains("-noconsumer", summaryMd, StringComparison.Ordinal);
            Assert.Contains("2400.5", summaryMd, StringComparison.Ordinal);
            Assert.DoesNotContain("| 1 | PASSED_NO_CONSUMER | 1000 | 1000 | 0 | 0 | n/a |", summaryMd, StringComparison.Ordinal);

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
            var agg = LoadReportSummary.AggregateScenario(run.Scenario, [run]);
            Assert.True(agg.AllPassed);
            Assert.True(agg.HasNoConsumerRuns);
            Assert.Equal(2400.5, agg.MedianDrainMsgPerSec);

            var consolidated = LoadReportSummary.FormatConsolidatedMarkdown(env, options, [agg], [run], "repro");
            Assert.Contains("outbox.sqlserver.kafka-noconsumer", consolidated, StringComparison.Ordinal);
            Assert.Contains("PASSED_NO_CONSUMER", consolidated, StringComparison.Ordinal);
            Assert.Contains("2400.5", consolidated, StringComparison.Ordinal);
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
    public void OutboxDrain_NoConsumerMode_FailedRun_ReportsFailedAndNullDrainRate()
    {
        var delta = new LoadRunContext.MeasurementDelta(
            ElapsedSeconds: 1.0,
            MessagesPerSecond: 0.0,
            ClientCpuPercent: 5.0,
            AllocBytesPerMessage: 64.0,
            Gen0: 0,
            Gen1: 0,
            Gen2: 0);

        var run = SqlServerOutboxDrainHelper.BuildOutboxDrainResult(
            scenarioId: "outbox.sqlserver.kafka",
            runIndex: 1,
            expectedMessages: 1000,
            publishedRows: 950,
            uniqueReceived: 950,
            duplicateDeliveries: 0,
            measuredDelta: delta,
            measuredDrainRate: 950.0,
            latency: (0.0, 0.0, 0.0, 0.0),
            combinedImage: "mssql;kafka",
            noConsumer: true);

        Assert.Equal("outbox.sqlserver.kafka-noconsumer", run.Scenario);
        Assert.False(run.Passed);
        Assert.True(run.NoConsumer);
        Assert.Equal("FAILED", run.EffectiveStatus);
        Assert.Null(run.DrainMessagesPerSecond);
    }

    private sealed partial class ShutdownLoggingHostedService(ILogger<ShutdownLoggingHostedService> logger)
        : IHostedService, IDisposable
    {
        public Task StartAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public Task StopAsync(CancellationToken cancellationToken)
        {
            LogShutdown(logger);
            return Task.CompletedTask;
        }

        public void Dispose()
        {
            LogDispose(logger);
        }

        [LoggerMessage(EventId = 1, Level = LogLevel.Debug, Message = "shutdown-log-from-hosted-service")]
        private static partial void LogShutdown(ILogger logger);

        [LoggerMessage(EventId = 2, Level = LogLevel.Debug, Message = "dispose-log-from-hosted-service")]
        private static partial void LogDispose(ILogger logger);
    }
}
