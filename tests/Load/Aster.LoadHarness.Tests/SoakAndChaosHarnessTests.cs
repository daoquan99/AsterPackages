using System.Buffers.Binary;
using System.Data.SqlTypes;
using System.Diagnostics;
using System.Text.Json;
using Aster.LoadHarness.Reporting;

namespace Aster.LoadHarness.Tests;

public sealed class SoakAndChaosHarnessTests
{
    public static TheoryData<string> SoakScenarioIds =>
    [
        "soak.rabbitmq.e2e",
        "soak.kafka.e2e",
        "soak.outbox.sqlserver.rabbitmq",
    ];

    public static TheoryData<string> ChaosScenarioIds =>
    [
        "chaos.rabbitmq.e2e",
        "chaos.kafka.e2e",
        "chaos.redis.e2e",
        "chaos.outbox.sqlserver.rabbitmq",
        "chaos.outbox.postgresql.rabbitmq",
    ];

    [Theory]
    [MemberData(nameof(SoakScenarioIds))]
    [MemberData(nameof(ChaosScenarioIds))]
    public void SoakAndChaosScenarios_AreRegisteredInKnownIdsAndDiscovered(string scenarioId)
    {
        Assert.Contains(scenarioId, ParseResult.KnownScenarioIds);

        var discovered = Program.DiscoverScenarios();
        Assert.True(discovered.ContainsKey(scenarioId), $"Scenario '{scenarioId}' was not discovered.");
    }

    [Fact]
    public void SoakCliOptions_ParseAndValidateBounds()
    {
        var ok1h = ParseResult.Parse([
            "--scenario", "soak.rabbitmq.e2e",
            "--soak-duration", "1h",
            "--soak-warmup", "2m",
            "--sample-interval", "1m",
            "--target-rate", "10000",
            "--max-rss-growth-pct", "10",
        ]);
        Assert.Equal(ParseOutcome.Ok, ok1h.Outcome);
        Assert.Equal(TimeSpan.FromHours(1), ok1h.Options!.SoakDuration);
        Assert.Equal(TimeSpan.FromMinutes(2), ok1h.Options.SoakWarmup);
        Assert.Equal(TimeSpan.FromMinutes(1), ok1h.Options.SampleInterval);
        Assert.Equal(10_000.0, ok1h.Options.TargetRate);
        Assert.Equal(10.0, ok1h.Options.MaxRssGrowthPercentPerHour);
        Assert.True(ok1h.Options.MaxDuration > TimeSpan.FromHours(1));

        var ok24h = ParseResult.Parse(["--scenario", "soak.kafka.e2e", "--soak-duration", "24h"]);
        Assert.Equal(ParseOutcome.Ok, ok24h.Outcome);
        Assert.Equal(TimeSpan.FromHours(24), ok24h.Options!.SoakDuration);
        Assert.True(ok24h.Options.MaxDuration > TimeSpan.FromHours(24));

        var explicitMaxDur = ParseResult.Parse([
            "--scenario", "soak.rabbitmq.e2e",
            "--soak-duration", "1h",
            "--max-duration", "250ms",
        ]);
        Assert.Equal(ParseOutcome.Ok, explicitMaxDur.Outcome);
        Assert.Equal(TimeSpan.FromMilliseconds(250), explicitMaxDur.Options!.MaxDuration);

        string[][] invalid =
        [
            ["--scenario", "soak.rabbitmq.e2e", "--soak-duration", "25h"],
            ["--scenario", "soak.rabbitmq.e2e", "--soak-duration", "0s"],
            ["--scenario", "soak.rabbitmq.e2e", "--soak-duration", "5m", "--soak-warmup", "5m"],
            ["--scenario", "soak.rabbitmq.e2e", "--sample-interval", "500ms"],
            ["--scenario", "soak.rabbitmq.e2e", "--target-rate", "0"],
            ["--scenario", "soak.rabbitmq.e2e", "--max-rss-growth-pct", "0"],
        ];

        foreach (var args in invalid)
        {
            var res = ParseResult.Parse(args);
            Assert.Equal(ParseOutcome.InvalidArgs, res.Outcome);
        }
    }

    [Fact]
    public void ChaosCliOptions_ParseAndValidateBounds()
    {
        var ok = ParseResult.Parse([
            "--scenario", "chaos.outbox.sqlserver.rabbitmq",
            "--chaos-faults", "kill-connection,pause,restart",
            "--chaos-pause-seconds", "30",
            "--chaos-rounds", "2",
            "--chaos-interval", "10s",
            "--chaos-recovery-timeout", "120s",
            "--chaos-target", "db",
            "--chaos-max-dup-ratio", "0.25",
        ]);
        Assert.Equal(ParseOutcome.Ok, ok.Outcome);
        Assert.Equal("kill-connection,pause,restart", ok.Options!.ChaosFaults);
        Assert.Equal(30, ok.Options.ChaosPauseSeconds);
        Assert.Equal(2, ok.Options.ChaosRounds);
        Assert.Equal(TimeSpan.FromSeconds(10), ok.Options.ChaosInterval);
        Assert.Equal(TimeSpan.FromSeconds(120), ok.Options.ChaosRecoveryTimeout);
        Assert.Equal(ChaosTarget.Db, ok.Options.ChaosTarget);
        Assert.Equal(0.25, ok.Options.ChaosMaxDuplicateRatio);
        Assert.True(ok.Options.MaxDuration >= TimeSpan.FromMinutes(15));

        string[][] invalid =
        [
            ["--scenario", "chaos.rabbitmq.e2e", "--chaos-faults", "bogus"],
            ["--scenario", "chaos.rabbitmq.e2e", "--chaos-pause-seconds", "0"],
            ["--scenario", "chaos.rabbitmq.e2e", "--chaos-rounds", "0"],
            ["--scenario", "chaos.rabbitmq.e2e", "--chaos-target", "invalid"],
            ["--scenario", "chaos.rabbitmq.e2e", "--chaos-max-dup-ratio", "-0.1"],
        ];

        foreach (var args in invalid)
        {
            var res = ParseResult.Parse(args);
            Assert.Equal(ParseOutcome.InvalidArgs, res.Outcome);
        }
    }

    [Fact]
    public void SoakSequenceTracker_RetiresCompletedBlocks_AndDetectsDuplicatesAndMissing()
    {
        var tracker = new SoakSequenceTracker();
        var ts = Stopwatch.GetTimestamp();
        const long totalPublished = 200_000;

        // Deliver all except sequences 10 and 150_005, plus duplicates in both retired and active ranges.
        for (long seq = 0; seq < totalPublished; seq++)
        {
            if (seq is 10 or 150_005)
            {
                continue;
            }

            tracker.RecordDelivery(seq, ts);
        }

        // Now deliver seq 10 so block 0 becomes complete and blocks 0..1 can retire.
        tracker.RecordDelivery(10, ts);
        // Duplicate in retired block 0 and active block 2.
        tracker.RecordDelivery(5, ts);
        tracker.RecordDelivery(150_000, ts);

        tracker.NotifyProducerCompleted(totalPublished);

        Assert.Equal(totalPublished - 1, tracker.UniqueReceived);
        Assert.Equal(2, tracker.DuplicateDeliveries);
        Assert.Equal(1, tracker.GetMissingCount(totalPublished));
        Assert.True(tracker.ActiveBlockCount <= 4, $"Expected retired blocks to bound memory, got {tracker.ActiveBlockCount} active blocks.");

        var missingSample = tracker.GetSampleMissingSequences(totalPublished, maxSamples: 5);
        Assert.Equal([150_005L], missingSample);

        // Deliver the last missing sequence and confirm completion.
        tracker.RecordDelivery(150_005, ts);
        Assert.Equal(totalPublished, tracker.UniqueReceived);
        Assert.Equal(0, tracker.GetMissingCount(totalPublished));
        Assert.Empty(tracker.GetSampleMissingSequences(totalPublished));
    }

    [Fact]
    public void SoakLeakEvaluator_DetectsRssAndChannelLeaks_AndAllowsStableNoise()
    {
        var start = new DateTimeOffset(2026, 12, 5, 10, 0, 0, TimeSpan.Zero);

        // 1. Steady 1-hour run (+2%/h RSS, stable channels/handles) => PASS
        var steadySamples = Enumerable.Range(0, 61)
            .Select(m => new SoakSample(
                TimestampUtc: start.AddMinutes(m),
                ElapsedSeconds: m * 60.0,
                Phase: "measured",
                WorkingSetBytes: 200_000_000L + (long)(m * (4_000_000.0 / 60.0)),
                PrivateMemoryBytes: 180_000_000L,
                ManagedHeapBytes: 50_000_000L,
                Gen0Count: m * 10,
                Gen1Count: m * 2,
                Gen2Count: m / 10,
                HandleCount: 500 + (m % 3),
                TcpEstablishedCount: 18,
                BrokerConnectionCount: 2,
                BrokerChannelCount: 18,
                PublishedCount: m * 600_000L,
                UniqueReceivedCount: m * 600_000L,
                DuplicateCount: 0,
                InFlightBacklog: 0,
                RateMsgPerSec: 10_000.0))
            .ToArray();

        var steadyVerdict = SoakLeakEvaluator.Evaluate(steadySamples, maxRssGrowthPercentPerHour: 10.0);
        Assert.True(steadyVerdict.Passed, steadyVerdict.FailureReason);
        Assert.InRange(steadyVerdict.Summary.RssGrowthPercentPerHour, 1.5, 2.5);

        // 2. Leaky 1-hour run (+18%/h RSS) => FAIL
        var leakyRssSamples = Enumerable.Range(0, 61)
            .Select(m => steadySamples[m] with
            {
                WorkingSetBytes = 200_000_000L + (long)(m * (36_000_000.0 / 60.0)),
            })
            .ToArray();

        var leakyRssVerdict = SoakLeakEvaluator.Evaluate(leakyRssSamples, maxRssGrowthPercentPerHour: 10.0);
        Assert.False(leakyRssVerdict.Passed);
        Assert.Contains("RSS", leakyRssVerdict.FailureReason, StringComparison.OrdinalIgnoreCase);

        // 3. Leaking broker channels (18 -> 250) => FAIL
        var leakyChannelSamples = Enumerable.Range(0, 61)
            .Select(m => steadySamples[m] with
            {
                BrokerChannelCount = 18 + (m * 4),
            })
            .ToArray();

        var leakyChannelVerdict = SoakLeakEvaluator.Evaluate(leakyChannelSamples, maxRssGrowthPercentPerHour: 10.0);
        Assert.False(leakyChannelVerdict.Passed);
        Assert.Contains("channel", leakyChannelVerdict.FailureReason, StringComparison.OrdinalIgnoreCase);

        // 4. Short 5-minute run with +2% minor jitter => PASS (no 12x false positive extrapolation)
        var shortJitterSamples = Enumerable.Range(0, 6)
            .Select(m => steadySamples[m] with
            {
                WorkingSetBytes = 200_000_000L + (m * 800_000L),
            })
            .ToArray();

        var shortJitterVerdict = SoakLeakEvaluator.Evaluate(shortJitterSamples, maxRssGrowthPercentPerHour: 10.0);
        Assert.True(shortJitterVerdict.Passed, shortJitterVerdict.FailureReason);

        // 5. Short 5-minute run with +25% actual RSS blowup => FAIL
        var shortBlowupSamples = Enumerable.Range(0, 6)
            .Select(m => steadySamples[m] with
            {
                WorkingSetBytes = 200_000_000L + (m * 10_000_000L),
            })
            .ToArray();

        var shortBlowupVerdict = SoakLeakEvaluator.Evaluate(shortBlowupSamples, maxRssGrowthPercentPerHour: 10.0);
        Assert.False(shortBlowupVerdict.Passed);

        // 6. Short 5-minute run with +5% RSS leak (60%/h) => FAIL under proportional short-run threshold
        var shortModerateLeakSamples = Enumerable.Range(0, 6)
            .Select(m => steadySamples[m] with
            {
                WorkingSetBytes = 200_000_000L + (m * 2_000_000L),
            })
            .ToArray();

        var shortModerateLeakVerdict = SoakLeakEvaluator.Evaluate(shortModerateLeakSamples, maxRssGrowthPercentPerHour: 10.0);
        Assert.False(shortModerateLeakVerdict.Passed);
        Assert.Contains("RSS", shortModerateLeakVerdict.FailureReason, StringComparison.OrdinalIgnoreCase);

        // 7. Short 5-minute run with OS handle leak (500 -> 650) => FAIL even when < 15 minutes
        var shortHandleLeakSamples = Enumerable.Range(0, 6)
            .Select(m => steadySamples[m] with
            {
                HandleCount = 500 + (m * 30),
            })
            .ToArray();

        var shortHandleLeakVerdict = SoakLeakEvaluator.Evaluate(shortHandleLeakSamples, maxRssGrowthPercentPerHour: 10.0);
        Assert.False(shortHandleLeakVerdict.Passed);
        Assert.Contains("handle", shortHandleLeakVerdict.FailureReason, StringComparison.OrdinalIgnoreCase);

        // 8. 1-hour run with moderate OS handle leak (500 -> 800) => FAIL
        var longHandleLeakSamples = Enumerable.Range(0, 61)
            .Select(m => steadySamples[m] with
            {
                HandleCount = 500 + (m * 5),
            })
            .ToArray();

        var longHandleLeakVerdict = SoakLeakEvaluator.Evaluate(longHandleLeakSamples, maxRssGrowthPercentPerHour: 10.0);
        Assert.False(longHandleLeakVerdict.Passed);
        Assert.Contains("handle", longHandleLeakVerdict.FailureReason, StringComparison.OrdinalIgnoreCase);

        // 9. Tightened broker channel leak threshold (baseline + 4: 18 -> 23 fails)
        var smallChannelLeakSamples = Enumerable.Range(0, 6)
            .Select(m => steadySamples[m] with
            {
                BrokerChannelCount = 18 + m,
            })
            .ToArray();

        var smallChannelLeakVerdict = SoakLeakEvaluator.Evaluate(smallChannelLeakSamples, maxRssGrowthPercentPerHour: 10.0);
        Assert.False(smallChannelLeakVerdict.Passed);
        Assert.Contains("channel", smallChannelLeakVerdict.FailureReason, StringComparison.OrdinalIgnoreCase);

        // 10. Tightened broker connection leak threshold (baseline + 4: 2 -> 7 fails)
        var smallConnLeakSamples = Enumerable.Range(0, 6)
            .Select(m => steadySamples[m] with
            {
                BrokerConnectionCount = 2 + m,
            })
            .ToArray();

        var smallConnLeakVerdict = SoakLeakEvaluator.Evaluate(smallConnLeakSamples, maxRssGrowthPercentPerHour: 10.0);
        Assert.False(smallConnLeakVerdict.Passed);
        Assert.Contains("connection", smallConnLeakVerdict.FailureReason, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void LoadContainerHelpers_UsesNonHardcodedEphemeralPasswords_WithSafeCharacters()
    {
        var p1 = LoadContainerHelpers.CreateEphemeralPassword();
        var p2 = LoadContainerHelpers.CreateEphemeralPassword();

        Assert.NotEqual(p1, p2);
        Assert.True(p1.Length >= 20);
        Assert.Contains(p1, char.IsUpper);
        Assert.Contains(p1, char.IsLower);
        Assert.Contains(p1, char.IsDigit);
        Assert.Contains('!', p1);
        Assert.DoesNotContain(p1, c => c is '@' or ':' or '/' or '?' or '#' or '%' or ';' or '=' or '\'' or '"');

        Assert.NotEqual("AsterLoad!Passw0rd2026", LoadContainerHelpers.SqlServerPassword);
        Assert.NotEqual("AsterLoad!Pg2026", LoadContainerHelpers.PostgreSqlPassword);
        Assert.NotEqual("guest", LoadContainerHelpers.RabbitMqPassword);
    }

    [Fact]
    public async Task SoakRatePacer_EmitsContiguousSequencesNearTargetRate()
    {
        var published = new System.Collections.Concurrent.ConcurrentBag<long>();
        // Generous safety timeout so slow CI scheduling does not cancel the 350ms run prematurely.
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));

        var total = await SoakRatePacer.RunAsync(
            targetRatePerSecond: 1_000,
            workerCount: 2,
            maxBatchPerTick: 20,
            publishBatchAsync: (startSeq, count, ct) =>
            {
                for (var i = 0; i < count; i++)
                {
                    published.Add(startSeq + i);
                }

                return Task.CompletedTask;
            },
            duration: TimeSpan.FromMilliseconds(350),
            cancellationToken: cts.Token);

        // Keep the 150 lower bound to prove time-based credit refill beyond the initial 20-credit burst; widen upper bound for CI jitter.
        Assert.InRange(total, 150, 2_000);
        Assert.Equal(total, published.Count);
        var distinct = published.OrderBy(static x => x).ToArray();
        Assert.Equal(Enumerable.Range(0, (int)total).Select(static x => (long)x), distinct);
    }

    [Fact]
    public async Task LoadReporter_WritesSoakAndChaosMetadataToJsonlAndSummary()
    {
        var tempDir = Path.Combine(Path.GetTempPath(), $"aster-soak-chaos-report-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempDir);
        try
        {
            var soakRun = new LoadRunResult
            {
                Scenario = "soak.rabbitmq.e2e",
                RunIndex = 1,
                Passed = true,
                ExpectedMessages = 100_000,
                UniqueReceivedMessages = 100_000,
                DuplicateMessages = 0,
                ElapsedSeconds = 300.0,
                MessagesPerSecond = 333.3,
                Soak = new SoakSummary
                {
                    DurationSeconds = 300.0,
                    WarmupSeconds = 30.0,
                    TargetRateMsgPerSec = 10_000.0,
                    SampleCount = 5,
                    BaselineRssBytes = 200_000_000L,
                    PeakRssBytes = 210_000_000L,
                    FinalRssBytes = 204_000_000L,
                    RssNetGrowthPercent = 2.0,
                    RssGrowthPercentPerHour = 2.1,
                    Gen2Delta = 2,
                    BaselineHandles = 450,
                    FinalHandles = 455,
                    PeakHandles = 460,
                    BaselineTcpConnections = 18,
                    FinalTcpConnections = 18,
                    PeakTcpConnections = 20,
                    BaselineBrokerConnections = 2,
                    FinalBrokerConnections = 2,
                    PeakBrokerConnections = 2,
                    BaselineBrokerChannels = 18,
                    FinalBrokerChannels = 18,
                    PeakBrokerChannels = 18,
                    SamplesFile = "soak.rabbitmq.e2e.soak-samples.jsonl",
                },
            };

            var soakOpts = new LoadOptions
            {
                Scenario = "soak.rabbitmq.e2e",
                SoakDuration = TimeSpan.FromMinutes(5),
                SoakWarmup = TimeSpan.FromSeconds(30),
                SampleInterval = TimeSpan.FromMinutes(1),
                TargetRate = 10_000.0,
                Repeat = 1,
            };

            await LoadReporter.WriteReportsAsync(tempDir, "abc1234", soakOpts, [soakRun], "repro-soak");

            var soakJsonl = await File.ReadAllLinesAsync(Path.Combine(tempDir, "soak.rabbitmq.e2e.jsonl"));
            Assert.Single(soakJsonl);
            using (var doc = JsonDocument.Parse(soakJsonl[0]))
            {
                Assert.True(doc.RootElement.TryGetProperty("soak", out var soakEl));
                Assert.Equal(2.1, soakEl.GetProperty("rssGrowthPercentPerHour").GetDouble(), precision: 1);
                Assert.False(doc.RootElement.TryGetProperty("chaos", out _));
            }

            var soakMd = await File.ReadAllTextAsync(Path.Combine(tempDir, "summary.md"));
            Assert.Contains("Soak Metrics & Leak Check", soakMd, StringComparison.Ordinal);

            var chaosRun = new LoadRunResult
            {
                Scenario = "chaos.rabbitmq.e2e",
                RunIndex = 1,
                Passed = true,
                ExpectedMessages = 5_000,
                UniqueReceivedMessages = 5_000,
                DuplicateMessages = 12,
                ElapsedSeconds = 65.0,
                MessagesPerSecond = 76.9,
                Chaos = new ChaosSummary
                {
                    Target = "broker",
                    PauseSeconds = 30,
                    Rounds = 1,
                    EventsFile = "chaos.rabbitmq.e2e.chaos-events.jsonl",
                    Events =
                    [
                        new ChaosFaultEvent(
                            Round: 1,
                            FaultType: "pause",
                            Target: "broker",
                            StartedAtUtc: DateTimeOffset.UtcNow.AddSeconds(-35),
                            FaultDurationSeconds: 30.1,
                            RecoverySeconds: 1.8,
                            Recovered: true,
                            SentBefore: 1000,
                            ReceivedBefore: 990,
                            SentAfterRecovery: 1050,
                            ReceivedAfterRecovery: 1050,
                            Notes: null),
                    ],
                },
            };

            var chaosOpts = new LoadOptions { Scenario = "chaos.rabbitmq.e2e", Repeat = 1 };
            await LoadReporter.WriteReportsAsync(tempDir, "abc1234", chaosOpts, [chaosRun], "repro-chaos");

            var chaosJsonl = await File.ReadAllLinesAsync(Path.Combine(tempDir, "chaos.rabbitmq.e2e.jsonl"));
            Assert.Single(chaosJsonl);
            using (var doc = JsonDocument.Parse(chaosJsonl[0]))
            {
                Assert.True(doc.RootElement.TryGetProperty("chaos", out var chaosEl));
                Assert.Equal("broker", chaosEl.GetProperty("target").GetString());
                Assert.False(doc.RootElement.TryGetProperty("soak", out _));
            }

            var chaosMd = await File.ReadAllTextAsync(Path.Combine(tempDir, "summary.md"));
            Assert.Contains("Chaos Fault & Recovery", chaosMd, StringComparison.Ordinal);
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
    public void SqlMemoryAndContainerMemoryCliOptions_ParseAndValidateBounds()
    {
        var defaults = ParseResult.Parse(["--scenario", "soak.outbox.sqlserver.rabbitmq"]);
        Assert.Equal(ParseOutcome.Ok, defaults.Outcome);
        Assert.Null(defaults.Options!.SqlMemoryMb);
        Assert.Null(defaults.Options.ContainerMemoryMb);
        Assert.Equal(2048, defaults.Options.ResolveContainerMemoryMb());
        Assert.Equal(1280, defaults.Options.ResolveSqlMemoryMb());

        var customContainer = ParseResult.Parse([
            "--scenario", "soak.outbox.sqlserver.rabbitmq",
            "--container-memory-mb", "4096",
        ]);
        Assert.Equal(ParseOutcome.Ok, customContainer.Outcome);
        Assert.Equal(4096, customContainer.Options!.ResolveContainerMemoryMb());
        Assert.Equal(2560, customContainer.Options.ResolveSqlMemoryMb());

        var explicitBoth = ParseResult.Parse([
            "--scenario", "soak.outbox.sqlserver.rabbitmq",
            "--container-memory-mb", "4096",
            "--sql-memory-mb", "2560",
        ]);
        Assert.Equal(ParseOutcome.Ok, explicitBoth.Outcome);
        Assert.Equal(4096, explicitBoth.Options!.ResolveContainerMemoryMb());
        Assert.Equal(2560, explicitBoth.Options.ResolveSqlMemoryMb());

        var explicitSqlOnly = ParseResult.Parse([
            "--scenario", "outbox.sqlserver.rabbitmq",
            "--sql-memory-mb", "1024",
        ]);
        Assert.Equal(ParseOutcome.Ok, explicitSqlOnly.Outcome);
        Assert.Equal(2048, explicitSqlOnly.Options!.ResolveContainerMemoryMb());
        Assert.Equal(1024, explicitSqlOnly.Options.ResolveSqlMemoryMb());

        string[][] invalid =
        [
            ["--scenario", "soak.outbox.sqlserver.rabbitmq", "--sql-memory-mb", "0"],
            ["--scenario", "soak.outbox.sqlserver.rabbitmq", "--sql-memory-mb", "255"],
            ["--scenario", "soak.outbox.sqlserver.rabbitmq", "--sql-memory-mb", "3072"],
            ["--scenario", "soak.outbox.sqlserver.rabbitmq", "--container-memory-mb", "256"],
            ["--scenario", "soak.outbox.sqlserver.rabbitmq", "--container-memory-mb", "1024", "--sql-memory-mb", "1536"],
        ];

        foreach (var args in invalid)
        {
            var res = ParseResult.Parse(args);
            Assert.Equal(ParseOutcome.InvalidArgs, res.Outcome);
        }
    }

    [Fact]
    public void SoakInFlightCliOptions_ParseAndValidateBounds()
    {
        var defaults = ParseResult.Parse(["--scenario", "soak.rabbitmq.e2e"]);
        Assert.Equal(ParseOutcome.Ok, defaults.Outcome);
        Assert.Null(defaults.Options!.SoakInFlight);
        Assert.Equal(32, defaults.Options.ResolveSoakInFlight(32));

        var explicitVal = ParseResult.Parse(["--scenario", "soak.rabbitmq.e2e", "--soak-in-flight", "16"]);
        Assert.Equal(ParseOutcome.Ok, explicitVal.Outcome);
        Assert.Equal(16, explicitVal.Options!.SoakInFlight);
        Assert.Equal(16, explicitVal.Options.ResolveSoakInFlight(32));

        string[][] invalid =
        [
            ["--scenario", "soak.rabbitmq.e2e", "--soak-in-flight", "0"],
            ["--scenario", "soak.rabbitmq.e2e", "--soak-in-flight", "257"],
            ["--scenario", "soak.rabbitmq.e2e", "--soak-in-flight", "abc"],
        ];

        foreach (var args in invalid)
        {
            var res = ParseResult.Parse(args);
            Assert.Equal(ParseOutcome.InvalidArgs, res.Outcome);
        }
    }

    [Fact]
    public async Task SoakRatePacer_PipelinedInFlight_ExecutesConcurrentlyAndEmitsContiguousSequences()
    {
        var published = new System.Collections.Concurrent.ConcurrentBag<long>();
        var currentActive = 0;
        var maxObservedActive = 0;
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));

        var totalTask = SoakRatePacer.RunAsync(
            targetRatePerSecond: 10_000,
            workerCount: 2,
            maxBatchPerTick: 1,
            publishBatchAsync: async (startSeq, count, ct) =>
            {
                var active = Interlocked.Increment(ref currentActive);
                while (true)
                {
                    var prev = Volatile.Read(ref maxObservedActive);
                    if (active <= prev || Interlocked.CompareExchange(ref maxObservedActive, active, prev) == prev)
                    {
                        break;
                    }
                }

                if (active >= 4)
                {
                    gate.TrySetResult();
                }

                await gate.Task.WaitAsync(TimeSpan.FromSeconds(2), ct);
                for (var i = 0; i < count; i++)
                {
                    published.Add(startSeq + i);
                }

                Interlocked.Decrement(ref currentActive);
            },
            duration: TimeSpan.FromMilliseconds(350),
            cancellationToken: cts.Token,
            maxInFlightPerWorker: 4);

        var total = await totalTask;
        Assert.True(maxObservedActive > 2, $"Expected pipelined concurrency > workerCount (2), observed {maxObservedActive}.");
        Assert.Equal(total, published.Count);
        var distinct = published.OrderBy(static x => x).ToArray();
        Assert.Equal(Enumerable.Range(0, (int)total).Select(static x => (long)x), distinct);
    }

    [Fact]
    public async Task LoadReporter_ReportsEffectiveOutboxConcurrencyAndBatch_AndSqlMemoryLimit()
    {
        var tempDir = Path.Combine(Path.GetTempPath(), $"aster-load-effective-knobs-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempDir);
        try
        {
            var options = ParseResult.Parse(["--scenario", "soak.outbox.sqlserver.rabbitmq"]).Options!;
            var run = new LoadRunResult
            {
                Scenario = "soak.outbox.sqlserver.rabbitmq",
                RunIndex = 1,
                Passed = true,
                ExpectedMessages = 1_000,
                UniqueReceivedMessages = 1_000,
                DuplicateMessages = 0,
                ElapsedSeconds = 1.0,
                MessagesPerSecond = 1_000.0,
            };

            await LoadReporter.WriteReportsAsync(tempDir, "abc1234", options, [run], "repro");

            var summaryMd = await File.ReadAllTextAsync(Path.Combine(tempDir, "summary.md"));
            Assert.Contains("outbox-concurrency=4", summaryMd, StringComparison.Ordinal);
            Assert.Contains("outbox-batch=100", summaryMd, StringComparison.Ordinal);
            Assert.Contains("MSSQL_MEMORY_LIMIT_MB=1280", summaryMd, StringComparison.Ordinal);

            var jsonl = await File.ReadAllLinesAsync(Path.Combine(tempDir, "soak.outbox.sqlserver.rabbitmq.jsonl"));
            using var doc = JsonDocument.Parse(jsonl[0]);
            var knobs = doc.RootElement.GetProperty("knobs");
            Assert.Equal(4, knobs.GetProperty("outboxConcurrency").GetInt32());
            Assert.Equal(100, knobs.GetProperty("outboxBatch").GetInt32());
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
    public void SoakSharedRunner_ResolvePacing_KeepsSequentialDefaultForKafka_AndRestoresBatchPerTickWhenInFlightIs1()
    {
        var kafkaDefaults = ParseResult.Parse(["--scenario", "soak.kafka.e2e"]).Options!;
        var kafkaPacing = Aster.LoadHarness.Scenarios.Soak.SoakSharedRunner.ResolvePacing(
            kafkaDefaults, targetRate: 20_000.0, workerCount: 16, defaultInFlightPerWorker: 1);
        Assert.Equal(1, kafkaPacing.MaxInFlightPerWorker);
        Assert.Equal(50, kafkaPacing.MaxBatchPerTick);

        var kafkaOptIn = ParseResult.Parse(["--scenario", "soak.kafka.e2e", "--soak-in-flight", "16"]).Options!;
        var kafkaOptInPacing = Aster.LoadHarness.Scenarios.Soak.SoakSharedRunner.ResolvePacing(
            kafkaOptIn, targetRate: 20_000.0, workerCount: 16, defaultInFlightPerWorker: 1);
        Assert.Equal(16, kafkaOptInPacing.MaxInFlightPerWorker);
        Assert.Equal(1, kafkaOptInPacing.MaxBatchPerTick);

        var rmqDefaults = ParseResult.Parse(["--scenario", "soak.rabbitmq.e2e"]).Options!;
        var rmqPacing = Aster.LoadHarness.Scenarios.Soak.SoakSharedRunner.ResolvePacing(
            rmqDefaults, targetRate: 8_000.0, workerCount: 16, defaultInFlightPerWorker: 32);
        Assert.Equal(32, rmqPacing.MaxInFlightPerWorker);
        Assert.Equal(1, rmqPacing.MaxBatchPerTick);

        var rmqLegacySingle = ParseResult.Parse(["--scenario", "soak.rabbitmq.e2e", "--soak-in-flight", "1"]).Options!;
        var rmqLegacyPacing = Aster.LoadHarness.Scenarios.Soak.SoakSharedRunner.ResolvePacing(
            rmqLegacySingle, targetRate: 8_000.0, workerCount: 16, defaultInFlightPerWorker: 32);
        Assert.Equal(1, rmqLegacyPacing.MaxInFlightPerWorker);
        Assert.Equal(25, rmqLegacyPacing.MaxBatchPerTick);

        var batchOpts = ParseResult.Parse(["--scenario", "soak.rabbitmq.e2e", "--publish-mode", "batch", "--batch-size", "75"]).Options!;
        var batchPacing = Aster.LoadHarness.Scenarios.Soak.SoakSharedRunner.ResolvePacing(
            batchOpts, targetRate: 8_000.0, workerCount: 16, defaultInFlightPerWorker: 4);
        Assert.Equal(4, batchPacing.MaxInFlightPerWorker);
        Assert.Equal(75, batchPacing.MaxBatchPerTick);
    }

    [Fact]
    public void SoakOutboxSqlServerRabbitMqScenario_CreateSqlSequentialLowerBound_OrdersBelowFutureAndMatchesSqlGuidTimestampLayout()
    {
        var t0 = new DateTimeOffset(2026, 12, 7, 15, 0, 0, TimeSpan.Zero);
        var olderCutoff = Aster.LoadHarness.Scenarios.Soak.SoakOutboxSqlServerRabbitMqScenario.CreateSqlSequentialLowerBound(t0.AddSeconds(-5));
        var cutoff = Aster.LoadHarness.Scenarios.Soak.SoakOutboxSqlServerRabbitMqScenario.CreateSqlSequentialLowerBound(t0);
        var newerCutoff = Aster.LoadHarness.Scenarios.Soak.SoakOutboxSqlServerRabbitMqScenario.CreateSqlSequentialLowerBound(t0.AddSeconds(5));

        Assert.True(new SqlGuid(olderCutoff).CompareTo(new SqlGuid(cutoff)) < 0);
        Assert.True(new SqlGuid(cutoff).CompareTo(new SqlGuid(newerCutoff)) < 0);

        var bytes = cutoff.ToByteArray();
        Span<byte> paddedMs = stackalloc byte[8];
        bytes.AsSpan(10, 6).CopyTo(paddedMs[2..]);
        Assert.Equal(t0.ToUnixTimeMilliseconds(), BinaryPrimitives.ReadInt64BigEndian(paddedMs));
        Assert.Equal(0x80, bytes[8]);
        Assert.Equal(0, bytes[9]);
        for (var i = 0; i < 8; i++)
        {
            Assert.Equal(0, bytes[i]);
        }
    }

    [Fact]
    public async Task LoadReporter_WritesOutboxSoakIdModeIndexStatsAndDeadlockCount_ToJsonlAndSummary()
    {
        var tempDir = Path.Combine(Path.GetTempPath(), $"aster-outbox-soak-diag-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempDir);
        try
        {
            var run = new LoadRunResult
            {
                Scenario = "soak.outbox.sqlserver.rabbitmq",
                RunIndex = 1,
                Passed = true,
                ExpectedMessages = 10_000,
                UniqueReceivedMessages = 10_000,
                DuplicateMessages = 0,
                ElapsedSeconds = 60.0,
                MessagesPerSecond = 166.7,
                Soak = new SoakSummary
                {
                    DurationSeconds = 60.0,
                    WarmupSeconds = 10.0,
                    TargetRateMsgPerSec = 1_200.0,
                    SampleCount = 2,
                    BaselineRssBytes = 150_000_000L,
                    PeakRssBytes = 155_000_000L,
                    FinalRssBytes = 152_000_000L,
                    RssNetGrowthPercent = 1.33,
                    RssGrowthPercentPerHour = 2.0,
                    Gen2Delta = 1,
                    BaselineHandles = 500,
                    FinalHandles = 510,
                    PeakHandles = 520,
                    BaselineTcpConnections = 10,
                    FinalTcpConnections = 10,
                    PeakTcpConnections = 12,
                    OutboxIdMode = "sqlserver-monotonic",
                    CleanupDeadlockCount = 3,
                    BatchMarkFailedCount = 0,
                    MarkPublishedFailedCount = 0,
                    LeaseLostCount = 0,
                    TotalWarningCount = 3,
                    OutboxIndexStats =
                    [
                        new SoakOutboxIndexStats("OutboxMessages", "PK_OutboxMessages", 42.5, 68.4, 512, 512, 10_000),
                        new SoakOutboxIndexStats("OutboxDeliveries", "PK_OutboxDeliveries", 31.0, 72.1, 128, 128, 10_000),
                    ],
                },
            };

            var opts = new LoadOptions
            {
                Scenario = "soak.outbox.sqlserver.rabbitmq",
                SoakDuration = TimeSpan.FromMinutes(1),
                SoakWarmup = TimeSpan.FromSeconds(10),
                Repeat = 1,
            };

            await LoadReporter.WriteReportsAsync(tempDir, "abc1234", opts, [run], "repro");

            var jsonl = await File.ReadAllLinesAsync(Path.Combine(tempDir, "soak.outbox.sqlserver.rabbitmq.jsonl"));
            Assert.Single(jsonl);
            using (var doc = JsonDocument.Parse(jsonl[0]))
            {
                var soakEl = doc.RootElement.GetProperty("soak");
                Assert.Equal("sqlserver-monotonic", soakEl.GetProperty("outboxIdMode").GetString());
                Assert.Equal(3, soakEl.GetProperty("cleanupDeadlockCount").GetInt32());
                var idxArr = soakEl.GetProperty("outboxIndexStats");
                Assert.Equal(2, idxArr.GetArrayLength());
                Assert.Equal("PK_OutboxMessages", idxArr[0].GetProperty("indexName").GetString());
                Assert.Equal(512, idxArr[0].GetProperty("leafAllocationCount").GetInt64());
            }

            var md = await File.ReadAllTextAsync(Path.Combine(tempDir, "summary.md"));
            Assert.Contains("Outbox Soak Diagnostics", md, StringComparison.Ordinal);
            Assert.Contains("sqlserver-monotonic", md, StringComparison.Ordinal);
            Assert.Contains("Cleanup Deadlocks (3202)", md, StringComparison.Ordinal);
            Assert.Contains("`OutboxMessages.PK_OutboxMessages`", md, StringComparison.Ordinal);
            Assert.Contains("Leaf Allocations", md, StringComparison.Ordinal);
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
    public void SoakSequenceTracker_TracksPerWindowAndIntervalLatency_WithoutDistortingOverallHistogram()
    {
        var time = new FakeTestTimeProvider(new DateTimeOffset(2026, 12, 7, 12, 0, 0, TimeSpan.Zero));
        var tracker = new SoakSequenceTracker(time, TimeSpan.FromMinutes(10));

        // Advance 2m before measured phase begins; BeginLatencyWindows() should anchor Window 0 at measured start.
        time.Advance(TimeSpan.FromMinutes(2));
        tracker.BeginLatencyWindows();

        // Window 0 [0..600s): clean 10-20ms deliveries.
        time.Advance(TimeSpan.FromMinutes(1));
        for (var i = 0; i < 100; i++)
        {
            var sent = time.GetTimestamp();
            time.Advance(TimeSpan.FromMilliseconds(i < 50 ? 10 : 20));
            tracker.RecordDelivery(i, sent);
        }

        var interval0 = tracker.ConsumeIntervalLatencySummaryMs();
        Assert.NotNull(interval0);
        Assert.Equal(100, interval0!.Value.SampleCount);
        Assert.InRange(interval0.Value.P50Ms, 9.0, 11.0);
        Assert.InRange(interval0.Value.P99Ms, 19.0, 21.0);
        Assert.Null(tracker.ConsumeIntervalLatencySummaryMs());

        // Window 1 [600..1200s): noisy window with 25_000ms tail spike.
        time.Advance(TimeSpan.FromMinutes(10));
        for (var i = 100; i < 200; i++)
        {
            var sent = time.GetTimestamp();
            time.Advance(TimeSpan.FromMilliseconds(i >= 195 ? 25_000 : 15));
            tracker.RecordDelivery(i, sent);
        }

        // Skip Window 2 [1200..1800s) completely, then record clean Window 3 [1800..2400s).
        time.Advance(TimeSpan.FromMinutes(20));
        for (var i = 200; i < 300; i++)
        {
            var sent = time.GetTimestamp();
            time.Advance(TimeSpan.FromMilliseconds(i < 250 ? 5 : 10));
            tracker.RecordDelivery(i, sent);
        }

        var windows = tracker.GetLatencyWindowsMs();
        Assert.Equal(4, windows.Count);

        Assert.Equal(0, windows[0].WindowIndex);
        Assert.Equal(0.0, windows[0].StartSeconds);
        Assert.Equal(600.0, windows[0].EndSeconds);
        Assert.Equal(100, windows[0].SampleCount);
        Assert.InRange(windows[0].P50Ms, 9.0, 11.0);
        Assert.InRange(windows[0].P99Ms, 19.0, 21.0);

        Assert.Equal(1, windows[1].WindowIndex);
        Assert.Equal(600.0, windows[1].StartSeconds);
        Assert.Equal(1200.0, windows[1].EndSeconds);
        Assert.Equal(100, windows[1].SampleCount);
        Assert.InRange(windows[1].P99Ms, 24_000.0, 26_000.0);
        Assert.InRange(windows[1].MaxMs, 24_900.0, 25_100.0);

        Assert.Equal(2, windows[2].WindowIndex);
        Assert.Equal(1200.0, windows[2].StartSeconds);
        Assert.Equal(1800.0, windows[2].EndSeconds);
        Assert.Equal(0, windows[2].SampleCount);
        Assert.Equal(0.0, windows[2].P50Ms);
        Assert.Equal(0.0, windows[2].P99Ms);

        Assert.Equal(3, windows[3].WindowIndex);
        Assert.Equal(1800.0, windows[3].StartSeconds);
        Assert.True(windows[3].EndSeconds > 1800.0 && windows[3].EndSeconds <= 2400.0);
        Assert.Equal(100, windows[3].SampleCount);
        Assert.InRange(windows[3].P50Ms, 4.0, 6.0);
        Assert.InRange(windows[3].P99Ms, 9.0, 11.0);

        var overall = tracker.GetLatencySummaryMs();
        Assert.InRange(overall.P99Ms, 24_000.0, 26_000.0);
        Assert.Equal(TimeSpan.TicksPerSecond, time.TimestampFrequency);
    }

    [Fact]
    public void SoakSequenceTracker_TracksLatencyAccurately_WhenTimestampFrequencyIsOneGigahertz()
    {
        var time = new OneGigahertzTestTimeProvider(new DateTimeOffset(2026, 12, 8, 12, 0, 0, TimeSpan.Zero));
        var tracker = new SoakSequenceTracker(time, TimeSpan.FromMinutes(10));
        tracker.BeginLatencyWindows();

        for (var i = 0; i < 100; i++)
        {
            var sent = time.GetTimestamp();
            time.Advance(TimeSpan.FromMilliseconds(i < 50 ? 10 : 20));
            tracker.RecordDelivery(i, sent);
        }

        var interval = tracker.ConsumeIntervalLatencySummaryMs();
        Assert.NotNull(interval);
        Assert.Equal(100, interval!.Value.SampleCount);
        Assert.InRange(interval.Value.P50Ms, 9.0, 11.0);
        Assert.InRange(interval.Value.P99Ms, 19.0, 21.0);
    }

    [Fact]
    public async Task SoakMetricsMonitor_CapturesIntervalLatency_InSamplesJsonl()
    {
        var tempDir = Path.Combine(Path.GetTempPath(), $"aster-soak-samples-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempDir);
        try
        {
            var samplesPath = Path.Combine(tempDir, "soak.outbox.sqlserver.rabbitmq.soak-samples.jsonl");
            var callCount = 0;
            await using (var monitor = new SoakMetricsMonitor(
                TimeSpan.FromMinutes(1),
                samplesPath,
                [],
                rabbitManagementHost: null,
                rabbitManagementPort: null,
                () => (1000, 1000, 0),
                () => "measured",
                () =>
                {
                    var call = Interlocked.Increment(ref callCount);
                    return call == 1 ? null : (12.5, 45.25, 88.0, 500L);
                }))
            {
                await monitor.StartAsync(CancellationToken.None);
                await monitor.CaptureSampleNowAsync(CancellationToken.None);
            }

            var lines = await File.ReadAllLinesAsync(samplesPath);
            Assert.True(lines.Length >= 2);
            using var firstDoc = JsonDocument.Parse(lines[0]);
            Assert.False(firstDoc.RootElement.TryGetProperty("intervalLatencyP50Ms", out _));

            using var secondDoc = JsonDocument.Parse(lines[1]);
            Assert.Equal(12.5, secondDoc.RootElement.GetProperty("intervalLatencyP50Ms").GetDouble(), precision: 2);
            Assert.Equal(45.25, secondDoc.RootElement.GetProperty("intervalLatencyP99Ms").GetDouble(), precision: 2);
            Assert.Equal(88.0, secondDoc.RootElement.GetProperty("intervalLatencyMaxMs").GetDouble(), precision: 2);
            Assert.Equal(500L, secondDoc.RootElement.GetProperty("intervalLatencySampleCount").GetInt64());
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
    public async Task LoadReporter_WritesSoakLatencyWindows_ToJsonlAndSummaryMarkdown()
    {
        var tempDir = Path.Combine(Path.GetTempPath(), $"aster-soak-latwin-{Guid.NewGuid():N}");
        Directory.CreateDirectory(tempDir);
        try
        {
            var run = new LoadRunResult
            {
                Scenario = "soak.outbox.sqlserver.rabbitmq",
                RunIndex = 1,
                Passed = true,
                ExpectedMessages = 100_000,
                UniqueReceivedMessages = 100_000,
                DuplicateMessages = 0,
                ElapsedSeconds = 1200.0,
                MessagesPerSecond = 83.3,
                Soak = new SoakSummary
                {
                    DurationSeconds = 1200.0,
                    WarmupSeconds = 60.0,
                    TargetRateMsgPerSec = 500.0,
                    SampleCount = 20,
                    BaselineRssBytes = 150_000_000L,
                    PeakRssBytes = 160_000_000L,
                    FinalRssBytes = 155_000_000L,
                    RssNetGrowthPercent = 3.33,
                    RssGrowthPercentPerHour = 1.5,
                    Gen2Delta = 1,
                    BaselineHandles = 500,
                    FinalHandles = 505,
                    PeakHandles = 510,
                    BaselineTcpConnections = 10,
                    FinalTcpConnections = 10,
                    PeakTcpConnections = 12,
                    LatencyWindows =
                    [
                        new SoakLatencyWindow(0, 0.0, 600.0, 50_000, 14.20, 40.50, 29000.00, 43000.00),
                        new SoakLatencyWindow(1, 600.0, 1200.0, 50_000, 8.10, 18.40, 42.75, 110.50),
                    ],
                },
            };

            var opts = new LoadOptions
            {
                Scenario = "soak.outbox.sqlserver.rabbitmq",
                SoakDuration = TimeSpan.FromMinutes(20),
                SoakWarmup = TimeSpan.FromMinutes(1),
                Repeat = 1,
            };

            await LoadReporter.WriteReportsAsync(tempDir, "abc1234", opts, [run], "repro");

            var jsonl = await File.ReadAllLinesAsync(Path.Combine(tempDir, "soak.outbox.sqlserver.rabbitmq.jsonl"));
            Assert.Single(jsonl);
            using (var doc = JsonDocument.Parse(jsonl[0]))
            {
                var windowsEl = doc.RootElement.GetProperty("soak").GetProperty("latencyWindows");
                Assert.Equal(2, windowsEl.GetArrayLength());
                Assert.Equal(0, windowsEl[0].GetProperty("windowIndex").GetInt32());
                Assert.Equal(29000.0, windowsEl[0].GetProperty("p99Ms").GetDouble(), precision: 2);
                Assert.Equal(1, windowsEl[1].GetProperty("windowIndex").GetInt32());
                Assert.Equal(8.1, windowsEl[1].GetProperty("p50Ms").GetDouble(), precision: 2);
                Assert.Equal(42.75, windowsEl[1].GetProperty("p99Ms").GetDouble(), precision: 2);
            }

            var md = await File.ReadAllTextAsync(Path.Combine(tempDir, "summary.md"));
            Assert.Contains("Soak Latency Windows", md, StringComparison.Ordinal);
            Assert.Contains("29000.00", md, StringComparison.Ordinal);
            Assert.Contains("42.75", md, StringComparison.Ordinal);
        }
        finally
        {
            if (Directory.Exists(tempDir))
            {
                Directory.Delete(tempDir, recursive: true);
            }
        }
    }

    private sealed class FakeTestTimeProvider(DateTimeOffset startUtc) : TimeProvider
    {
        private DateTimeOffset _utcNow = startUtc;
        private long _timestampTicks = startUtc.UtcTicks;

        public override DateTimeOffset GetUtcNow() => _utcNow;

        public override long GetTimestamp() => _timestampTicks;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public void Advance(TimeSpan delta)
        {
            _utcNow += delta;
            _timestampTicks += delta.Ticks;
        }
    }

    private sealed class OneGigahertzTestTimeProvider(DateTimeOffset startUtc) : TimeProvider
    {
        private const long FrequencyHz = 1_000_000_000L; // Linux clock_gettime(CLOCK_MONOTONIC) frequency
        private DateTimeOffset _utcNow = startUtc;
        private long _timestamp = 1_000_000_000L;

        public override DateTimeOffset GetUtcNow() => _utcNow;

        public override long GetTimestamp() => _timestamp;

        public override long TimestampFrequency => FrequencyHz;

        public void Advance(TimeSpan delta)
        {
            _utcNow += delta;
            _timestamp += checked((long)((Int128)delta.Ticks * FrequencyHz / TimeSpan.TicksPerSecond));
        }
    }
}
