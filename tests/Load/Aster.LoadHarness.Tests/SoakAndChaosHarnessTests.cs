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
        using var cts = new CancellationTokenSource(TimeSpan.FromMilliseconds(450));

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

        Assert.InRange(total, 150, 700);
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
}
