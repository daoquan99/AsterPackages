using System.Collections.Concurrent;
using System.Diagnostics;
using Aster.LoadHarness.Reporting;
using Aster.LoadHarness.Scenarios.Comparison;

namespace Aster.LoadHarness.Tests;

public sealed class ComparisonScenarioTests
{
    public static TheoryData<string> ComparisonScenarioIds =>
    [
        "compare.rabbitmq.e2e.aster",
        "compare.rabbitmq.e2e.masstransit",
        "compare.rabbitmq.e2e.wolverine",
        "compare.rabbitmq.mediator.aster",
        "compare.rabbitmq.mediator.masstransit",
        "compare.rabbitmq.mediator.wolverine",
    ];

    [Theory]
    [MemberData(nameof(ComparisonScenarioIds))]
    public void ComparisonScenarios_RegisteredInKnownIdsAndDiscovered(string scenarioId)
    {
        Assert.Contains(scenarioId, ParseResult.KnownScenarioIds);

        var discovered = Program.DiscoverScenarios();
        Assert.True(discovered.ContainsKey(scenarioId), $"Scenario '{scenarioId}' was not discovered by Program.DiscoverScenarios().");

        var parsed = ParseResult.Parse(["--scenario", scenarioId, "--messages", "100", "--warmup", "20"]);
        Assert.Equal(ParseOutcome.Ok, parsed.Outcome);
        Assert.NotNull(parsed.Options);
        Assert.Equal(scenarioId, parsed.Options!.Scenario);
    }

    [Fact]
    public void ComparisonPayloadHelper_C1AndC2_MatchTarget512BytesAcrossContracts()
    {
        var runId = $"m-{Guid.NewGuid():N}";

        var c1Pad = ComparisonPayloadHelper.CreateC1Padding(512, runId);
        var c1PlainBytes = ComparisonPayloadHelper.MeasureC1SerializedBytes(runId, c1Pad);
        var c1AsterBytes = ComparisonPayloadHelper.MeasureC1AsterSerializedBytes(runId, c1Pad);
        Assert.Equal(512, c1PlainBytes);
        Assert.Equal(c1PlainBytes, c1AsterBytes);

        var c2Pad = ComparisonPayloadHelper.CreateC2Padding(512, runId);
        var c2PlainBytes = ComparisonPayloadHelper.MeasureC2SerializedBytes(runId, c2Pad);
        var c2AsterBytes = ComparisonPayloadHelper.MeasureC2AsterSerializedBytes(runId, c2Pad);
        Assert.Equal(512, c2PlainBytes);
        Assert.Equal(c2PlainBytes, c2AsterBytes);
    }

    [Fact]
    public void ComparisonWorkflowTracker_ValidThreeStepOrdering_Passes()
    {
        const int count = 16;
        var correctness = new LoadCorrectnessTracker(count);
        var workflow = new ComparisonWorkflowTracker(count, correctness);

        Parallel.For(0, count, seq =>
        {
            var sent = Stopwatch.GetTimestamp();
            workflow.RecordStep1(seq);
            workflow.RecordStep2(seq);
            workflow.RecordStep3AndComplete(seq, sent);
        });

        Assert.True(correctness.AllUniqueReceivedTask.IsCompleted);
        Assert.Equal(count, correctness.UniqueReceived);
        Assert.Equal(0, correctness.DuplicateDeliveries);
        Assert.True(workflow.VerifyAllSteps(count, out var failure), failure);
        Assert.Equal(count, workflow.Step1Count);
        Assert.Equal(count, workflow.Step2Count);
        Assert.Equal(count, workflow.Step3Count);
        Assert.Equal(0, workflow.OrderViolations);
        Assert.Equal(0, workflow.InvalidPayloads);
    }

    [Fact]
    public void ComparisonWorkflowTracker_OutOfOrderOrInvalidPayload_Fails()
    {
        var correctness1 = new LoadCorrectnessTracker(2);
        var wfOutOfOrder = new ComparisonWorkflowTracker(2, correctness1);
        var sent = Stopwatch.GetTimestamp();

        // Step 2 before Step 1 for seq 0
        wfOutOfOrder.RecordStep2(0);
        wfOutOfOrder.RecordStep1(0);
        wfOutOfOrder.RecordStep3AndComplete(0, sent);
        wfOutOfOrder.RecordStep1(1);
        wfOutOfOrder.RecordStep2(1);
        wfOutOfOrder.RecordStep3AndComplete(1, sent);

        Assert.False(wfOutOfOrder.VerifyAllSteps(2, out var orderReason));
        Assert.Contains("ordering", orderReason, StringComparison.OrdinalIgnoreCase);

        var correctness2 = new LoadCorrectnessTracker(1);
        var wfInvalid = new ComparisonWorkflowTracker(1, correctness2);
        var registry = new ComparisonTrackerRegistry();
        registry.Register("r-invalid", correctness2, wfInvalid);
        registry.RecordC2Step1("r-invalid", 0, "wrong-order", 999);
        registry.RecordC2Step2("r-invalid", 0, ComparisonWorkflowConstants.ExpectedOrderId, ComparisonWorkflowConstants.ExpectedQuantity);
        registry.RecordC2Step3("r-invalid", 0, sent, ComparisonWorkflowConstants.ExpectedOrderId, ComparisonWorkflowConstants.ExpectedQuantity, reservationOk: true);

        Assert.False(wfInvalid.VerifyAllSteps(1, out var invalidReason));
        Assert.Contains("invalid", invalidReason, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task ComparisonScenarioRunner_SharedProducerLoop_PublishesAllUniqueSequences()
    {
        const int total = 200;
        var driver = new FakeComparisonDriver();

        await ComparisonScenarioRunner.RunProducerLoopAsync(
            driver,
            producers: 4,
            messageCount: total,
            runId: "run-1",
            padding: "pad",
            CancellationToken.None);

        Assert.Equal(total, driver.Published.Count);
        var distinct = driver.Published.Select(x => x.Seq).Distinct().OrderBy(x => x).ToArray();
        Assert.Equal(Enumerable.Range(0, total).Select(x => (long)x), distinct);
    }

    [Fact]
    public void ConcurrencyProbe_TracksMaxInFlightAccurately()
    {
        var probe = new ConcurrencyProbe();
        probe.Enter();
        probe.Enter();
        probe.Enter();
        Assert.Equal(3, probe.MaxInFlight);
        probe.Exit();
        probe.Exit();
        Assert.Equal(3, probe.MaxInFlight);
        probe.Enter();
        Assert.Equal(3, probe.MaxInFlight);
        probe.Exit();
        probe.Exit();

        probe.EnterSecondary();
        probe.EnterSecondary();
        Assert.Equal(2, probe.MaxSecondaryInFlight);
        probe.ExitSecondary();
        probe.ExitSecondary();
        Assert.Equal(2, probe.MaxSecondaryInFlight);

        probe.Reset();
        Assert.Equal(0, probe.MaxInFlight);
        Assert.Equal(0, probe.MaxSecondaryInFlight);
    }

    private sealed class FakeComparisonDriver : IComparisonDriver
    {
        public ConcurrentBag<(string RunId, long Seq)> Published { get; } = [];

        public string FrameworkName => "Fake";
        public string ScenarioLabel => "Fake";
        public bool IsWolverine => false;
        public bool IsMassTransit => false;
        public int SerializedBodyBytes => 512;

        public Task StartAsync(
            LoadOptions options,
            string rabbitMqUri,
            ComparisonTopologySpec topology,
            ComparisonTrackerRegistry registry,
            ConcurrencyProbe concurrencyProbe,
            CancellationToken cancellationToken) => Task.CompletedTask;

        public Task PublishAsync(string runId, long seq, string padding, CancellationToken cancellationToken)
        {
            Published.Add((runId, seq));
            return Task.CompletedTask;
        }

        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}
