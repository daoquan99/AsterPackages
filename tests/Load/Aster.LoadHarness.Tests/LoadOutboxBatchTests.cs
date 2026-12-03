namespace Aster.LoadHarness.Tests;

public sealed class LoadOutboxBatchTests
{
    [Theory]
    [InlineData("outbox.sqlserver.enqueue-batch")]
    [InlineData("outbox.postgresql.enqueue-batch")]
    [InlineData("outbox.mongodb.enqueue-batch")]
    public void EnqueueBatchScenarios_AreRegisteredAndDiscovered(string scenarioId)
    {
        Assert.Contains(scenarioId, ParseResult.KnownScenarioIds);

        var discovered = Program.DiscoverScenarios();
        Assert.True(discovered.ContainsKey(scenarioId), $"Scenario '{scenarioId}' was not discovered.");
    }

    [Fact]
    public void BatchSizeCliOption_ValidatesBounds()
    {
        var ok = ParseResult.Parse(["--scenario", "outbox.sqlserver.enqueue-batch", "--batch-size", "250"]);
        Assert.Equal(ParseOutcome.Ok, ok.Outcome);
        Assert.Equal(250, ok.Options!.BatchSize);

        var tooLow = ParseResult.Parse(["--scenario", "outbox.sqlserver.enqueue-batch", "--batch-size", "0"]);
        Assert.Equal(ParseOutcome.InvalidArgs, tooLow.Outcome);

        var tooHigh = ParseResult.Parse(["--scenario", "outbox.sqlserver.enqueue-batch", "--batch-size", "1001"]);
        Assert.Equal(ParseOutcome.InvalidArgs, tooHigh.Outcome);
    }

    [Theory]
    [InlineData(1000, 100, 10, 100)]
    [InlineData(250, 100, 3, 50)]
    [InlineData(10, 100, 1, 10)]
    [InlineData(1, 1, 1, 1)]
    public void BatchPlan_ComputesExactTransactionCountAndTrailingSize(
        long totalMessages,
        int batchSize,
        long expectedBatches,
        int expectedLastBatchSize)
    {
        var batchCount = OutboxEnqueueBatchHelper.CountBatches(totalMessages, batchSize);
        Assert.Equal(expectedBatches, batchCount);

        long seenMessages = 0;
        var lastCount = 0;
        for (long b = 0; b < batchCount; b++)
        {
            var (startSeq, count) = OutboxEnqueueBatchHelper.GetBatchSlice(b, totalMessages, batchSize);
            Assert.Equal(seenMessages, startSeq);
            seenMessages += count;
            lastCount = count;
        }

        Assert.Equal(totalMessages, seenMessages);
        Assert.Equal(expectedLastBatchSize, lastCount);
    }
}
