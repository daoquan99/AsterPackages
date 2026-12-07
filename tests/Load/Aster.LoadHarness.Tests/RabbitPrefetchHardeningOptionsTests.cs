using Aster.LoadHarness;
using Aster.LoadHarness.Reporting;
using Aster.Messaging.Transport.RabbitMQ;

namespace Aster.LoadHarness.Tests;

public sealed class RabbitPrefetchHardeningOptionsTests
{
    [Fact]
    public void Parse_Defaults_UseExplicitPrefetch64AndDefaultTransportLimits()
    {
        var result = ParseResult.Parse(["--scenario", "rabbitmq.e2e"]);

        Assert.Equal(ParseOutcome.Ok, result.Outcome);
        Assert.NotNull(result.Options);
        Assert.False(result.Options!.RabbitAutoPrefetch);
        Assert.False(result.Options.PrefetchSpecified);
        Assert.Equal(64, result.Options.Prefetch);
        Assert.Equal(1024, result.Options.ResolveRabbitPrefetch(1024));
        Assert.Null(result.Options.RabbitPrefetchBudgetBytes);
        Assert.Null(result.Options.RabbitMaxMessageBytes);
    }

    [Fact]
    public void Parse_PrefetchAuto_SetsRabbitAutoPrefetchAndPrefetchSpecified()
    {
        var result = ParseResult.Parse(["--scenario", "rabbitmq.e2e", "--prefetch", "auto"]);

        Assert.Equal(ParseOutcome.Ok, result.Outcome);
        Assert.NotNull(result.Options);
        Assert.True(result.Options!.RabbitAutoPrefetch);
        Assert.True(result.Options.PrefetchSpecified);
        Assert.Null(result.Options.ResolveRabbitPrefetch(1024));
    }

    [Fact]
    public void Parse_PrefetchNumeric64_SetsPrefetchSpecifiedAndClearsRabbitAutoPrefetch()
    {
        var result = ParseResult.Parse(["--scenario", "soak.rabbitmq.e2e", "--prefetch", "64"]);

        Assert.Equal(ParseOutcome.Ok, result.Outcome);
        Assert.NotNull(result.Options);
        Assert.False(result.Options!.RabbitAutoPrefetch);
        Assert.True(result.Options.PrefetchSpecified);
        Assert.Equal(64, result.Options.Prefetch);
        Assert.Equal(64, result.Options.ResolveRabbitPrefetch(1024));
    }

    [Fact]
    public void Parse_PrefetchOverrideOrder_LastFlagWins()
    {
        var numericAfterAuto = ParseResult.Parse(["--scenario", "rabbitmq.e2e", "--prefetch", "auto", "--prefetch", "128"]);
        Assert.Equal(ParseOutcome.Ok, numericAfterAuto.Outcome);
        Assert.False(numericAfterAuto.Options!.RabbitAutoPrefetch);
        Assert.True(numericAfterAuto.Options.PrefetchSpecified);
        Assert.Equal(128, numericAfterAuto.Options.Prefetch);
        Assert.Equal(128, numericAfterAuto.Options.ResolveRabbitPrefetch(1024));

        var autoAfterNumeric = ParseResult.Parse(["--scenario", "soak.rabbitmq.e2e", "--prefetch", "128", "--prefetch", "auto"]);
        Assert.Equal(ParseOutcome.Ok, autoAfterNumeric.Outcome);
        Assert.True(autoAfterNumeric.Options!.RabbitAutoPrefetch);
        Assert.True(autoAfterNumeric.Options.PrefetchSpecified);
        Assert.Null(autoAfterNumeric.Options.ResolveRabbitPrefetch(1024));
    }

    [Theory]
    [InlineData("none", 0L)]
    [InlineData("unlimited", 0L)]
    [InlineData("268435456", 268435456L)]
    [InlineData("1048576", 1048576L)]
    public void Parse_RabbitPrefetchBudgetBytes_ValidValues_Succeeds(string raw, long expected)
    {
        var result = ParseResult.Parse(["--scenario", "rabbitmq.e2e", "--rabbit-prefetch-budget-bytes", raw]);

        Assert.Equal(ParseOutcome.Ok, result.Outcome);
        Assert.NotNull(result.Options);
        Assert.Equal(expected, result.Options!.RabbitPrefetchBudgetBytes);
    }

    [Theory]
    [InlineData("262144", 262144)]
    [InlineData("16777216", 16777216)]
    public void Parse_RabbitMaxMessageBytes_ValidValues_Succeeds(string raw, int expected)
    {
        var result = ParseResult.Parse(["--scenario", "rabbitmq.e2e", "--rabbit-max-message-bytes", raw]);

        Assert.Equal(ParseOutcome.Ok, result.Outcome);
        Assert.NotNull(result.Options);
        Assert.Equal(expected, result.Options!.RabbitMaxMessageBytes);
    }

    [Theory]
    [InlineData("--prefetch", "0")]
    [InlineData("--prefetch", "65536")]
    [InlineData("--rabbit-prefetch-budget-bytes", "0")]
    [InlineData("--rabbit-prefetch-budget-bytes", "-1")]
    [InlineData("--rabbit-prefetch-budget-bytes", "abc")]
    [InlineData("--rabbit-max-message-bytes", "0")]
    [InlineData("--rabbit-max-message-bytes", "-5")]
    public async Task Cli_InvalidRabbitPrefetchOptions_Exit2(string flag, string invalidValue)
    {
        using var output = new StringWriter();
        using var error = new StringWriter();

        var exitCode = await Program.RunAsync(
            ["--scenario", "rabbitmq.e2e", flag, invalidValue],
            output,
            error);

        Assert.Equal(2, exitCode);
        Assert.Contains(flag, error.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task Cli_Help_DocumentsRabbitPrefetchBudgetAndMaxMessageBytes()
    {
        using var output = new StringWriter();
        using var error = new StringWriter();

        var exitCode = await Program.RunAsync(["--help"], output, error);

        Assert.Equal(0, exitCode);
        var help = output.ToString();
        Assert.Contains("--prefetch <1..65535|auto>", help, StringComparison.Ordinal);
        Assert.Contains("--rabbit-prefetch-budget-bytes", help, StringComparison.Ordinal);
        Assert.Contains("--rabbit-max-message-bytes", help, StringComparison.Ordinal);
    }

    [Fact]
    public void ApplyRabbitMqOptions_AppliesAllRabbitHardeningOptions()
    {
        var parseNumeric = ParseResult.Parse([
            "--scenario", "soak.rabbitmq.e2e",
            "--rabbit-separate-connections", "false",
            "--rabbit-publisher-channels", "32",
            "--rabbit-prefetch-budget-bytes", "1048576",
            "--rabbit-max-message-bytes", "262144",
        ]);
        Assert.Equal(ParseOutcome.Ok, parseNumeric.Outcome);

        var t1 = new RabbitMqTransport();
        LoadCapabilities.ApplyRabbitMqOptions(t1, parseNumeric.Options!);
        Assert.False(t1.SeparateConsumerConnection);
        Assert.Equal(32, t1.PublisherChannelCount);
        Assert.Equal(1_048_576L, t1.ConsumerPrefetchMemoryBudgetBytes);
        Assert.Equal(262_144, t1.MaxMessageBytes);

        var parseUnlimited = ParseResult.Parse([
            "--scenario", "chaos.outbox.sqlserver.rabbitmq",
            "--rabbit-prefetch-budget-bytes", "none",
        ]);
        Assert.Equal(ParseOutcome.Ok, parseUnlimited.Outcome);

        var t2 = new RabbitMqTransport();
        LoadCapabilities.ApplyRabbitMqOptions(t2, parseUnlimited.Options!);
        Assert.Null(t2.ConsumerPrefetchMemoryBudgetBytes);
    }

    [Theory]
    [InlineData("soak.rabbitmq.e2e", "prefetch=1024")]
    [InlineData("soak.outbox.sqlserver.rabbitmq", "prefetch=1024")]
    [InlineData("chaos.rabbitmq.e2e", "prefetch=256")]
    [InlineData("chaos.outbox.sqlserver.rabbitmq", "prefetch=256")]
    [InlineData("chaos.outbox.postgresql.rabbitmq", "prefetch=256")]
    [InlineData("rabbitmq.e2e", "prefetch=auto")]
    [InlineData("redis.e2e", "prefetch=64")]
    public void LoadReporter_BuildSummaryMarkdown_UsesEffectiveScenarioPrefetchWhenUnspecified(string scenario, string expectedKnob)
    {
        var options = ParseResult.Parse(["--scenario", scenario]).Options!;
        var md = LoadReporter.BuildSummaryMarkdown(
            "abc1234",
            options,
            [new LoadRunResult { Scenario = scenario, RunIndex = 1, Passed = true, ExpectedMessages = 10, UniqueReceivedMessages = 10 }],
            "repro");

        Assert.Contains(expectedKnob, md, StringComparison.Ordinal);
    }

    [Fact]
    public void LoadReporter_BuildSummaryMarkdown_UsesExplicitPrefetchForRabbitMqE2E_WhenSpecified()
    {
        var numeric = ParseResult.Parse(["--scenario", "rabbitmq.e2e", "--prefetch", "64"]).Options!;
        var numericMd = LoadReporter.BuildSummaryMarkdown(
            "abc1234",
            numeric,
            [new LoadRunResult { Scenario = "rabbitmq.e2e", RunIndex = 1, Passed = true, ExpectedMessages = 10, UniqueReceivedMessages = 10 }],
            "repro");
        Assert.Contains("prefetch=64", numericMd, StringComparison.Ordinal);

        var auto = ParseResult.Parse(["--scenario", "rabbitmq.e2e", "--prefetch", "auto"]).Options!;
        var autoMd = LoadReporter.BuildSummaryMarkdown(
            "abc1234",
            auto,
            [new LoadRunResult { Scenario = "rabbitmq.e2e", RunIndex = 1, Passed = true, ExpectedMessages = 10, UniqueReceivedMessages = 10 }],
            "repro");
        Assert.Contains("prefetch=auto", autoMd, StringComparison.Ordinal);
    }

    [Fact]
    public void RabbitMqE2EScenario_ResolveEndpointPrefetch_UsesLibraryDefaultWhenOmitted()
    {
        var omitted = ParseResult.Parse(["--scenario", "rabbitmq.e2e"]).Options!;
        Assert.Null(Aster.LoadHarness.Scenarios.RabbitMq.RabbitMqE2EScenario.ResolveEndpointPrefetch(omitted));

        var auto = ParseResult.Parse(["--scenario", "rabbitmq.e2e", "--prefetch", "auto"]).Options!;
        Assert.Null(Aster.LoadHarness.Scenarios.RabbitMq.RabbitMqE2EScenario.ResolveEndpointPrefetch(auto));

        var numeric = ParseResult.Parse(["--scenario", "rabbitmq.e2e", "--prefetch", "64"]).Options!;
        Assert.Equal(64, Aster.LoadHarness.Scenarios.RabbitMq.RabbitMqE2EScenario.ResolveEndpointPrefetch(numeric));

        var custom = ParseResult.Parse(["--scenario", "rabbitmq.e2e", "--prefetch", "256"]).Options!;
        Assert.Equal(256, Aster.LoadHarness.Scenarios.RabbitMq.RabbitMqE2EScenario.ResolveEndpointPrefetch(custom));
    }
}
