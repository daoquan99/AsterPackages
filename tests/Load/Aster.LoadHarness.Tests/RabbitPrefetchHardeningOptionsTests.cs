using Aster.LoadHarness;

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
        Assert.Equal(64, result.Options.Prefetch);
        Assert.Null(result.Options.RabbitPrefetchBudgetBytes);
        Assert.Null(result.Options.RabbitMaxMessageBytes);
    }

    [Fact]
    public void Parse_PrefetchAuto_SetsRabbitAutoPrefetch()
    {
        var result = ParseResult.Parse(["--scenario", "rabbitmq.e2e", "--prefetch", "auto"]);

        Assert.Equal(ParseOutcome.Ok, result.Outcome);
        Assert.NotNull(result.Options);
        Assert.True(result.Options!.RabbitAutoPrefetch);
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
}
