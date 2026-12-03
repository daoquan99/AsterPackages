using Aster.LoadHarness;

namespace Aster.LoadHarness.Tests;

public sealed class RabbitPublisherChannelsOptionTests
{
    [Fact]
    public void Parse_Default_LeavesRabbitPublisherChannelsNull()
    {
        var result = ParseResult.Parse(["--scenario", "rabbitmq.e2e"]);

        Assert.Equal(ParseOutcome.Ok, result.Outcome);
        Assert.NotNull(result.Options);
        Assert.Null(result.Options!.RabbitPublisherChannels);
    }

    [Theory]
    [InlineData("1", 1)]
    [InlineData("16", 16)]
    [InlineData("64", 64)]
    [InlineData("128", 128)]
    public void Parse_RabbitPublisherChannels_ValidRange_Succeeds(string raw, int expected)
    {
        var result = ParseResult.Parse(["--scenario", "rabbitmq.e2e", "--rabbit-publisher-channels", raw]);

        Assert.Equal(ParseOutcome.Ok, result.Outcome);
        Assert.NotNull(result.Options);
        Assert.Equal(expected, result.Options!.RabbitPublisherChannels);
    }

    [Theory]
    [InlineData("0")]
    [InlineData("-1")]
    [InlineData("129")]
    [InlineData("abc")]
    public async Task Cli_InvalidRabbitPublisherChannels_Exits2(string invalidValue)
    {
        using var output = new StringWriter();
        using var error = new StringWriter();

        var exitCode = await Program.RunAsync(
            ["--scenario", "rabbitmq.e2e", "--rabbit-publisher-channels", invalidValue],
            output,
            error);

        Assert.Equal(2, exitCode);
        Assert.Contains("--rabbit-publisher-channels", error.ToString(), StringComparison.Ordinal);
    }

    [Fact]
    public async Task Cli_Help_DocumentsRabbitPublisherChannels()
    {
        using var output = new StringWriter();
        using var error = new StringWriter();

        var exitCode = await Program.RunAsync(["--help"], output, error);

        Assert.Equal(0, exitCode);
        Assert.Contains("--rabbit-publisher-channels <1..128>", output.ToString(), StringComparison.Ordinal);
    }
}
