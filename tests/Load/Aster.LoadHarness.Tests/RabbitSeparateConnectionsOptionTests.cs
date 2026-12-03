using Aster.LoadHarness;

namespace Aster.LoadHarness.Tests;

public sealed class RabbitSeparateConnectionsOptionTests
{
    [Fact]
    public void Parse_Default_LeavesRabbitSeparateConnectionsNull()
    {
        var result = ParseResult.Parse(["--scenario", "rabbitmq.e2e"]);

        Assert.Equal(ParseOutcome.Ok, result.Outcome);
        Assert.NotNull(result.Options);
        Assert.Null(result.Options!.RabbitSeparateConnections);
    }

    [Theory]
    [InlineData("true", true)]
    [InlineData("false", false)]
    [InlineData("True", true)]
    [InlineData("False", false)]
    public void Parse_RabbitSeparateConnections_ValidBoolean_Succeeds(string raw, bool expected)
    {
        var result = ParseResult.Parse(["--scenario", "rabbitmq.e2e", "--rabbit-separate-connections", raw]);

        Assert.Equal(ParseOutcome.Ok, result.Outcome);
        Assert.NotNull(result.Options);
        Assert.Equal(expected, result.Options!.RabbitSeparateConnections);
    }

    [Theory]
    [InlineData("yes")]
    [InlineData("1")]
    [InlineData("invalid")]
    public async Task Cli_InvalidRabbitSeparateConnections_Exits2(string invalidValue)
    {
        using var output = new StringWriter();
        using var error = new StringWriter();

        var exitCode = await Program.RunAsync(
            ["--scenario", "rabbitmq.e2e", "--rabbit-separate-connections", invalidValue],
            output,
            error);

        Assert.Equal(2, exitCode);
        Assert.Contains("--rabbit-separate-connections", error.ToString(), StringComparison.Ordinal);
    }
}
