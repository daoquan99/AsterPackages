using Aster.Messaging.Transport;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Messaging.Tests.Reliability;

public sealed class TransportHealthTests
{
    private static IMessageBusState State(ReliabilityFixture fx) => fx.Host.Services.GetRequiredService<IMessageBusState>();

    [Fact]
    public async Task GetTransportHealth_BeforeStart_Unhealthy()
    {
        await using var fx = await ReliabilityFixture.StartAsync(start: false);

        Assert.Equal(new TransportHealth(TransportHealthStatus.Unhealthy, "transport-not-started"), State(fx).GetTransportHealth("scripted"));
    }

    [Fact]
    public async Task GetTransportHealth_Started_ReturnsProbeSnapshot()
    {
        await using var fx = await ReliabilityFixture.StartAsync();
        fx.Scripted.HealthBehavior = () => new TransportHealth(TransportHealthStatus.Degraded, "recovering");

        Assert.Equal(new TransportHealth(TransportHealthStatus.Degraded, "recovering"), State(fx).GetTransportHealth("SCRIPTED"));
    }

    [Fact]
    public async Task GetTransportHealth_ProbeThrows_Unhealthy_NoExceptionDetail()
    {
        await using var fx = await ReliabilityFixture.StartAsync();
        fx.Scripted.HealthBehavior = () => throw new InvalidOperationException("amqp://user:secret@host");

        Assert.Equal(new TransportHealth(TransportHealthStatus.Unhealthy, "health-probe-failed"), State(fx).GetTransportHealth("scripted"));
    }

    [Fact]
    public async Task GetTransportHealth_ProbeReturnsUndefinedStatus_Unhealthy()
    {
        await using var fx = await ReliabilityFixture.StartAsync();
        fx.Scripted.HealthBehavior = () => new TransportHealth((TransportHealthStatus)42, "weird");

        Assert.Equal(TransportHealthStatus.Unhealthy, State(fx).GetTransportHealth("scripted").Status);
    }

    [Fact]
    public async Task GetTransportHealth_NoProbe_Healthy()
    {
        await using var fx = await ReliabilityFixture.StartAsync(plainTransport: true);

        Assert.Equal(TransportHealthStatus.Healthy, State(fx).GetTransportHealth("scripted").Status);
    }

    [Fact]
    public async Task GetTransportHealth_AfterStop_Unhealthy()
    {
        await using var fx = await ReliabilityFixture.StartAsync();
        await fx.Host.StopAsync();

        Assert.Equal(new TransportHealth(TransportHealthStatus.Unhealthy, "transport-stopped"), State(fx).GetTransportHealth("scripted"));
    }

    [Theory]
    [InlineData("other")]
    [InlineData("")]
    [InlineData(" ")]
    public async Task GetTransportHealth_UnknownTransport_ArgumentException(string name)
    {
        await using var fx = await ReliabilityFixture.StartAsync();

        Assert.Throws<ArgumentException>(() => State(fx).GetTransportHealth(name));
    }
}
