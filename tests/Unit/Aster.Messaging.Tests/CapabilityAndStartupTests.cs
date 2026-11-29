using Aster.Messaging;
using Aster.Messaging.Transport;
using Microsoft.Extensions.Hosting;

namespace Aster.Messaging.Tests;

public sealed class CapabilityAndStartupTests
{
    private sealed class SimpleConsumer : IConsumer<OrderCreated>
    {
        public Task Consume(ConsumeContext<OrderCreated> context) => Task.CompletedTask;
    }

    [Fact]
    public async Task Start_DurableOnNonDurableTransport_ThrowsAndStopsTransportOnce()
    {
        FakeTransport? transport = null;

        using var host = HostFactory.CreateHost(b =>
        {
            b.AddTransport<FakeTransport>("default", t =>
            {
                t.MutableCapabilities = new TransportCapabilities { Durable = false, ConcurrentConsumers = true };
                transport = t;
            });
            b.AddConsumer<SimpleConsumer>();
            b.ConfigureEndpoint<SimpleConsumer>(e => e.Durable = true);
        });

        await Assert.ThrowsAsync<UnsupportedTransportCapabilityException>(() => host.StartAsync());

        Assert.NotNull(transport);
        Assert.Equal(1, transport.StopCount);
        Assert.Equal(0, transport.ConsumerStartCount);
    }

    [Fact]
    public async Task Start_PrefetchOnNonPrefetchTransport_Throws()
    {
        FakeTransport? transport = null;

        using var host = HostFactory.CreateHost(b =>
        {
            b.AddTransport<FakeTransport>("default", t =>
            {
                t.MutableCapabilities = new TransportCapabilities { Prefetch = false };
                transport = t;
            });
            b.AddConsumer<SimpleConsumer>();
            b.ConfigureEndpoint<SimpleConsumer>(e => e.PrefetchCount = 10);
        });

        await Assert.ThrowsAsync<UnsupportedTransportCapabilityException>(() => host.StartAsync());

        Assert.NotNull(transport);
        Assert.Equal(1, transport.StopCount);
        Assert.Equal(0, transport.ConsumerStartCount);
    }

    [Fact]
    public async Task Start_ConcurrencyAboveOneOnNonConcurrentTransport_Throws()
    {
        FakeTransport? transport = null;

        using var host = HostFactory.CreateHost(b =>
        {
            b.AddTransport<FakeTransport>("default", t =>
            {
                t.MutableCapabilities = new TransportCapabilities { ConcurrentConsumers = false };
                transport = t;
            });
            b.AddConsumer<SimpleConsumer>();
            b.ConfigureEndpoint<SimpleConsumer>(e => e.ConcurrentMessageLimit = 2);
        });

        await Assert.ThrowsAsync<UnsupportedTransportCapabilityException>(() => host.StartAsync());

        Assert.NotNull(transport);
        Assert.Equal(1, transport.StopCount);
        Assert.Equal(0, transport.ConsumerStartCount);
    }

    [Fact]
    public async Task Start_ConcurrencyOne_OnNonConcurrentTransport_Allowed()
    {
        FakeTransport? transport = null;

        using var host = HostFactory.CreateHost(b =>
        {
            b.AddTransport<FakeTransport>("default", t =>
            {
                t.MutableCapabilities = new TransportCapabilities { ConcurrentConsumers = false };
                transport = t;
            });
            b.AddConsumer<SimpleConsumer>();
            b.ConfigureEndpoint<SimpleConsumer>(e => e.ConcurrentMessageLimit = 1);
        });

        await host.StartAsync();

        Assert.NotNull(transport);
        Assert.Equal(1, transport.ConsumerStartCount);

        await host.StopAsync();
    }

    [Fact]
    public async Task Start_BodyLimitAboveTransportMaxPayload_Throws()
    {
        FakeTransport? transport = null;

        using var host = HostFactory.CreateHost(b =>
        {
            b.MaxMessageBodyBytes = 2048;
            b.AddTransport<FakeTransport>("default", t =>
            {
                t.MutableCapabilities = new TransportCapabilities { MaxPayloadBytes = 1024 };
                transport = t;
            });
        });

        await Assert.ThrowsAsync<UnsupportedTransportCapabilityException>(() => host.StartAsync());

        Assert.NotNull(transport);
        Assert.Equal(1, transport.StopCount);
    }
}
