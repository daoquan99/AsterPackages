using System.Text;
using Aster.Messaging;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Aster.Messaging.Tests;

public sealed class PublishAndSendTests
{
    private sealed class OrderConsumer : IConsumer<OrderCreated>
    {
        public Task Consume(ConsumeContext<OrderCreated> context) => Task.CompletedTask;
    }

    [Fact]
    public async Task Publish_BeforeStart_ThrowsInvalidOperation()
    {
        using var host = HostFactory.CreateHost(b =>
            b.AddTransport<InMemoryTransport>("default"));

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            publisher.Publish(new OrderCreated("1", 10m)));
    }

    [Fact]
    public async Task Publish_AfterStop_ThrowsInvalidOperation()
    {
        using var host = HostFactory.CreateHost(b =>
            b.AddTransport<InMemoryTransport>("default"));

        await host.StartAsync();
        await host.StopAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            publisher.Publish(new OrderCreated("1", 10m)));
    }

    [Fact]
    public async Task Publish_TypeWithoutAttribute_ThrowsArgumentException()
    {
        using var host = HostFactory.CreateHost(b =>
            b.AddTransport<InMemoryTransport>("default"));

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await Assert.ThrowsAsync<ArgumentException>(() =>
            publisher.Publish(new UnattributedMessage("x")));

        await host.StopAsync();
    }

    [Fact]
    public async Task Publish_SameContractIdDifferentClrType_ThrowsArgumentException()
    {
        using var host = HostFactory.CreateHost(b =>
        {
            b.AddTransport<InMemoryTransport>("default");
            b.AddMessageContract<OrderCreated>();
        });

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await Assert.ThrowsAsync<ArgumentException>(() =>
            publisher.Publish(new DuplicateOrderCreated("dup")));

        await host.StopAsync();
    }

    [Fact]
    public async Task Publish_BodyOverLimit_ThrowsBeforeTransport()
    {
        FakeTransport? transport = null;
        var serializer = new SystemTextJsonMessageSerializer();
        var exactMessage = new OrderCreated("12345", 10m);
        var exactBytes = serializer.Serialize(exactMessage, typeof(OrderCreated)).Length;

        using var host = HostFactory.CreateHost(b =>
        {
            b.MaxMessageBodyBytes = exactBytes;
            b.AddTransport<FakeTransport>("default", t => transport = t);
        });

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();

        // Exact limit succeeds.
        await publisher.Publish(exactMessage);
        Assert.Single(transport!.PublishedEnvelopes);

        // Over limit throws before reaching transport.
        var overLimitMessage = new OrderCreated("123456", 10m);
        await Assert.ThrowsAsync<ArgumentException>(() => publisher.Publish(overLimitMessage));
        Assert.Single(transport.PublishedEnvelopes);

        await host.StopAsync();
    }

    [Fact]
    public async Task Send_Unroutable_ThrowsUnroutable()
    {
        using var host = HostFactory.CreateHost(b =>
            b.AddTransport<InMemoryTransport>("default"));

        await host.StartAsync();

        var provider = host.Services.GetRequiredService<ISendEndpointProvider>();
        var endpoint = await provider.GetSendEndpoint(new EndpointAddress("missing-endpoint"));

        await Assert.ThrowsAsync<UnroutableMessageException>(() =>
            endpoint.Send(new OrderCreated("1", 1m)));

        await host.StopAsync();
    }

    [Fact]
    public async Task Publish_NoSubscribers_Completes()
    {
        using var host = HostFactory.CreateHost(b =>
            b.AddTransport<InMemoryTransport>("default"));

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await publisher.Publish(new OrderCreated("no-sub", 1m));

        await host.StopAsync();
    }

    [Fact]
    public async Task Publish_ConfirmedFalse_ThrowsMessagingException()
    {
        using var host = HostFactory.CreateHost(b =>
            b.AddTransport<FakeTransport>("default", t => t.ConfirmPublishes = false));

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await Assert.ThrowsAsync<MessagingException>(() =>
            publisher.Publish(new OrderCreated("unconfirmed", 1m)));

        await host.StopAsync();
    }

    [Fact]
    public void GetPublishEndpoint_UnknownTransport_ThrowsArgumentException()
    {
        using var host = HostFactory.CreateHost(b =>
            b.AddTransport<InMemoryTransport>("default"));

        var busProvider = host.Services.GetRequiredService<IMessageBusProvider>();
        Assert.Throws<ArgumentException>(() => busProvider.GetPublishEndpoint("unknown"));
        Assert.Throws<ArgumentException>(() => busProvider.GetSendEndpointProvider("unknown"));
    }

    [Fact]
    public async Task MultiTransport_SendAndPublish_RouteIndependently()
    {
        InMemoryTransport? t1 = null;
        InMemoryTransport? t2 = null;

        using var host = HostFactory.CreateHost(b =>
        {
            b.AddTransport<InMemoryTransport>("t1", t => t1 = t);
            b.AddTransport<InMemoryTransport>("t2", t => t2 = t);
            b.UseDefaultTransport("t1");
            b.AddConsumer<OrderConsumer>();
            b.ConfigureEndpoint<OrderConsumer>(e => e.Transport = "t2");
        });

        await host.StartAsync();

        var bus = host.Services.GetRequiredService<IMessageBusProvider>();
        var t1Sender = await bus.GetSendEndpointProvider("t1").GetSendEndpoint(new EndpointAddress("order"));
        await Assert.ThrowsAsync<UnroutableMessageException>(() => t1Sender.Send(new OrderCreated("1", 1m)));

        var t2Sender = await bus.GetSendEndpointProvider("t2").GetSendEndpoint(new EndpointAddress("order"));
        await t2Sender.Send(new OrderCreated("2", 2m));

        Assert.NotNull(t1);
        Assert.NotNull(t2);

        await host.StopAsync();
    }
}
