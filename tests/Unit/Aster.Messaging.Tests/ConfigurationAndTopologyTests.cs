using Aster.Messaging;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Messaging.Tests;

public sealed class ConfigurationAndTopologyTests
{
    private sealed class OrderCreatedConsumer : IConsumer<OrderCreated>
    {
        public Task Consume(ConsumeContext<OrderCreated> context) => Task.CompletedTask;
    }

    private sealed class HTTPRequestV2Consumer : IConsumer<OrderCreated>
    {
        public Task Consume(ConsumeContext<OrderCreated> context) => Task.CompletedTask;
    }

    private sealed class Consumer : IConsumer<OrderCreated>
    {
        public Task Consume(ConsumeContext<OrderCreated> context) => Task.CompletedTask;
    }

    private sealed class NotAConsumer;

    private sealed class UnattributedMessageConsumer : IConsumer<UnattributedMessage>
    {
        public Task Consume(ConsumeContext<UnattributedMessage> context) => Task.CompletedTask;
    }

    private sealed class MultiContractConsumer : IConsumer<OrderCreated>, IConsumer<OrderCancelled>
    {
        public Task Consume(ConsumeContext<OrderCreated> context) => Task.CompletedTask;
        public Task Consume(ConsumeContext<OrderCancelled> context) => Task.CompletedTask;
    }

    private sealed class SecondOrderConsumer : IConsumer<OrderCreated>
    {
        public Task Consume(ConsumeContext<OrderCreated> context) => Task.CompletedTask;
    }

    [Fact]
    public void Validation_NoTransport_Throws()
    {
        var services = new ServiceCollection();
        var ex = Assert.Throws<MessagingConfigurationException>(() =>
            services.AddAsterMessaging(_ => { }));
        Assert.NotEmpty(ex.Errors);
    }

    [Fact]
    public void Validation_EmptyTransportName_Throws()
    {
        var services = new ServiceCollection();
        var ex = Assert.Throws<MessagingConfigurationException>(() =>
            services.AddAsterMessaging(b => b.AddTransport<InMemoryTransport>("   ")));
        Assert.NotEmpty(ex.Errors);
    }

    [Fact]
    public void TransportNames_DuplicateCaseInsensitive_Throws()
    {
        var services = new ServiceCollection();
        var ex = Assert.Throws<MessagingConfigurationException>(() =>
            services.AddAsterMessaging(b =>
            {
                b.AddTransport<InMemoryTransport>("Primary");
                b.AddTransport<InMemoryTransport>("primary");
                b.UseDefaultTransport("Primary");
            }));
        Assert.NotEmpty(ex.Errors);
    }

    [Fact]
    public void OneTransport_BecomesDefault()
    {
        var services = new ServiceCollection();
        services.AddAsterMessaging(b =>
        {
            b.AddTransport<InMemoryTransport>("only-one");
            b.AddConsumer<OrderCreatedConsumer>();
        });

        using var sp = services.BuildServiceProvider();
        var topology = sp.GetRequiredService<IMessagingTopology>();
        Assert.Equal("only-one", topology.DefaultTransport);
        Assert.Equal(["only-one"], topology.Transports);
        Assert.Single(topology.Endpoints);
        Assert.Equal("only-one", topology.Endpoints[0].TransportName);
    }

    [Fact]
    public void TwoTransports_NoDefault_Throws()
    {
        var services = new ServiceCollection();
        var ex = Assert.Throws<MessagingConfigurationException>(() =>
            services.AddAsterMessaging(b =>
            {
                b.AddTransport<InMemoryTransport>("t1");
                b.AddTransport<InMemoryTransport>("t2");
            }));
        Assert.NotEmpty(ex.Errors);
    }

    [Fact]
    public void TwoTransports_EndpointWithoutExplicitTransport_Throws()
    {
        var services = new ServiceCollection();
        var ex = Assert.Throws<MessagingConfigurationException>(() =>
            services.AddAsterMessaging(b =>
            {
                b.AddTransport<InMemoryTransport>("t1");
                b.AddTransport<InMemoryTransport>("t2");
                b.UseDefaultTransport("t1");
                b.AddConsumer<OrderCreatedConsumer>();
            }));
        Assert.NotEmpty(ex.Errors);
    }

    [Fact]
    public void Validation_DefaultTransportUnknown_Throws()
    {
        var services = new ServiceCollection();
        Assert.Throws<MessagingConfigurationException>(() =>
            services.AddAsterMessaging(b =>
            {
                b.AddTransport<InMemoryTransport>("t1");
                b.UseDefaultTransport("missing");
            }));
    }

    [Fact]
    public void Validation_EndpointTransportUnknown_Throws()
    {
        var services = new ServiceCollection();
        Assert.Throws<MessagingConfigurationException>(() =>
            services.AddAsterMessaging(b =>
            {
                b.AddTransport<InMemoryTransport>("t1");
                b.AddConsumer<OrderCreatedConsumer>();
                b.ConfigureEndpoint<OrderCreatedConsumer>(e => e.Transport = "missing");
            }));
    }

    [Fact]
    public void Validation_DuplicateConsumer_Throws()
    {
        var services = new ServiceCollection();
        Assert.Throws<MessagingConfigurationException>(() =>
            services.AddAsterMessaging(b =>
            {
                b.AddTransport<InMemoryTransport>("t1");
                b.AddConsumer<OrderCreatedConsumer>();
                b.AddConsumer<OrderCreatedConsumer>();
            }));
    }

    [Fact]
    public void Validation_ConfigureUnregisteredConsumer_Throws()
    {
        var services = new ServiceCollection();
        Assert.Throws<MessagingConfigurationException>(() =>
            services.AddAsterMessaging(b =>
            {
                b.AddTransport<InMemoryTransport>("t1");
                b.ConfigureEndpoint<OrderCreatedConsumer>(e => e.Name = "custom");
            }));
    }

    [Fact]
    public void Validation_ConsumerNotImplementingIConsumer_Throws()
    {
        var services = new ServiceCollection();
        Assert.Throws<MessagingConfigurationException>(() =>
            services.AddAsterMessaging(b =>
            {
                b.AddTransport<InMemoryTransport>("t1");
                b.AddConsumer<NotAConsumer>();
            }));
    }

    [Fact]
    public void Validation_ConsumerMessageMissingAttribute_Throws()
    {
        var services = new ServiceCollection();
        Assert.Throws<MessagingConfigurationException>(() =>
            services.AddAsterMessaging(b =>
            {
                b.AddTransport<InMemoryTransport>("t1");
                b.AddConsumer<UnattributedMessageConsumer>();
            }));
    }

    [Fact]
    public void Validation_AddMessageContractMissingAttribute_Throws()
    {
        var services = new ServiceCollection();
        Assert.Throws<MessagingConfigurationException>(() =>
            services.AddAsterMessaging(b =>
            {
                b.AddTransport<InMemoryTransport>("t1");
                b.AddMessageContract<UnattributedMessage>();
            }));
    }

    [Fact]
    public void Validation_DuplicateEndpointNameOnSameTransport_Throws()
    {
        var services = new ServiceCollection();
        Assert.Throws<MessagingConfigurationException>(() =>
            services.AddAsterMessaging(b =>
            {
                b.AddTransport<InMemoryTransport>("t1");
                b.AddConsumer<OrderCreatedConsumer>();
                b.AddConsumer<SecondOrderConsumer>();
                b.ConfigureEndpoint<OrderCreatedConsumer>(e => e.Name = "shared");
                b.ConfigureEndpoint<SecondOrderConsumer>(e => e.Name = "shared");
            }));
    }

    [Fact]
    public void Validation_NonPositiveLimits_Throw()
    {
        var services = new ServiceCollection();
        var ex = Assert.Throws<MessagingConfigurationException>(() =>
            services.AddAsterMessaging(b =>
            {
                b.AddTransport<InMemoryTransport>("t1");
                b.MaxMessageBodyBytes = 0;
                b.AddConsumer<OrderCreatedConsumer>();
                b.ConfigureEndpoint<OrderCreatedConsumer>(e =>
                {
                    e.PrefetchCount = 0;
                    e.ConcurrentMessageLimit = -1;
                });
            }));

        Assert.True(ex.Errors.Count >= 3);
    }

    [Fact]
    public void Validation_MultipleErrors_AllInOneException()
    {
        var services = new ServiceCollection();
        var ex = Assert.Throws<MessagingConfigurationException>(() =>
            services.AddAsterMessaging(b =>
            {
                b.MaxMessageBodyBytes = -5;
                b.AddConsumer<NotAConsumer>();
                b.ConfigureEndpoint<OrderCreatedConsumer>(e => e.Name = "x");
            }));

        // No transport + MaxMessageBodyBytes <= 0 + NotAConsumer + ConfigureEndpoint for unregistered consumer
        Assert.True(ex.Errors.Count >= 4, $"Expected at least 4 errors, got {ex.Errors.Count}: {string.Join("; ", ex.Errors)}");
    }

    [Fact]
    public void AddAsterMessaging_Twice_Throws()
    {
        var services = new ServiceCollection();
        services.AddAsterMessaging(b => b.AddTransport<InMemoryTransport>("t1"));

        Assert.Throws<InvalidOperationException>(() =>
            services.AddAsterMessaging(b => b.AddTransport<InMemoryTransport>("t2")));
    }

    [Theory]
    [InlineData(typeof(OrderCreatedConsumer), "order-created")]
    [InlineData(typeof(HTTPRequestV2Consumer), "http-request-v2")]
    [InlineData(typeof(Consumer), "consumer")]
    public void EndpointName_Conventions(Type consumerType, string expectedEndpointName)
    {
        var actual = EndpointNaming.GetDefaultEndpointName(consumerType);
        Assert.Equal(expectedEndpointName, actual);
    }

    [Fact]
    public void ConfigureEndpoint_OverridesNameAndTransport()
    {
        var services = new ServiceCollection();
        services.AddAsterMessaging(b =>
        {
            b.AddTransport<InMemoryTransport>("t1");
            b.AddTransport<InMemoryTransport>("t2");
            b.UseDefaultTransport("t1");
            b.AddConsumer<OrderCreatedConsumer>();
            b.ConfigureEndpoint<OrderCreatedConsumer>(e =>
            {
                e.Name = "custom_orders";
                e.Transport = "t2";
                e.ConcurrentMessageLimit = 4;
            });
        });

        using var sp = services.BuildServiceProvider();
        var topology = sp.GetRequiredService<IMessagingTopology>();
        var ep = Assert.Single(topology.Endpoints);
        Assert.Equal("custom_orders", ep.Name);
        Assert.Equal("t2", ep.TransportName);
        Assert.Equal(4, ep.ConcurrentMessageLimit);
    }

    [Fact]
    public void Topology_IsInspectable()
    {
        var services = new ServiceCollection();
        services.AddAsterMessaging(b =>
        {
            b.AddTransport<InMemoryTransport>("t1");
            b.AddTransport<InMemoryTransport>("t2");
            b.UseDefaultTransport("t1");
            b.AddConsumer<OrderCreatedConsumer>();
            b.ConfigureEndpoint<OrderCreatedConsumer>(e => e.Transport = "t1");
            b.AddConsumer<SecondOrderConsumer>();
            b.ConfigureEndpoint<SecondOrderConsumer>(e => e.Transport = "t2");
        });

        using var sp = services.BuildServiceProvider();
        var topology = sp.GetRequiredService<IMessagingTopology>();

        Assert.Equal("t1", topology.DefaultTransport);
        Assert.Equal(["t1", "t2"], topology.Transports);
        Assert.Equal(2, topology.Endpoints.Count);
        Assert.Equal(typeof(OrderCreatedConsumer), topology.EndpointConsumers["t1/order-created"]);
        Assert.Equal(typeof(SecondOrderConsumer), topology.EndpointConsumers["t2/second-order"]);
    }

    [Fact]
    public void Consumer_ImplementingTwoIConsumer_BindsBothContractIdsToOneEndpoint()
    {
        var services = new ServiceCollection();
        services.AddAsterMessaging(b =>
        {
            b.AddTransport<InMemoryTransport>("default");
            b.AddConsumer<MultiContractConsumer>();
        });

        using var sp = services.BuildServiceProvider();
        var topology = sp.GetRequiredService<IMessagingTopology>();
        var ep = Assert.Single(topology.Endpoints);
        Assert.Equal("multi-contract", ep.Name);
        Assert.Equal(2, ep.MessageTypes.Count);
        Assert.Contains(new MessageContractId("orders.created", 1), ep.MessageTypes);
        Assert.Contains(new MessageContractId("orders.cancelled", 1), ep.MessageTypes);
    }
}
