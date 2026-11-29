using System.Text;
using Aster.Messaging;
using Aster.Messaging.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Aster.Messaging.Tests;

public sealed class CapabilityAndStartupTests
{
    private sealed class SimpleConsumer : IConsumer<OrderCreated>
    {
        public Task Consume(ConsumeContext<OrderCreated> context) => Task.CompletedTask;
    }

    private sealed class PublishingOnConsumeConsumer(TaskCompletionSource<Exception?> resultTcs) : IConsumer<OrderCreated>
    {
        public async Task Consume(ConsumeContext<OrderCreated> context)
        {
            try
            {
                await context.PublishEndpoint.Publish(new AuditLogged("from-eager-start"));
                resultTcs.TrySetResult(null);
            }
            catch (Exception ex)
            {
                resultTcs.TrySetResult(ex);
                throw;
            }
        }
    }

    private sealed class EagerDispatchTransport : IMessageTransport
    {
        private readonly FakeTransport _inner = new();
        public List<MessageEnvelope> PublishedEnvelopes => _inner.PublishedEnvelopes;
        public Task? EagerDispatchTask { get; private set; }

        public ITransportCapabilities Capabilities => _inner.Capabilities;
        public ITransportPublisher Publisher => _inner.Publisher;
        public IEndpointProvisioner Provisioner => _inner.Provisioner;

        public Task Start(string transportName, CancellationToken cancellationToken = default) =>
            _inner.Start(transportName, cancellationToken);

        public Task Stop(CancellationToken cancellationToken = default) =>
            _inner.Stop(cancellationToken);

        public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler) =>
            new EagerConsumer(this, endpoint, handler);

        public ValueTask DisposeAsync() => _inner.DisposeAsync();

        private sealed class EagerConsumer(
            EagerDispatchTransport owner,
            EndpointDefinition endpoint,
            TransportMessageHandler handler) : ITransportConsumer
        {
            public EndpointDefinition Endpoint => endpoint;

            public Task Start(CancellationToken cancellationToken = default)
            {
                var env = new MessageEnvelope(
                    MessageId: "eager-1",
                    MessageType: "orders.created",
                    SchemaVersion: 1,
                    ContentType: "application/json",
                    CreatedAtUtc: DateTimeOffset.UtcNow,
                    CorrelationId: null,
                    CausationId: null,
                    TraceParent: null,
                    TenantId: null,
                    PartitionKey: null,
                    Headers: new Dictionary<string, string>(StringComparer.Ordinal),
                    Body: Encoding.UTF8.GetBytes("{\"orderId\":\"eager\",\"amount\":1}"));
                var msg = new TransportMessage(env, endpoint.TransportName, endpoint.Name, 1);

                // Dispatch immediately inside consumer.Start() before MessagingRuntime transitions to Started.
                owner.EagerDispatchTask = Task.Run(() => handler(msg, CancellationToken.None), CancellationToken.None);
                return Task.CompletedTask;
            }

            public Task Stop(CancellationToken cancellationToken = default) => Task.CompletedTask;

            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }
    }

    private sealed class DisposeTrackingTransport : IMessageTransport
    {
        private readonly FakeTransport _inner = new();
        private int _disposeCount;

        public int DisposeCount => Volatile.Read(ref _disposeCount);
        public ITransportCapabilities Capabilities => _inner.Capabilities;
        public ITransportPublisher Publisher => _inner.Publisher;
        public IEndpointProvisioner Provisioner => _inner.Provisioner;

        public Task Start(string transportName, CancellationToken cancellationToken = default) =>
            _inner.Start(transportName, cancellationToken);

        public Task Stop(CancellationToken cancellationToken = default) =>
            _inner.Stop(cancellationToken);

        public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler) =>
            _inner.CreateConsumer(endpoint, handler);

        public ValueTask DisposeAsync()
        {
            Interlocked.Increment(ref _disposeCount);
            return ValueTask.CompletedTask;
        }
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

        await host.StopAsync();
        Assert.Equal(1, transport.StopCount);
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

        await host.StopAsync();
        Assert.Equal(1, transport.StopCount);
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

        await host.StopAsync();
        Assert.Equal(1, transport.StopCount);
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

        await host.StopAsync();
        Assert.Equal(1, transport.StopCount);
    }

    [Fact]
    public async Task Start_SecondTransportFailsCapability_StopsBothTransportsOnce()
    {
        FakeTransport? t1 = null;
        FakeTransport? t2 = null;

        using var host = HostFactory.CreateHost(b =>
        {
            b.AddTransport<FakeTransport>("t1", t =>
            {
                t.MutableCapabilities = new TransportCapabilities { Durable = true, ConcurrentConsumers = true };
                t1 = t;
            });
            b.AddTransport<FakeTransport>("t2", t =>
            {
                t.MutableCapabilities = new TransportCapabilities { Durable = false, ConcurrentConsumers = true };
                t2 = t;
            });
            b.UseDefaultTransport("t1");
            b.AddConsumer<SimpleConsumer>();
            b.ConfigureEndpoint<SimpleConsumer>(e =>
            {
                e.Transport = "t2";
                e.Durable = true;
            });
        });

        await Assert.ThrowsAsync<UnsupportedTransportCapabilityException>(() => host.StartAsync());

        Assert.NotNull(t1);
        Assert.NotNull(t2);
        Assert.Equal(1, t1.StopCount);
        Assert.Equal(1, t2.StopCount);
        Assert.Equal(0, t1.ConsumerStartCount);
        Assert.Equal(0, t2.ConsumerStartCount);

        await host.StopAsync();
        Assert.Equal(1, t1.StopCount);
        Assert.Equal(1, t2.StopCount);
    }

    [Fact]
    public async Task Start_TransportConfigureCallbackThrows_DisposesCreatedTransportOnce()
    {
        DisposeTrackingTransport? created = null;

        var host = HostFactory.CreateHost(b =>
        {
            b.AddTransport<DisposeTrackingTransport>("default", t =>
            {
                created = t;
                throw new InvalidOperationException("configure-failed");
            });
        });

        await Assert.ThrowsAsync<InvalidOperationException>(() => host.StartAsync());

        host.Dispose();

        Assert.NotNull(created);
        Assert.Equal(1, created.DisposeCount);
    }

    [Fact]
    public async Task Start_ConsumerDispatchesImmediatelyInStart_WaitsUntilRuntimeStarted()
    {
        EagerDispatchTransport? transport = null;
        var publishResult = TestAsync.NewTcs<Exception?>();

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<EagerDispatchTransport>("default", t => transport = t);
                b.AddConsumer<PublishingOnConsumeConsumer>();
            },
            s => s.AddSingleton(publishResult));

        await host.StartAsync();

        var err = await publishResult.Task.WaitAsync(TestAsync.SafetyTimeout);
        Assert.Null(err);
        Assert.NotNull(transport?.EagerDispatchTask);
        await transport.EagerDispatchTask.WaitAsync(TestAsync.SafetyTimeout);
        Assert.Single(transport.PublishedEnvelopes);

        await host.StopAsync();
    }
}
