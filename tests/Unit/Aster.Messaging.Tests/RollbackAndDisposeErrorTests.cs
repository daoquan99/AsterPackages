using System.Text;
using Aster.Messaging;
using Aster.Messaging.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace Aster.Messaging.Tests;

public sealed class RollbackAndDisposeErrorTests
{
    private sealed class OrderConsumeGate
    {
        public TaskCompletionSource Invoked { get; } = TestAsync.NewTcs();
    }

    private sealed class RecordingOrderConsumer(OrderConsumeGate gate) : IConsumer<OrderCreated>
    {
        public Task Consume(ConsumeContext<OrderCreated> context)
        {
            gate.Invoked.TrySetResult();
            return Task.CompletedTask;
        }
    }

    private sealed class NoOpCancelledConsumer : IConsumer<OrderCancelled>
    {
        public Task Consume(ConsumeContext<OrderCancelled> context) => Task.CompletedTask;
    }

    private sealed class NoOpPublisher : ITransportPublisher
    {
        public Task<TransportPublishResult> Publish(MessageEnvelope envelope, CancellationToken cancellationToken = default) =>
            Task.FromResult(new TransportPublishResult(true, true));

        public Task<TransportPublishResult> Send(MessageEnvelope envelope, string destination, CancellationToken cancellationToken = default) =>
            Task.FromResult(new TransportPublishResult(true, true));
    }

    private sealed class NoOpProvisioner : IEndpointProvisioner
    {
        public Task Provision(EndpointDefinition endpoint, CancellationToken cancellationToken = default) => Task.CompletedTask;
    }

    /// <summary>
    /// Durable fake transport whose consumer.Start() dispatches one valid message (the runtime handler parks on the
    /// started gate) and then throws. Settlement follows the ack contract (§8.3): success -> Completed, OCE while the
    /// delivery token is cancelled -> Abandoned (requeue), anything else -> DeadLettered.
    /// </summary>
    private sealed class DispatchThenThrowTransport : IMessageTransport
    {
        private int _completed;
        private int _deadLettered;
        private int _abandoned;
        private int _consumerStopCalls;

        public int Completed => Volatile.Read(ref _completed);
        public int DeadLettered => Volatile.Read(ref _deadLettered);
        public int Abandoned => Volatile.Read(ref _abandoned);
        public int ConsumerStopCalls => Volatile.Read(ref _consumerStopCalls);
        public bool StopTokenWasCancelled { get; private set; }
        public TaskCompletionSource Dispatched { get; } = TestAsync.NewTcs();
        public TaskCompletionSource Settled { get; } = TestAsync.NewTcs();

        public ITransportCapabilities Capabilities { get; } = new TransportCapabilities
        {
            PublisherConfirms = true,
            NativeDeadLettering = true,
            ConcurrentConsumers = true,
            Durable = true,
        };

        public ITransportPublisher Publisher { get; } = new NoOpPublisher();
        public IEndpointProvisioner Provisioner { get; } = new NoOpProvisioner();

        public Task Start(string transportName, CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task Stop(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler) =>
            new Consumer(this, endpoint, handler);

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        private sealed class Consumer(DispatchThenThrowTransport owner, EndpointDefinition endpoint, TransportMessageHandler handler)
            : ITransportConsumer
        {
            private readonly CancellationTokenSource _deliveryCts = new();
            private Task? _inFlight;

            public EndpointDefinition Endpoint => endpoint;

            public Task Start(CancellationToken cancellationToken = default)
            {
                var envelope = new MessageEnvelope(
                    MessageId: "start-dispatch-1",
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
                    Body: Encoding.UTF8.GetBytes("{\"orderId\":\"valid\",\"amount\":1}"));
                var message = new TransportMessage(envelope, endpoint.TransportName, endpoint.Name, 1);

                _inFlight = SettleAsync(handler(message, _deliveryCts.Token));
                owner.Dispatched.TrySetResult();
                throw new InvalidOperationException("consumer-start-boom");
            }

            public async Task Stop(CancellationToken cancellationToken = default)
            {
                Interlocked.Increment(ref owner._consumerStopCalls);
                owner.StopTokenWasCancelled = cancellationToken.IsCancellationRequested;
                if (cancellationToken.IsCancellationRequested)
                {
                    _deliveryCts.Cancel();
                }

                if (_inFlight is not null)
                {
                    await _inFlight.ConfigureAwait(false);
                }
            }

            public ValueTask DisposeAsync() => ValueTask.CompletedTask;

            private async Task SettleAsync(Task handlerTask)
            {
                try
                {
                    await handlerTask.ConfigureAwait(false);
                    Interlocked.Increment(ref owner._completed);
                }
                catch (OperationCanceledException) when (_deliveryCts.IsCancellationRequested)
                {
                    Interlocked.Increment(ref owner._abandoned);
                }
                catch
                {
                    Interlocked.Increment(ref owner._deadLettered);
                }
                finally
                {
                    owner.Settled.TrySetResult();
                }
            }
        }
    }

    [Fact]
    public async Task Start_ConsumerStartDispatchesThenThrows_RollbackStopsThatConsumerAndAbandonsMessage()
    {
        DispatchThenThrowTransport? transport = null;
        var consumeGate = new OrderConsumeGate();

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<DispatchThenThrowTransport>("default", t => transport = t);
                b.AddConsumer<RecordingOrderConsumer>();
            },
            s => s.AddSingleton(consumeGate));

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => host.StartAsync());
        Assert.Equal("consumer-start-boom", ex.Message);

        Assert.NotNull(transport);
        await transport.Dispatched.Task.WaitAsync(TestAsync.SafetyTimeout);
        await transport.Settled.Task.WaitAsync(TestAsync.SafetyTimeout);

        Assert.Equal(0, transport.Completed);
        Assert.Equal(0, transport.DeadLettered);
        Assert.Equal(1, transport.Abandoned);
        Assert.Equal(1, transport.ConsumerStopCalls);
        Assert.True(transport.StopTokenWasCancelled);
        Assert.False(consumeGate.Invoked.Task.IsCompleted);

        var bus = host.Services.GetRequiredService<IMessageBusState>();
        Assert.False(bus.IsStarted);
    }

    private sealed class DisposeProbe
    {
        public int ConsumersDisposed;
        public int TransportsDisposed;
    }

    /// <summary>Fake transport whose consumer for the "orders.created" endpoint throws from DisposeAsync.</summary>
    private sealed class DisposeFaultTransport : IMessageTransport
    {
        public const string SecretMessage = "dispose-boom-SECRET-PAYLOAD";

        public DisposeProbe Probe { get; set; } = new();

        public ITransportCapabilities Capabilities { get; } = new TransportCapabilities
        {
            PublisherConfirms = true,
            NativeDeadLettering = true,
            ConcurrentConsumers = true,
        };

        public ITransportPublisher Publisher { get; } = new NoOpPublisher();
        public IEndpointProvisioner Provisioner { get; } = new NoOpProvisioner();

        public Task Start(string transportName, CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task Stop(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler) =>
            new Consumer(this, endpoint, throwOnDispose: endpoint.MessageTypes.Any(m => m.Name == "orders.created"));

        public ValueTask DisposeAsync()
        {
            Interlocked.Increment(ref Probe.TransportsDisposed);
            return ValueTask.CompletedTask;
        }

        private sealed class Consumer(DisposeFaultTransport owner, EndpointDefinition endpoint, bool throwOnDispose) : ITransportConsumer
        {
            public EndpointDefinition Endpoint => endpoint;

            public Task Start(CancellationToken cancellationToken = default) => Task.CompletedTask;

            public Task Stop(CancellationToken cancellationToken = default) => Task.CompletedTask;

            public ValueTask DisposeAsync()
            {
                if (throwOnDispose)
                {
                    throw new InvalidOperationException(SecretMessage);
                }

                Interlocked.Increment(ref owner.Probe.ConsumersDisposed);
                return ValueTask.CompletedTask;
            }
        }
    }

    [Fact]
    public async Task DisposeAsync_OneConsumerDisposeThrows_StillDisposesOthersAndTransports_SwallowsAndLogsTypeOnly()
    {
        var probe = new DisposeProbe();
        using var loggerProvider = new CapturingLoggerProvider();

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<DisposeFaultTransport>("default", t => t.Probe = probe);
                b.AddTransport<DisposeFaultTransport>("secondary", t => t.Probe = probe);
                b.UseDefaultTransport("default");
                b.AddConsumer<RecordingOrderConsumer>();
                b.AddConsumer<NoOpCancelledConsumer>();
                b.ConfigureEndpoint<RecordingOrderConsumer>(e => e.Transport = "default");
                b.ConfigureEndpoint<NoOpCancelledConsumer>(e => e.Transport = "default");
            },
            s =>
            {
                s.AddSingleton(new OrderConsumeGate());
                s.AddLogging(l =>
                {
                    l.ClearProviders();
                    l.SetMinimumLevel(LogLevel.Information);
                    l.AddProvider(loggerProvider);
                });
            });

        await host.StartAsync();

        var runtime = host.Services.GetRequiredService<MessagingRuntime>();
        await runtime.DisposeAsync();

        Assert.Equal(1, Volatile.Read(ref probe.ConsumersDisposed));
        Assert.Equal(2, Volatile.Read(ref probe.TransportsDisposed));

        // State ends Disposed: cannot restart, not started, and a second dispose is a no-op.
        Assert.False(runtime.IsStarted);
        await Assert.ThrowsAsync<InvalidOperationException>(() => runtime.StartAsync(CancellationToken.None));
        await runtime.DisposeAsync();

        var entries = loggerProvider.Entries;
        Assert.Contains(entries, e => e.Contains(typeof(InvalidOperationException).FullName!, StringComparison.Ordinal));
        Assert.All(entries, e => Assert.DoesNotContain(DisposeFaultTransport.SecretMessage, e, StringComparison.Ordinal));
        Assert.Contains(
            loggerProvider.Records,
            r => r.Level == LogLevel.Warning
                && r.EventId.Id == 2003
                && r.Message.Contains("consumer", StringComparison.Ordinal)
                && r.Message.Contains(typeof(InvalidOperationException).FullName!, StringComparison.Ordinal));
    }

    [Fact]
    public async Task Dispose_OneConsumerDisposeThrows_StillDisposesOthersAndTransports_SwallowsAndLogsTypeOnly()
    {
        var probe = new DisposeProbe();
        using var loggerProvider = new CapturingLoggerProvider();

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<DisposeFaultTransport>("default", t => t.Probe = probe);
                b.AddTransport<DisposeFaultTransport>("secondary", t => t.Probe = probe);
                b.UseDefaultTransport("default");
                b.AddConsumer<RecordingOrderConsumer>();
                b.AddConsumer<NoOpCancelledConsumer>();
                b.ConfigureEndpoint<RecordingOrderConsumer>(e => e.Transport = "default");
                b.ConfigureEndpoint<NoOpCancelledConsumer>(e => e.Transport = "default");
            },
            s =>
            {
                s.AddSingleton(new OrderConsumeGate());
                s.AddLogging(l =>
                {
                    l.ClearProviders();
                    l.SetMinimumLevel(LogLevel.Information);
                    l.AddProvider(loggerProvider);
                });
            });

        await host.StartAsync();

        var runtime = host.Services.GetRequiredService<MessagingRuntime>();
        runtime.Dispose();

        Assert.Equal(1, Volatile.Read(ref probe.ConsumersDisposed));
        Assert.Equal(2, Volatile.Read(ref probe.TransportsDisposed));
        Assert.False(runtime.IsStarted);

        var entries = loggerProvider.Entries;
        Assert.Contains(entries, e => e.Contains(typeof(InvalidOperationException).FullName!, StringComparison.Ordinal));
        Assert.All(entries, e => Assert.DoesNotContain(DisposeFaultTransport.SecretMessage, e, StringComparison.Ordinal));
        Assert.Contains(
            loggerProvider.Records,
            r => r.Level == LogLevel.Warning
                && r.EventId.Id == 2003
                && r.Message.Contains("consumer", StringComparison.Ordinal)
                && r.Message.Contains(typeof(InvalidOperationException).FullName!, StringComparison.Ordinal));
    }
}
