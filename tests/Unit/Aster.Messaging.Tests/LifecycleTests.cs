using System.Collections.Concurrent;
using Aster.Messaging;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Aster.Messaging.Tests;

public sealed class LifecycleTests
{
    private sealed class BlockingState
    {
        public TaskCompletionSource Entered { get; } = TestAsync.NewTcs();
        public TaskCompletionSource Release { get; } = TestAsync.NewTcs();
        public TaskCompletionSource Cancelled { get; } = TestAsync.NewTcs();
    }

    private sealed class BlockingConsumer(BlockingState state) : IConsumer<OrderCreated>
    {
        public async Task Consume(ConsumeContext<OrderCreated> context)
        {
            state.Entered.TrySetResult();
            try
            {
                await state.Release.Task.WaitAsync(context.CancellationToken);
            }
            catch (OperationCanceledException)
            {
                state.Cancelled.TrySetResult();
                throw;
            }
        }
    }

    private sealed class RepublishDeadlockState
    {
        public TaskCompletionSource FirstEntered { get; } = TestAsync.NewTcs();
        public TaskCompletionSource CanRepublish { get; } = TestAsync.NewTcs();
        public TaskCompletionSource RepublishBlocked { get; } = TestAsync.NewTcs();
        public TaskCompletionSource<Exception?> RepublishError { get; } = TestAsync.NewTcs<Exception?>();
        public ConcurrentQueue<string> ProcessedIds { get; } = new();
    }

    private sealed class RepublishingConsumer(RepublishDeadlockState state) : IConsumer<OrderCreated>
    {
        public async Task Consume(ConsumeContext<OrderCreated> context)
        {
            state.ProcessedIds.Enqueue(context.Message.OrderId);
            if (context.Message.OrderId != "first")
            {
                return;
            }

            state.FirstEntered.TrySetResult();
            await state.CanRepublish.Task;

            var republishTask = context.PublishEndpoint.Publish(new OrderCreated("third", 3m));
            // Prove the publish is genuinely blocked on the full bounded channel before signalling Stop.
            Assert.False(republishTask.IsCompleted);
            state.RepublishBlocked.TrySetResult();

            try
            {
                await republishTask;
                state.RepublishError.TrySetResult(null);
            }
            catch (Exception ex)
            {
                state.RepublishError.TrySetResult(ex);
            }
        }
    }

    private sealed class CrossEndpointDeadlockState
    {
        public TaskCompletionSource BEntered { get; } = TestAsync.NewTcs();
        public TaskCompletionSource AEntered { get; } = TestAsync.NewTcs();
        public TaskCompletionSource ACanWriteToB { get; } = TestAsync.NewTcs();
        public TaskCompletionSource ABlockedWritingToB { get; } = TestAsync.NewTcs();
        public TaskCompletionSource ReleaseB { get; } = TestAsync.NewTcs();
        public TaskCompletionSource<Exception?> AWriteError { get; } = TestAsync.NewTcs<Exception?>();
    }

    private sealed class EndpointAConsumer(CrossEndpointDeadlockState state) : IConsumer<OrderCreated>
    {
        public async Task Consume(ConsumeContext<OrderCreated> context)
        {
            state.AEntered.TrySetResult();
            await state.ACanWriteToB.Task;

            var sendEndpoint = await context.SendEndpointProvider.GetSendEndpoint(new EndpointAddress("endpoint-b"));
            var writeTask = sendEndpoint.Send(new OrderCancelled("from-a-to-full-b"));
            Assert.False(writeTask.IsCompleted);
            state.ABlockedWritingToB.TrySetResult();

            try
            {
                await writeTask;
                state.AWriteError.TrySetResult(null);
            }
            catch (Exception ex)
            {
                state.AWriteError.TrySetResult(ex);
            }
        }
    }

    private sealed class EndpointBConsumer(CrossEndpointDeadlockState state) : IConsumer<OrderCancelled>
    {
        public async Task Consume(ConsumeContext<OrderCancelled> context)
        {
            state.BEntered.TrySetResult();
            await state.ReleaseB.Task;
        }
    }

    private sealed class StopForwardState
    {
        public TaskCompletionSource Entered { get; } = TestAsync.NewTcs();
        public TaskCompletionSource CanForward { get; } = TestAsync.NewTcs();
        public TaskCompletionSource ForwardSucceeded { get; } = TestAsync.NewTcs();
    }

    private sealed class StopForwardingConsumer(StopForwardState state) : IConsumer<OrderCreated>
    {
        public async Task Consume(ConsumeContext<OrderCreated> context)
        {
            state.Entered.TrySetResult();
            await state.CanForward.Task;

            // Contextual publish and send during RuntimeState.Stopping must succeed until transport stops.
            await context.PublishEndpoint.Publish(new AuditLogged("forwarded-during-stop"));
            var ep = await context.SendEndpointProvider.GetSendEndpoint(new EndpointAddress("audit-sink"));
            await ep.Send(new AuditLogged("sent-during-stop"));
            state.ForwardSucceeded.TrySetResult();
        }
    }

    private sealed class ForwardObservingTransport : IMessageTransport
    {
        private readonly InMemoryTransport _inner = new();
        public ConcurrentQueue<MessageEnvelope> ForwardedEnvelopes { get; } = new();
        public ITransportCapabilities Capabilities => _inner.Capabilities;
        public ITransportPublisher Publisher { get; }
        public IEndpointProvisioner Provisioner => _inner.Provisioner;

        public ForwardObservingTransport()
        {
            Publisher = new ObservingPublisher(this, _inner.Publisher);
        }

        public IReadOnlyList<DeadLetteredMessage> GetDeadLetters(string endpointName) => _inner.GetDeadLetters(endpointName);

        public Task Start(string transportName, CancellationToken cancellationToken = default) =>
            _inner.Start(transportName, cancellationToken);

        public Task Stop(CancellationToken cancellationToken = default) =>
            _inner.Stop(cancellationToken);

        public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler) =>
            _inner.CreateConsumer(endpoint, handler);

        public ValueTask DisposeAsync() => _inner.DisposeAsync();

        private sealed class ObservingPublisher(ForwardObservingTransport owner, ITransportPublisher inner) : ITransportPublisher
        {
            public Task<TransportPublishResult> Publish(MessageEnvelope envelope, CancellationToken cancellationToken = default)
            {
                if (envelope.MessageType == "audit.logged")
                {
                    owner.ForwardedEnvelopes.Enqueue(envelope);
                    return Task.FromResult(new TransportPublishResult(Confirmed: true, Routed: true));
                }

                return inner.Publish(envelope, cancellationToken);
            }

            public Task<TransportPublishResult> Send(MessageEnvelope envelope, string destination, CancellationToken cancellationToken = default)
            {
                if (destination == "audit-sink")
                {
                    owner.ForwardedEnvelopes.Enqueue(envelope);
                    return Task.FromResult(new TransportPublishResult(Confirmed: true, Routed: true));
                }

                return inner.Send(envelope, destination, cancellationToken);
            }
        }
    }

    private sealed class TrackedScopeDependency : IAsyncDisposable
    {
        public TaskCompletionSource Disposed { get; } = TestAsync.NewTcs();
        public Action? OnDisposed { get; set; }

        public ValueTask DisposeAsync()
        {
            OnDisposed?.Invoke();
            Disposed.TrySetResult();
            return ValueTask.CompletedTask;
        }
    }

    private sealed class DisposeCleanupState
    {
        public TaskCompletionSource Entered { get; } = TestAsync.NewTcs();
        public TaskCompletionSource CleanupStarted { get; } = TestAsync.NewTcs();
        public TaskCompletionSource AllowCleanupFinish { get; } = TestAsync.NewTcs();
        public int CleanupFinished;
        public int ScopeDisposed;
    }

    private sealed class AsyncFinallyConsumer(TrackedScopeDependency dep, DisposeCleanupState state) : IConsumer<OrderCreated>
    {
        public async Task Consume(ConsumeContext<OrderCreated> context)
        {
            dep.OnDisposed = () => Volatile.Write(ref state.ScopeDisposed, 1);
            state.Entered.TrySetResult();
            try
            {
                await TestAsync.NewTcs().Task.WaitAsync(context.CancellationToken);
            }
            finally
            {
                state.CleanupStarted.TrySetResult();
                await state.AllowCleanupFinish.Task;
                Volatile.Write(ref state.CleanupFinished, 1);
            }
        }
    }

    private sealed class FaultingStopTransport : IMessageTransport
    {
        public bool FailConsumerStop { get; set; }
        public bool FailTransportStop { get; set; }
        public int ConsumerStopCalls { get; private set; }
        public int TransportStopCalls { get; private set; }

        public ITransportCapabilities Capabilities { get; } = new TransportCapabilities { PublisherConfirms = true, ConcurrentConsumers = true };
        public ITransportPublisher Publisher { get; } = new NoOpPublisher();
        public IEndpointProvisioner Provisioner { get; } = new NoOpProvisioner();

        public Task Start(string transportName, CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task Stop(CancellationToken cancellationToken = default)
        {
            TransportStopCalls++;
            if (FailTransportStop)
            {
                throw new InvalidOperationException("transport-stop-boom");
            }

            return Task.CompletedTask;
        }

        public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler) =>
            new FaultingConsumer(this, endpoint);

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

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

        private sealed class FaultingConsumer(FaultingStopTransport owner, EndpointDefinition endpoint) : ITransportConsumer
        {
            public EndpointDefinition Endpoint => endpoint;
            public Task Start(CancellationToken cancellationToken = default) => Task.CompletedTask;

            public Task Stop(CancellationToken cancellationToken = default)
            {
                owner.ConsumerStopCalls++;
                if (owner.FailConsumerStop)
                {
                    throw new InvalidOperationException("consumer-stop-boom");
                }

                return Task.CompletedTask;
            }

            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }
    }

    private sealed class SlowStartTransport : IMessageTransport
    {
        public TaskCompletionSource StartEntered { get; } = TestAsync.NewTcs();
        public TaskCompletionSource AllowStartFinish { get; } = TestAsync.NewTcs();
        public int StopCalls { get; private set; }

        public ITransportCapabilities Capabilities { get; } = new TransportCapabilities { PublisherConfirms = true };
        public ITransportPublisher Publisher { get; } = new NoOpPub();
        public IEndpointProvisioner Provisioner { get; } = new NoOpProv();

        public async Task Start(string transportName, CancellationToken cancellationToken = default)
        {
            StartEntered.TrySetResult();
            await AllowStartFinish.Task;
        }

        public Task Stop(CancellationToken cancellationToken = default)
        {
            StopCalls++;
            return Task.CompletedTask;
        }

        public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler) =>
            throw new NotSupportedException();

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        private sealed class NoOpPub : ITransportPublisher
        {
            public Task<TransportPublishResult> Publish(MessageEnvelope envelope, CancellationToken cancellationToken = default) =>
                Task.FromResult(new TransportPublishResult(true, true));
            public Task<TransportPublishResult> Send(MessageEnvelope envelope, string destination, CancellationToken cancellationToken = default) =>
                Task.FromResult(new TransportPublishResult(true, true));
        }

        private sealed class NoOpProv : IEndpointProvisioner
        {
            public Task Provision(EndpointDefinition endpoint, CancellationToken cancellationToken = default) => Task.CompletedTask;
        }
    }

    private sealed class DummyConsumer1 : IConsumer<OrderCreated>
    {
        public Task Consume(ConsumeContext<OrderCreated> context) => Task.CompletedTask;
    }

    private sealed class DummyConsumer2 : IConsumer<OrderCancelled>
    {
        public Task Consume(ConsumeContext<OrderCancelled> context) => Task.CompletedTask;
    }

    [Fact]
    public async Task Stop_WaitsForInFlight_ThenStopsTransport()
    {
        var state = new BlockingState();
        InMemoryTransport? transport = null;

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<InMemoryTransport>("default", t => transport = t);
                b.AddConsumer<BlockingConsumer>();
            },
            s => s.AddSingleton(state));

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await publisher.Publish(new OrderCreated("in-flight", 1m));
        await state.Entered.Task.WaitAsync(TestAsync.SafetyTimeout);

        var stopTask = host.StopAsync();
        Assert.False(stopTask.IsCompleted);

        state.Release.TrySetResult();
        await stopTask.WaitAsync(TestAsync.SafetyTimeout);

        Assert.NotNull(transport);
        Assert.Empty(transport.GetDeadLetters("blocking"));
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            publisher.Publish(new OrderCreated("after-stop", 2m)));
    }

    [Fact]
    public async Task Stop_CancelledToken_CancelsInFlightAndAbandons()
    {
        var state = new BlockingState();
        InMemoryTransport? transport = null;

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<InMemoryTransport>("default", t => transport = t);
                b.AddConsumer<BlockingConsumer>();
            },
            s => s.AddSingleton(state));

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await publisher.Publish(new OrderCreated("in-flight", 1m));
        await state.Entered.Task.WaitAsync(TestAsync.SafetyTimeout);

        using var stopCts = new CancellationTokenSource();
        var stopTask = host.StopAsync(stopCts.Token);
        stopCts.Cancel();

        await state.Cancelled.Task.WaitAsync(TestAsync.SafetyTimeout);
        await stopTask.WaitAsync(TestAsync.SafetyTimeout);

        Assert.Empty(transport!.GetDeadLetters("blocking"));
    }

    [Fact]
    public async Task Stop_WhileConsumerRepublishesIntoFullQueue_Completes()
    {
        var state = new RepublishDeadlockState();

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<InMemoryTransport>("default", t => t.QueueCapacity = 1);
                b.AddConsumer<RepublishingConsumer>();
                b.ConfigureEndpoint<RepublishingConsumer>(e => e.ConcurrentMessageLimit = 1);
            },
            s => s.AddSingleton(state));

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();

        // 1. "first" is dequeued and blocks waiting for CanRepublish.
        await publisher.Publish(new OrderCreated("first", 1m));
        await state.FirstEntered.Task.WaitAsync(TestAsync.SafetyTimeout);

        // 2. "second" fills the bounded queue (capacity = 1).
        await publisher.Publish(new OrderCreated("second", 2m));

        // 3. Release "first" so it starts Publish("third") and proves it is genuinely blocked on the full queue.
        state.CanRepublish.TrySetResult();
        await state.RepublishBlocked.Task.WaitAsync(TestAsync.SafetyTimeout);

        // 4. Stop must complete without deadlock, unblock the republish with IOE, and discard queued "second" (R1).
        await host.StopAsync().WaitAsync(TestAsync.SafetyTimeout);

        var err = await state.RepublishError.Task.WaitAsync(TestAsync.SafetyTimeout);
        Assert.IsType<InvalidOperationException>(err);
        Assert.Equal(["first"], state.ProcessedIds.ToArray());
    }

    [Fact]
    public async Task Stop_TwoEndpoints_CrossWriterBlockedOnFullQueue_CompletesWithoutDeadlock()
    {
        var state = new CrossEndpointDeadlockState();

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<InMemoryTransport>("default", t => t.QueueCapacity = 1);
                // Register A BEFORE B so sequential consumer.Stop would wait on A while A waits on B's full queue.
                b.AddConsumer<EndpointAConsumer>();
                b.ConfigureEndpoint<EndpointAConsumer>(e =>
                {
                    e.Name = "endpoint-a";
                    e.ConcurrentMessageLimit = 1;
                });
                b.AddConsumer<EndpointBConsumer>();
                b.ConfigureEndpoint<EndpointBConsumer>(e =>
                {
                    e.Name = "endpoint-b";
                    e.ConcurrentMessageLimit = 1;
                });
            },
            s => s.AddSingleton(state));

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();

        // 1. Hold consumer B in-flight on "b-1", and fill B's bounded queue (capacity=1) with "b-2".
        await publisher.Publish(new OrderCancelled("b-1"));
        await state.BEntered.Task.WaitAsync(TestAsync.SafetyTimeout);
        await publisher.Publish(new OrderCancelled("b-2"));

        // 2. Start consumer A, then let A write to B's full queue and prove A is genuinely blocked.
        await publisher.Publish(new OrderCreated("a-1", 1m));
        await state.AEntered.Task.WaitAsync(TestAsync.SafetyTimeout);
        state.ACanWriteToB.TrySetResult();
        await state.ABlockedWritingToB.Task.WaitAsync(TestAsync.SafetyTimeout);

        // 3. Initiate Stop: phase 1 must complete writers for BOTH A and B immediately so A unblocks even while B is still held.
        var stopTask = host.StopAsync();

        var err = await state.AWriteError.Task.WaitAsync(TestAsync.SafetyTimeout);
        Assert.IsType<InvalidOperationException>(err);

        // Release B so Stop completes cleanly.
        state.ReleaseB.TrySetResult();
        await stopTask.WaitAsync(TestAsync.SafetyTimeout);
    }

    [Fact]
    public async Task Stop_InFlightHandlerContextualPublishAndSend_SucceedWhileRootPublishRejected()
    {
        var state = new StopForwardState();
        ForwardObservingTransport? transport = null;

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<ForwardObservingTransport>("default", t => transport = t);
                b.AddConsumer<StopForwardingConsumer>();
            },
            s => s.AddSingleton(state));

        await host.StartAsync();

        var rootPublish = host.Services.GetRequiredService<IPublishEndpoint>();
        var rootSendProvider = host.Services.GetRequiredService<ISendEndpointProvider>();
        var rootSend = await rootSendProvider.GetSendEndpoint(new EndpointAddress("audit-sink"));

        await rootPublish.Publish(new OrderCreated("in-flight-forward", 1m));
        await state.Entered.Task.WaitAsync(TestAsync.SafetyTimeout);

        // Begin Stop (runtime transitions to Stopping while handler is still in-flight).
        var stopTask = host.StopAsync();
        Assert.False(stopTask.IsCompleted);

        // Root publish/send must be rejected immediately while Stopping.
        await Assert.ThrowsAsync<InvalidOperationException>(() => rootPublish.Publish(new AuditLogged("root-blocked")));
        await Assert.ThrowsAsync<InvalidOperationException>(() => rootSend.Send(new AuditLogged("root-send-blocked")));

        // Release in-flight handler to forward via ConsumeContext during Stopping -> must succeed without DLQ.
        state.CanForward.TrySetResult();
        await state.ForwardSucceeded.Task.WaitAsync(TestAsync.SafetyTimeout);
        await stopTask.WaitAsync(TestAsync.SafetyTimeout);

        Assert.NotNull(transport);
        Assert.Equal(2, transport.ForwardedEnvelopes.Count);
        Assert.Empty(transport.GetDeadLetters("stop-forwarding"));
    }

    [Fact]
    public async Task DisposeAsync_InFlightHandlerWithAsyncFinallyAndScopedDependency_CompletesCleanupAndDisposesScope()
    {
        var state = new DisposeCleanupState();
        var services = new ServiceCollection();
        services.AddSingleton(state);
        services.AddScoped<TrackedScopeDependency>();
        services.AddAsterMessaging(b =>
        {
            b.AddTransport<InMemoryTransport>("default");
            b.AddConsumer<AsyncFinallyConsumer>();
        });

        var sp = services.BuildServiceProvider();
        var hostedService = sp.GetRequiredService<IHostedService>();
        await hostedService.StartAsync(CancellationToken.None);

        var publisher = sp.GetRequiredService<IPublishEndpoint>();
        await publisher.Publish(new OrderCreated("cleanup-1", 1m));
        await state.Entered.Task.WaitAsync(TestAsync.SafetyTimeout);

        var disposeTask = sp.DisposeAsync().AsTask();
        await state.CleanupStarted.Task.WaitAsync(TestAsync.SafetyTimeout);
        Assert.False(disposeTask.IsCompleted);

        state.AllowCleanupFinish.TrySetResult();
        await disposeTask.WaitAsync(TestAsync.SafetyTimeout);

        Assert.Equal(1, Volatile.Read(ref state.CleanupFinished));
        Assert.Equal(1, Volatile.Read(ref state.ScopeDisposed));
    }

    [Fact]
    public async Task Stop_WhenConsumerAndTransportStopThrow_StopsRemainingAggregatesErrorsAndEndsStopped()
    {
        FaultingStopTransport? t1 = null;
        FaultingStopTransport? t2 = null;

        using var host = HostFactory.CreateHost(b =>
        {
            b.AddTransport<FaultingStopTransport>("t1", t =>
            {
                t.FailConsumerStop = true;
                t.FailTransportStop = true;
                t1 = t;
            });
            b.AddTransport<FaultingStopTransport>("t2", t => t2 = t);
            b.UseDefaultTransport("t1");
            b.AddConsumer<DummyConsumer1>();
            b.ConfigureEndpoint<DummyConsumer1>(e => e.Transport = "t1");
            b.AddConsumer<DummyConsumer2>();
            b.ConfigureEndpoint<DummyConsumer2>(e => e.Transport = "t2");
        });

        await host.StartAsync();

        var hostedService = Assert.Single(host.Services.GetServices<IHostedService>());
        var agg = await Assert.ThrowsAsync<AggregateException>(() => hostedService.StopAsync(CancellationToken.None));

        Assert.Equal(2, agg.InnerExceptions.Count);
        Assert.Equal(1, t1!.ConsumerStopCalls);
        Assert.Equal(1, t2!.ConsumerStopCalls);
        Assert.Equal(1, t1.TransportStopCalls);
        Assert.Equal(1, t2.TransportStopCalls);

        // Runtime must be in Stopped state (idempotent subsequent stop, publish rejected).
        await hostedService.StopAsync(CancellationToken.None);
        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await Assert.ThrowsAsync<InvalidOperationException>(() => publisher.Publish(new OrderCreated("after-err-stop", 1m)));
    }

    [Fact]
    public async Task Start_RacingWithStop_DoesNotReachStartedAndStopsCleanly()
    {
        SlowStartTransport? transport = null;

        using var host = HostFactory.CreateHost(b =>
        {
            b.AddTransport<SlowStartTransport>("default", t => transport = t);
        });

        var hostedService = Assert.Single(host.Services.GetServices<IHostedService>());
        var startTask = hostedService.StartAsync(CancellationToken.None);
        await transport!.StartEntered.Task.WaitAsync(TestAsync.SafetyTimeout);

        // Call Stop while Start is still suspended mid-startup.
        var stopTask = hostedService.StopAsync(CancellationToken.None);
        transport.AllowStartFinish.TrySetResult();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => startTask.WaitAsync(TestAsync.SafetyTimeout));
        await stopTask.WaitAsync(TestAsync.SafetyTimeout);

        Assert.Equal(1, transport.StopCalls);
        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await Assert.ThrowsAsync<InvalidOperationException>(() => publisher.Publish(new OrderCreated("never-started", 1m)));
    }

    [Fact]
    public async Task Start_Twice_Throws()
    {
        using var host = HostFactory.CreateHost(b =>
            b.AddTransport<InMemoryTransport>("default"));

        var hostedServices = host.Services.GetServices<IHostedService>().ToArray();
        var messagingService = Assert.Single(hostedServices);

        await messagingService.StartAsync(CancellationToken.None);
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            messagingService.StartAsync(CancellationToken.None));

        await messagingService.StopAsync(CancellationToken.None);
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            messagingService.StartAsync(CancellationToken.None));
    }

    [Fact]
    public async Task Dispose_Twice_Safe()
    {
        var services = new ServiceCollection();
        services.AddAsterMessaging(b => b.AddTransport<InMemoryTransport>("default"));

        var sp = services.BuildServiceProvider();
        var hostedService = sp.GetRequiredService<IHostedService>();
        await hostedService.StartAsync(CancellationToken.None);

        await sp.DisposeAsync();
        await sp.DisposeAsync();
    }
}
