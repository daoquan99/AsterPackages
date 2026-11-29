using System.Collections.Concurrent;
using Aster.Messaging;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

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

            // Contextual publish and send during RuntimeState.Stopping must succeed without throwing or dead-lettering.
            await context.PublishEndpoint.Publish(new AuditLogged("forwarded-during-stop-secret-payload"));
            var ep = await context.SendEndpointProvider.GetSendEndpoint(new EndpointAddress("audit-sink"));
            await ep.Send(new AuditLogged("sent-during-stop-secret-payload"));
            state.ForwardSucceeded.TrySetResult();
        }
    }

    private sealed class AuditSinkConsumer : IConsumer<AuditLogged>
    {
        public Task Consume(ConsumeContext<AuditLogged> context) => Task.CompletedTask;
    }

    private sealed class DependentCleanupState
    {
        public TaskCompletionSource AEntered { get; } = TestAsync.NewTcs();
        public TaskCompletionSource BEntered { get; } = TestAsync.NewTcs();
        public TaskCompletionSource BCleanupReached { get; } = TestAsync.NewTcs();
        public TaskCompletionSource ACleanupDone { get; } = TestAsync.NewTcs();
    }

    private sealed class DependentCleanupAConsumer(DependentCleanupState state) : IConsumer<OrderCreated>
    {
        public async Task Consume(ConsumeContext<OrderCreated> context)
        {
            state.AEntered.TrySetResult();
            try
            {
                await TestAsync.NewTcs().Task.WaitAsync(context.CancellationToken);
            }
            finally
            {
                // A cannot finish cleanup until B's cancellation has triggered B's finally block.
                await state.BCleanupReached.Task;
                state.ACleanupDone.TrySetResult();
            }
        }
    }

    private sealed class DependentCleanupBConsumer(DependentCleanupState state) : IConsumer<OrderCancelled>
    {
        public async Task Consume(ConsumeContext<OrderCancelled> context)
        {
            state.BEntered.TrySetResult();
            try
            {
                await TestAsync.NewTcs().Task.WaitAsync(context.CancellationToken);
            }
            finally
            {
                state.BCleanupReached.TrySetResult();
                await state.ACleanupDone.Task;
            }
        }
    }

    private sealed class ResourceOpeningStartTransport : IMessageTransport
    {
        public TaskCompletionSource StartEntered { get; } = TestAsync.NewTcs();
        public TaskCompletionSource AllowStartFinish { get; } = TestAsync.NewTcs();
        public bool RespectCancellationToken { get; set; }
        public int StopCalls => Volatile.Read(ref _stopCalls);
        public bool ResourceOpen => Volatile.Read(ref _resourceOpen) == 1;
        public bool WorkerAlive => Volatile.Read(ref _workerAlive) == 1;

        private int _stopCalls;
        private int _resourceOpen;
        private int _workerAlive;
        private CancellationTokenSource? _workerCts;
        private Task? _workerTask;

        public ITransportCapabilities Capabilities { get; } = new TransportCapabilities { PublisherConfirms = true };
        public ITransportPublisher Publisher { get; } = new NoOpPub();
        public IEndpointProvisioner Provisioner { get; } = new NoOpProv();

        public async Task Start(string transportName, CancellationToken cancellationToken = default)
        {
            StartEntered.TrySetResult();
            if (RespectCancellationToken)
            {
                await AllowStartFinish.Task.WaitAsync(cancellationToken);
            }
            else
            {
                await AllowStartFinish.Task;
            }

            // Simulate opening a resource and background worker AFTER the await in Start.
            Volatile.Write(ref _resourceOpen, 1);
            Volatile.Write(ref _workerAlive, 1);
            _workerCts = new CancellationTokenSource();
            var ct = _workerCts.Token;
            _workerTask = Task.Run(async () =>
            {
                try
                {
                    await TestAsync.NewTcs().Task.WaitAsync(ct);
                }
                catch (OperationCanceledException)
                {
                }
                finally
                {
                    Volatile.Write(ref _workerAlive, 0);
                }
            }, CancellationToken.None);
        }

        public async Task Stop(CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _stopCalls);
            _workerCts?.Cancel();
            if (_workerTask is not null)
            {
                await _workerTask.ConfigureAwait(false);
            }

            Volatile.Write(ref _resourceOpen, 0);
        }

        public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler) =>
            throw new NotSupportedException();

        public async ValueTask DisposeAsync()
        {
            await Stop().ConfigureAwait(false);
            _workerCts?.Dispose();
        }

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
        InMemoryTransport? transport = null;

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<InMemoryTransport>("default", t =>
                {
                    t.QueueCapacity = 1;
                    transport = t;
                });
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

        // 4. Stop must complete without deadlock, accept-and-discard the blocked republish without error/DLQ, and discard queued "second" (B1/R1/R2).
        await host.StopAsync().WaitAsync(TestAsync.SafetyTimeout);

        var err = await state.RepublishError.Task.WaitAsync(TestAsync.SafetyTimeout);
        Assert.Null(err);
        Assert.Equal(["first"], state.ProcessedIds.ToArray());
        Assert.Empty(transport!.GetDeadLetters("republishing"));
    }

    [Fact]
    public async Task Stop_TwoEndpoints_CrossWriterBlockedOnFullQueue_CompletesWithoutDeadlock()
    {
        var state = new CrossEndpointDeadlockState();
        InMemoryTransport? transport = null;

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<InMemoryTransport>("default", t =>
                {
                    t.QueueCapacity = 1;
                    transport = t;
                });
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

        // 3. Initiate Stop: phase 1 must complete writers for BOTH A and B immediately so A unblocks (accept-and-discard, no error, no DLQ).
        var stopTask = host.StopAsync();

        var err = await state.AWriteError.Task.WaitAsync(TestAsync.SafetyTimeout);
        Assert.Null(err);

        // Release B so Stop completes cleanly.
        state.ReleaseB.TrySetResult();
        await stopTask.WaitAsync(TestAsync.SafetyTimeout);

        Assert.Empty(transport!.GetDeadLetters("endpoint-a"));
        Assert.Empty(transport.GetDeadLetters("endpoint-b"));
    }

    [Fact]
    public async Task Stop_InFlightHandlerContextualPublishAndSend_SucceedWhileRootPublishRejected()
    {
        var state = new StopForwardState();
        InMemoryTransport? transport = null;
        using var loggerProvider = new CapturingLoggerProvider();

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.AddTransport<InMemoryTransport>("default", t => transport = t);
                b.AddConsumer<StopForwardingConsumer>();
                b.AddConsumer<AuditSinkConsumer>();
                b.ConfigureEndpoint<AuditSinkConsumer>(e => e.Name = "audit-sink");
            },
            s =>
            {
                s.AddSingleton(state);
                s.AddLogging(l =>
                {
                    l.ClearProviders();
                    l.SetMinimumLevel(Microsoft.Extensions.Logging.LogLevel.Information);
                    l.AddProvider(loggerProvider);
                });
            });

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

        // Release in-flight handler to forward via ConsumeContext on real InMemoryTransport during Stopping -> accepted-and-discarded without throwing or DLQ.
        state.CanForward.TrySetResult();
        await state.ForwardSucceeded.Task.WaitAsync(TestAsync.SafetyTimeout);
        await stopTask.WaitAsync(TestAsync.SafetyTimeout);

        Assert.NotNull(transport);
        Assert.Empty(transport.GetDeadLetters("stop-forwarding"));
        Assert.Empty(transport.GetDeadLetters("audit-sink"));
        Assert.Contains(loggerProvider.Entries, e =>
            e.Contains("audit-sink", StringComparison.Ordinal)
            && e.Contains('2', StringComparison.Ordinal));
        Assert.All(loggerProvider.Entries, e => Assert.DoesNotContain("secret-payload", e, StringComparison.Ordinal));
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

    [Fact]
    public async Task DisposeAsync_TwoConsumersWithMutuallyDependentCleanup_CompletesWithoutDeadlock()
    {
        var state = new DependentCleanupState();
        var services = new ServiceCollection();
        services.AddSingleton(state);
        services.AddAsterMessaging(b =>
        {
            b.AddTransport<InMemoryTransport>("default");
            b.AddConsumer<DependentCleanupAConsumer>();
            b.AddConsumer<DependentCleanupBConsumer>();
        });

        var sp = services.BuildServiceProvider();
        var hostedService = sp.GetRequiredService<IHostedService>();
        await hostedService.StartAsync(CancellationToken.None);

        var publisher = sp.GetRequiredService<IPublishEndpoint>();
        await publisher.Publish(new OrderCreated("dep-a", 1m));
        await publisher.Publish(new OrderCancelled("dep-b"));

        await state.AEntered.Task.WaitAsync(TestAsync.SafetyTimeout);
        await state.BEntered.Task.WaitAsync(TestAsync.SafetyTimeout);

        // Two-phase DisposeAsync cancels BOTH consumers before awaiting either, avoiding deadlock.
        await sp.DisposeAsync().AsTask().WaitAsync(TestAsync.SafetyTimeout);
        Assert.True(state.ACleanupDone.Task.IsCompletedSuccessfully);
        Assert.True(state.BCleanupReached.Task.IsCompletedSuccessfully);
    }

    [Fact]
    public async Task Stop_WhileTransportStartPending_WaitsForStartThenStopsAndClosesResource()
    {
        ResourceOpeningStartTransport? transport = null;

        using var host = HostFactory.CreateHost(b =>
            b.AddTransport<ResourceOpeningStartTransport>("default", t => transport = t));

        var hostedService = Assert.Single(host.Services.GetServices<IHostedService>());
        var startTask = hostedService.StartAsync(CancellationToken.None);
        await transport!.StartEntered.Task.WaitAsync(TestAsync.SafetyTimeout);

        // Call Stop while Start is still pending -> Stop must NOT mark stopped before Start finishes.
        var stopTask = hostedService.StopAsync(CancellationToken.None);
        Assert.False(stopTask.IsCompleted);
        Assert.Equal(0, transport.StopCalls);

        // Allow Start to finish (it opens a resource + worker AFTER its await).
        transport.AllowStartFinish.TrySetResult();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => startTask.WaitAsync(TestAsync.SafetyTimeout));
        await stopTask.WaitAsync(TestAsync.SafetyTimeout);

        // Resource and worker opened during Start must be closed by Stop, called exactly once.
        Assert.Equal(1, transport.StopCalls);
        Assert.False(transport.ResourceOpen);
        Assert.False(transport.WorkerAlive);
    }

    [Fact]
    public async Task Stop_WhileCooperativeTransportStartPending_CancelsStartTokenImmediately()
    {
        ResourceOpeningStartTransport? transport = null;

        using var host = HostFactory.CreateHost(b =>
            b.AddTransport<ResourceOpeningStartTransport>("default", t =>
            {
                t.RespectCancellationToken = true;
                transport = t;
            }));

        var hostedService = Assert.Single(host.Services.GetServices<IHostedService>());
        var startTask = hostedService.StartAsync(CancellationToken.None);
        await transport!.StartEntered.Task.WaitAsync(TestAsync.SafetyTimeout);

        // Stop cancels the linked Start token so cooperative transport.Start unblocks immediately.
        var stopTask = hostedService.StopAsync(CancellationToken.None);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => startTask.WaitAsync(TestAsync.SafetyTimeout));
        await stopTask.WaitAsync(TestAsync.SafetyTimeout);

        Assert.False(transport.ResourceOpen);
        Assert.False(transport.WorkerAlive);
    }
}
