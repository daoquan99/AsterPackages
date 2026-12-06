using System.Collections.Concurrent;
using Aster.Messaging;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Aster.Messaging.Tests.InMemory;

public sealed class InMemoryPerformanceAndFlowTests
{
    private sealed class BatchScopeTracker
    {
        public ConcurrentQueue<(string OrderId, Guid ScopeId)> Seen { get; } = new();
        public ConcurrentQueue<Guid> Disposed { get; } = new();
        public TaskCompletionSource Done { get; } = TestAsync.NewTcs();
        public int TargetCount { get; set; }
    }

    private sealed class ScopedPerMessageTag : IAsyncDisposable
    {
        public Guid Id { get; } = Guid.NewGuid();
        public Action<Guid>? OnDispose { get; set; }

        public ValueTask DisposeAsync()
        {
            OnDispose?.Invoke(Id);
            return ValueTask.CompletedTask;
        }
    }

    private sealed class BatchTrackedConsumer(ScopedPerMessageTag tag, BatchScopeTracker tracker)
        : IConsumer<OrderCreated>
    {
        public Task Consume(ConsumeContext<OrderCreated> context)
        {
            tag.OnDispose = id =>
            {
                tracker.Disposed.Enqueue(id);
                if (tracker.Disposed.Count >= tracker.TargetCount)
                {
                    tracker.Done.TrySetResult();
                }
            };
            tracker.Seen.Enqueue((context.Message.OrderId, tag.Id));
            return Task.CompletedTask;
        }
    }

    private sealed class MiddlewareRecorder
    {
        public ConcurrentQueue<string> Events { get; } = new();
        public TaskCompletionSource Done { get; } = TestAsync.NewTcs();
    }

    private sealed class OuterTraceMiddleware(MiddlewareRecorder recorder) : IConsumeMiddleware
    {
        public async Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
        {
            recorder.Events.Enqueue("outer:before");
            await next().ConfigureAwait(false);
            recorder.Events.Enqueue("outer:after");
        }
    }

    private sealed class InnerTraceMiddleware(MiddlewareRecorder recorder) : IConsumeMiddleware
    {
        public async Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
        {
            recorder.Events.Enqueue("inner:before");
            await next().ConfigureAwait(false);
            recorder.Events.Enqueue("inner:after");
        }
    }

    private sealed class LazyEndpointsConsumer(MiddlewareRecorder recorder, TaskCompletionSource<MessageEnvelope> downstreamTcs)
        : IConsumer<OrderCreated>, IConsumer<AuditLogged>
    {
        public async Task Consume(ConsumeContext<OrderCreated> context)
        {
            // Verify lazy contextual endpoints cache their instances per attempt and work when invoked.
            var p1 = context.PublishEndpoint;
            var p2 = context.PublishEndpoint;
            var s1 = context.SendEndpointProvider;
            var s2 = context.SendEndpointProvider;
            if (!ReferenceEquals(p1, p2) || !ReferenceEquals(s1, s2))
            {
                throw new InvalidOperationException("Contextual endpoints must return stable per-attempt instances.");
            }

            recorder.Events.Enqueue("consumer");
            await p1.Publish(new AuditLogged("from-lazy")).ConfigureAwait(false);
        }

        public Task Consume(ConsumeContext<AuditLogged> context)
        {
            downstreamTcs.TrySetResult(context.Envelope);
            recorder.Done.TrySetResult();
            return Task.CompletedTask;
        }
    }

    private sealed class ConcurrencyProbeState
    {
        public int InFlight;
        public int MaxObserved;
        public int Completed;
        public TaskCompletionSource ReachedLimit { get; } = TestAsync.NewTcs();
        public TaskCompletionSource Release { get; } = TestAsync.NewTcs();
        public TaskCompletionSource AllDone { get; } = TestAsync.NewTcs();
        public int Limit { get; init; }
        public int Total { get; init; }
    }

    private sealed class AsyncConcurrencyConsumer(ConcurrencyProbeState state) : IConsumer<OrderCreated>
    {
        public async Task Consume(ConsumeContext<OrderCreated> context)
        {
            var current = Interlocked.Increment(ref state.InFlight);
            int prev;
            while ((prev = Volatile.Read(ref state.MaxObserved)) < current)
            {
                if (Interlocked.CompareExchange(ref state.MaxObserved, current, prev) == prev)
                {
                    break;
                }
            }

            if (current == state.Limit)
            {
                state.ReachedLimit.TrySetResult();
            }

            await state.Release.Task.WaitAsync(context.CancellationToken).ConfigureAwait(false);
            Interlocked.Decrement(ref state.InFlight);

            if (Interlocked.Increment(ref state.Completed) == state.Total)
            {
                state.AllDone.TrySetResult();
            }
        }
    }

    [Fact]
    public async Task BatchPublish_InMemory_SupportsNativeBatch_And_RunsScopePerMessage()
    {
        const int count = 100;
        var tracker = new BatchScopeTracker { TargetCount = count };

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.Telemetry.Enabled = false;
                b.AddTransport<InMemoryTransport>("inmemory");
                b.AddConsumer<BatchTrackedConsumer>();
                b.ConfigureEndpoint<BatchTrackedConsumer>(e =>
                {
                    e.Name = "batch-scope-ep";
                    e.Transport = "inmemory";
                    e.ConcurrentMessageLimit = 1;
                });
            },
            s =>
            {
                s.AddSingleton(tracker);
                s.AddScoped<ScopedPerMessageTag>();
            });

        await host.StartAsync();

        var envBatch = host.Services.GetRequiredService<ITransportEnvelopeBatchPublisher>();
        Assert.True(envBatch.SupportsNativeBatch("inmemory"));

        var batchEndpoint = host.Services.GetRequiredService<IBatchPublishEndpoint>();
        var items = Enumerable.Range(0, count).Select(i => new OrderCreated($"ord-{i:D3}", i)).ToArray();
        await batchEndpoint.PublishBatch(items);

        await tracker.Done.Task.WaitAsync(TestAsync.SafetyTimeout);

        var seen = tracker.Seen.ToArray();
        Assert.Equal(count, seen.Length);
        Assert.Equal(items.Select(i => i.OrderId).ToArray(), seen.Select(x => x.OrderId).ToArray());
        Assert.Equal(count, seen.Select(x => x.ScopeId).Distinct().Count());
        Assert.Equal(count, tracker.Disposed.Count);

        await host.StopAsync();
    }

    [Fact]
    public async Task BatchPublish_InMemory_DuplicateMessageId_ThrowsAndDeliversNothing()
    {
        var tracker = new BatchScopeTracker { TargetCount = 1 };

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.Telemetry.Enabled = false;
                b.AddTransport<InMemoryTransport>("inmemory");
                b.AddConsumer<BatchTrackedConsumer>();
                b.ConfigureEndpoint<BatchTrackedConsumer>(e => e.ConcurrentMessageLimit = 1);
            },
            s =>
            {
                s.AddSingleton(tracker);
                s.AddScoped<ScopedPerMessageTag>();
            });

        await host.StartAsync();

        var batchEndpoint = host.Services.GetRequiredService<IBatchPublishEndpoint>();
        var items = new[]
        {
            new OrderCreated("o-1", 1m),
            new OrderCreated("o-2", 2m),
        };

        await Assert.ThrowsAsync<ArgumentException>(() =>
            batchEndpoint.PublishBatch(items, _ => new PublishOptions { MessageId = "same-id" }));

        Assert.Empty(tracker.Seen);

        await host.StopAsync();
    }

    [Fact]
    public async Task ConsumePipeline_MiddlewareOrder_And_LazyContextualEndpoints_Preserved()
    {
        var recorder = new MiddlewareRecorder();
        var downstreamTcs = TestAsync.NewTcs<MessageEnvelope>();

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.Telemetry.Enabled = false;
                b.AddTransport<InMemoryTransport>("inmemory");
                b.UseConsumeMiddleware<OuterTraceMiddleware>(ConsumeMiddlewarePosition.Outer);
                b.UseConsumeMiddleware<InnerTraceMiddleware>(ConsumeMiddlewarePosition.Innermost);
                b.AddConsumer<LazyEndpointsConsumer>();
                b.ConfigureEndpoint<LazyEndpointsConsumer>(e => e.ConcurrentMessageLimit = 1);
            },
            s =>
            {
                s.AddSingleton(recorder);
                s.AddSingleton(downstreamTcs);
            });

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await publisher.Publish(
            new OrderCreated("mw-1", 10m),
            new PublishOptions { MessageId = "root-msg-1", CorrelationId = "corr-mw" });

        var downstream = await downstreamTcs.Task.WaitAsync(TestAsync.SafetyTimeout);
        await recorder.Done.Task.WaitAsync(TestAsync.SafetyTimeout);

        Assert.Equal("corr-mw", downstream.CorrelationId);
        Assert.Equal("root-msg-1", downstream.CausationId);

        var events = recorder.Events.ToArray();
        Assert.Equal(
            [
                "outer:before",
                "inner:before",
                "consumer",
                "inner:after",
                "outer:after",
                "outer:before",
                "inner:before",
                "inner:after",
                "outer:after",
            ],
            events);

        await host.StopAsync();
    }

    [Fact]
    public async Task ConsumePipeline_AsyncConsumer_RespectsConcurrencyLimit()
    {
        var state = new ConcurrencyProbeState { Limit = 3, Total = 9 };

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.Telemetry.Enabled = false;
                b.AddTransport<InMemoryTransport>("inmemory");
                b.AddConsumer<AsyncConcurrencyConsumer>();
                b.ConfigureEndpoint<AsyncConcurrencyConsumer>(e =>
                {
                    e.Name = "async-conc-ep";
                    e.ConcurrentMessageLimit = 3;
                });
            },
            s => s.AddSingleton(state));

        await host.StartAsync();

        var batch = host.Services.GetRequiredService<IBatchPublishEndpoint>();
        var items = Enumerable.Range(0, 9).Select(i => new OrderCreated($"c-{i}", i)).ToArray();
        await batch.PublishBatch(items);

        await state.ReachedLimit.Task.WaitAsync(TestAsync.SafetyTimeout);
        state.Release.TrySetResult();
        await state.AllDone.Task.WaitAsync(TestAsync.SafetyTimeout);

        Assert.Equal(3, Volatile.Read(ref state.MaxObserved));

        await host.StopAsync();
    }

    private sealed class DoubleCallState
    {
        public int ConsumerCalls;
        public TaskCompletionSource Done { get; } = TestAsync.NewTcs();
    }

    private sealed class DoubleNextMiddleware : IConsumeMiddleware
    {
        public async Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
        {
            await next().ConfigureAwait(false);
            await next().ConfigureAwait(false);
        }
    }

    private sealed class CountingConsumer(DoubleCallState state) : IConsumer<OrderCreated>
    {
        public Task Consume(ConsumeContext<OrderCreated> context)
        {
            if (Interlocked.Increment(ref state.ConsumerCalls) == 2)
            {
                state.Done.TrySetResult();
            }

            return Task.CompletedTask;
        }
    }

    [Fact]
    public async Task ConsumePipeline_MiddlewareCallsNextTwice_InvokesConsumerTwiceWithoutException()
    {
        var state = new DoubleCallState();
        var dlq = new DeadLetterRecorder();

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.Telemetry.Enabled = false;
                b.AddTransport<InMemoryTransport>("inmemory");
                b.UseConsumeMiddleware<DoubleNextMiddleware>(ConsumeMiddlewarePosition.Outer);
                b.AddConsumer<CountingConsumer>();
                b.ConfigureEndpoint<CountingConsumer>(e =>
                {
                    e.Name = "double-next-ep";
                    e.ConcurrentMessageLimit = 1;
                });
                b.AddDeadLetterObserver<DeadLetterRecorder>();
            },
            s =>
            {
                s.AddSingleton(state);
                s.AddSingleton(dlq);
            });

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await publisher.Publish(new OrderCreated("dup-1", 10m));

        await state.Done.Task.WaitAsync(TestAsync.SafetyTimeout);
        Assert.Equal(2, Volatile.Read(ref state.ConsumerCalls));
        Assert.Empty(dlq.Contexts);

        await host.StopAsync();
    }

    private sealed class RetryMiddlewareState
    {
        public int InnerAttempts;
        public ConcurrentQueue<string> Events { get; } = new();
        public TaskCompletionSource Done { get; } = TestAsync.NewTcs();
    }

    private sealed class OuterRetryMiddleware(RetryMiddlewareState state) : IConsumeMiddleware
    {
        public async Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
        {
            try
            {
                state.Events.Enqueue("outer:try1");
                await next().ConfigureAwait(false);
            }
            catch (InvalidOperationException)
            {
                state.Events.Enqueue("outer:try2");
                await next().ConfigureAwait(false);
            }
        }
    }

    private sealed class InnerThrowOnceMiddleware(RetryMiddlewareState state) : IConsumeMiddleware
    {
        public async Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
        {
            var attempt = Interlocked.Increment(ref state.InnerAttempts);
            if (attempt == 1)
            {
                state.Events.Enqueue("inner:throw1");
                throw new InvalidOperationException("inner-once");
            }

            state.Events.Enqueue("inner:ok2");
            await next().ConfigureAwait(false);
        }
    }

    private sealed class RetryPipelineConsumer(RetryMiddlewareState state) : IConsumer<OrderCreated>
    {
        public Task Consume(ConsumeContext<OrderCreated> context)
        {
            state.Events.Enqueue("consumer");
            state.Done.TrySetResult();
            return Task.CompletedTask;
        }
    }

    [Fact]
    public async Task ConsumePipeline_OuterRetryWrappingInnerThrowOnce_RerunsInnerAndDoesNotBypassIt()
    {
        var state = new RetryMiddlewareState();

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.Telemetry.Enabled = false;
                b.AddTransport<InMemoryTransport>("inmemory");
                b.UseConsumeMiddleware<OuterRetryMiddleware>(ConsumeMiddlewarePosition.Outer);
                b.UseConsumeMiddleware<InnerThrowOnceMiddleware>(ConsumeMiddlewarePosition.Innermost);
                b.AddConsumer<RetryPipelineConsumer>();
                b.ConfigureEndpoint<RetryPipelineConsumer>(e =>
                {
                    e.Name = "retry-mw-ep";
                    e.ConcurrentMessageLimit = 1;
                });
            },
            s => s.AddSingleton(state));

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await publisher.Publish(new OrderCreated("mw-retry", 5m));

        await state.Done.Task.WaitAsync(TestAsync.SafetyTimeout);
        Assert.Equal(2, Volatile.Read(ref state.InnerAttempts));
        Assert.Equal(
            ["outer:try1", "inner:throw1", "outer:try2", "inner:ok2", "consumer"],
            state.Events.ToArray());

        await host.StopAsync();
    }

    private sealed class SyncThrowingTransport : IMessageTransport
    {
        public ITransportCapabilities Capabilities { get; } = new TransportCapabilities
        {
            PublisherConfirms = true,
            NativeDeadLettering = false,
            ConcurrentConsumers = true,
        };

        public ITransportPublisher Publisher { get; } = new SyncThrowingPublisher();
        public IEndpointProvisioner Provisioner { get; } = new NoopProvisioner();

        public Task Start(string transportName, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task Stop(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler) =>
            throw new NotSupportedException();
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        private sealed class SyncThrowingPublisher : ITransportPublisher
        {
            public Task<TransportPublishResult> Publish(MessageEnvelope envelope, CancellationToken cancellationToken = default) =>
                throw new InvalidOperationException("sync-publish-boom");

            public Task<TransportPublishResult> Send(MessageEnvelope envelope, string destination, CancellationToken cancellationToken = default) =>
                throw new InvalidOperationException("sync-send-boom");
        }

        private sealed class NoopProvisioner : IEndpointProvisioner
        {
            public Task Provision(EndpointDefinition endpoint, CancellationToken cancellationToken = default) => Task.CompletedTask;
        }
    }

    [Fact]
    public async Task PublishAndSend_NoTelemetry_SynchronousTransportException_ReturnsFaultedTask()
    {
        using var host = HostFactory.CreateHost(b =>
        {
            b.Telemetry.Enabled = false;
            b.AddTransport<SyncThrowingTransport>("throwing");
        });

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        Task? pubTask = null;
        Exception? pubSyncEx = null;
        try
        {
            pubTask = publisher.Publish(new OrderCreated("sync-pub", 1m));
        }
        catch (Exception ex)
        {
            pubSyncEx = ex;
        }

        Assert.Null(pubSyncEx);
        Assert.NotNull(pubTask);
        var pubEx = await Assert.ThrowsAsync<InvalidOperationException>(() => pubTask!);
        Assert.Equal("sync-publish-boom", pubEx.Message);

        var sendProvider = host.Services.GetRequiredService<ISendEndpointProvider>();
        var sendEndpoint = await sendProvider.GetSendEndpoint(new EndpointAddress("target-ep"));
        Task? sendTask = null;
        Exception? sendSyncEx = null;
        try
        {
            sendTask = sendEndpoint.Send(new OrderCreated("sync-send", 1m));
        }
        catch (Exception ex)
        {
            sendSyncEx = ex;
        }

        Assert.Null(sendSyncEx);
        Assert.NotNull(sendTask);
        var sendEx = await Assert.ThrowsAsync<InvalidOperationException>(() => sendTask!);
        Assert.Equal("sync-send-boom", sendEx.Message);

        await host.StopAsync();
    }

    private sealed class PermanentConsumerException() : Exception("permanent-consumer");
    private sealed class TransientDisposeException() : Exception("transient-dispose");

    private sealed class ThrowingDisposeDependency : IAsyncDisposable
    {
        public ValueTask DisposeAsync() => throw new TransientDisposeException();
    }

    private sealed class SyncFailingConsumer : IConsumer<OrderCreated>
    {
        private readonly ThrowingDisposeDependency _dep;

        public SyncFailingConsumer(ThrowingDisposeDependency dep) => _dep = dep;

        public Task Consume(ConsumeContext<OrderCreated> context)
        {
            GC.KeepAlive(_dep);
            throw new PermanentConsumerException();
        }
    }

    private sealed class AsyncFailingConsumer : IConsumer<OrderCreated>
    {
        private readonly ThrowingDisposeDependency _dep;

        public AsyncFailingConsumer(ThrowingDisposeDependency dep) => _dep = dep;

        public async Task Consume(ConsumeContext<OrderCreated> context)
        {
            GC.KeepAlive(_dep);
            await Task.Yield();
            throw new PermanentConsumerException();
        }
    }

    private sealed class RecordingClassifier(ConcurrentQueue<Type> seenTypes) : IErrorClassifier
    {
        public ErrorDisposition Classify(Exception exception)
        {
            seenTypes.Enqueue(exception.GetType());
            return exception switch
            {
                TransientDisposeException => ErrorDisposition.Transient,
                _ => ErrorDisposition.Permanent,
            };
        }
    }

    private sealed class DeadLetterRecorder : IDeadLetterObserver
    {
        public ConcurrentQueue<DeadLetterContext> Contexts { get; } = new();
        public TaskCompletionSource Done { get; } = TestAsync.NewTcs();

        public Task OnDeadLettering(DeadLetterContext context, CancellationToken cancellationToken)
        {
            Contexts.Enqueue(context);
            Done.TrySetResult();
            return Task.CompletedTask;
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task InvokeAttempt_PermanentConsumerFailurePlusTransientDisposeFailure_ClassifiesIdenticallyForSyncAndAsync(bool syncConsumer)
    {
        var seenTypes = new ConcurrentQueue<Type>();
        var dlq = new DeadLetterRecorder();

        using var host = HostFactory.CreateHost(
            b =>
            {
                b.Telemetry.Enabled = false;
                b.AddTransport<InMemoryTransport>("inmemory");
                b.UseErrorClassifier(new RecordingClassifier(seenTypes));
                b.AddDeadLetterObserver<DeadLetterRecorder>();
                if (syncConsumer)
                {
                    b.AddConsumer<SyncFailingConsumer>();
                    b.ConfigureEndpoint<SyncFailingConsumer>(e =>
                    {
                        e.Name = "sync-dispose-ep";
                        e.ConcurrentMessageLimit = 1;
                        e.Retry = new RetryPolicyOptions
                        {
                            MaxAttempts = 2,
                            InitialDelay = TimeSpan.Zero,
                            MaxDelay = TimeSpan.Zero,
                            JitterFactor = 0,
                        };
                    });
                }
                else
                {
                    b.AddConsumer<AsyncFailingConsumer>();
                    b.ConfigureEndpoint<AsyncFailingConsumer>(e =>
                    {
                        e.Name = "async-dispose-ep";
                        e.ConcurrentMessageLimit = 1;
                        e.Retry = new RetryPolicyOptions
                        {
                            MaxAttempts = 2,
                            InitialDelay = TimeSpan.Zero,
                            MaxDelay = TimeSpan.Zero,
                            JitterFactor = 0,
                        };
                    });
                }
            },
            s =>
            {
                s.AddScoped<ThrowingDisposeDependency>();
                s.AddSingleton(dlq);
            });

        await host.StartAsync();

        var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await publisher.Publish(new OrderCreated("disp-1", 1m));

        await dlq.Done.Task.WaitAsync(TestAsync.SafetyTimeout);
        var record = Assert.Single(dlq.Contexts);

        // Both sync and async branches follow await-using semantics: DisposeAsync failure overrides consumer exception.
        Assert.Equal(DeadLetterReason.RetriesExhausted, record.Reason);
        Assert.Equal(2, record.Attempts);
        Assert.Equal(
            [typeof(TransientDisposeException), typeof(TransientDisposeException)],
            seenTypes.ToArray());

        await host.StopAsync();
    }

    private sealed class ThrowingOnceScopeFactory(IServiceScopeFactory inner) : IServiceScopeFactory
    {
        private int _calls;

        public IServiceScope CreateScope()
        {
            if (Interlocked.Increment(ref _calls) == 1)
            {
                throw new TimeoutException("transient-scope-failure");
            }

            return inner.CreateScope();
        }
    }

    private sealed class AlwaysThrowingScopeFactory : IServiceScopeFactory
    {
        public IServiceScope CreateScope() => throw new ArgumentException("permanent-scope-failure");
    }

    private sealed class ScopeRecoveryConsumer(TaskCompletionSource done) : IConsumer<OrderCreated>
    {
        public Task Consume(ConsumeContext<OrderCreated> context)
        {
            done.TrySetResult();
            return Task.CompletedTask;
        }
    }

    [Fact]
    public async Task InvokeAttempt_CreateAsyncScopeThrowsTransientThenPermanent_GoesThroughClassifyRetryAndDeadLetter()
    {
        // Part 1: transient scope creation failure on attempt 1 is classified and retried to success.
        var recovered = TestAsync.NewTcs();
        var services1 = new ServiceCollection();
        services1.AddSingleton(recovered);
        services1.AddAsterMessaging(b =>
        {
            b.Telemetry.Enabled = false;
            b.AddTransport<InMemoryTransport>("inmemory");
            b.AddConsumer<ScopeRecoveryConsumer>();
            b.ConfigureEndpoint<ScopeRecoveryConsumer>(e =>
            {
                e.Name = "scope-retry-ep";
                e.ConcurrentMessageLimit = 1;
                e.Retry = new RetryPolicyOptions
                {
                    MaxAttempts = 2,
                    InitialDelay = TimeSpan.Zero,
                    MaxDelay = TimeSpan.Zero,
                    JitterFactor = 0,
                };
            });
        });
        services1.AddSingleton(sp => new MessagingRuntime(
            sp.GetRequiredService<MessagingRuntimeConfiguration>(),
            sp,
            new ThrowingOnceScopeFactory(sp.GetRequiredService<IServiceScopeFactory>())));

        await using (var sp1 = services1.BuildServiceProvider())
        {
            var hosted1 = sp1.GetRequiredService<IHostedService>();
            await hosted1.StartAsync(CancellationToken.None);

            var publisher1 = sp1.GetRequiredService<IPublishEndpoint>();
            await publisher1.Publish(new OrderCreated("scope-retry", 1m));
            await recovered.Task.WaitAsync(TestAsync.SafetyTimeout);

            await hosted1.StopAsync(CancellationToken.None);
        }

        // Part 2: permanent scope creation failure goes through Classify and NotifyDeadLetter.
        var dlq = new DeadLetterRecorder();
        var services2 = new ServiceCollection();
        services2.AddSingleton(recovered);
        services2.AddSingleton(dlq);
        services2.AddAsterMessaging(b =>
        {
            b.Telemetry.Enabled = false;
            b.AddTransport<InMemoryTransport>("inmemory");
            b.AddConsumer<ScopeRecoveryConsumer>();
            b.ConfigureEndpoint<ScopeRecoveryConsumer>(e =>
            {
                e.Name = "scope-dlq-ep";
                e.ConcurrentMessageLimit = 1;
                e.Retry = new RetryPolicyOptions
                {
                    MaxAttempts = 3,
                    InitialDelay = TimeSpan.Zero,
                    MaxDelay = TimeSpan.Zero,
                    JitterFactor = 0,
                };
            });
            b.AddDeadLetterObserver<DeadLetterRecorder>();
        });
        services2.AddSingleton(sp => new MessagingRuntime(
            sp.GetRequiredService<MessagingRuntimeConfiguration>(),
            sp,
            new AlwaysThrowingScopeFactory()));

        await using (var sp2 = services2.BuildServiceProvider())
        {
            var hosted2 = sp2.GetRequiredService<IHostedService>();
            await hosted2.StartAsync(CancellationToken.None);

            var publisher2 = sp2.GetRequiredService<IPublishEndpoint>();
            await publisher2.Publish(new OrderCreated("scope-dlq", 2m));

            await dlq.Done.Task.WaitAsync(TestAsync.SafetyTimeout);
            var deadLetter = Assert.Single(dlq.Contexts);
            Assert.Equal(DeadLetterReason.PermanentFailure, deadLetter.Reason);
            Assert.Equal(1, deadLetter.Attempts);

            await hosted2.StopAsync(CancellationToken.None);
        }
    }

    private sealed class NullElementBatchTransport : IMessageTransport
    {
        public TransportBatchResult?[] ReturnedArray { get; set; } = [];

        public ITransportCapabilities Capabilities { get; } = new TransportCapabilities
        {
            PublisherConfirms = true,
            NativeDeadLettering = false,
            ConcurrentConsumers = true,
        };

        public ITransportPublisher Publisher { get; }
        public IEndpointProvisioner Provisioner { get; } = new NoopProvisioner();

        public NullElementBatchTransport()
        {
            Publisher = new NullElementBatchPublisher(this);
        }

        public Task Start(string transportName, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task Stop(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler) =>
            throw new NotSupportedException();
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;

        private sealed class NullElementBatchPublisher(NullElementBatchTransport owner) : ITransportPublisher, ITransportBatchPublisher
        {
            public Task<TransportPublishResult> Publish(MessageEnvelope envelope, CancellationToken cancellationToken = default) =>
                throw new NotSupportedException();

            public Task<TransportPublishResult> Send(MessageEnvelope envelope, string destination, CancellationToken cancellationToken = default) =>
                throw new NotSupportedException();

            public Task<IReadOnlyList<TransportBatchResult>> PublishBatch(
                IReadOnlyList<TransportBatchItem> items,
                CancellationToken cancellationToken = default) =>
                Task.FromResult<IReadOnlyList<TransportBatchResult>>(owner.ReturnedArray!);
        }

        private sealed class NoopProvisioner : IEndpointProvisioner
        {
            public Task Provision(EndpointDefinition endpoint, CancellationToken cancellationToken = default) => Task.CompletedTask;
        }
    }

    [Fact]
    public async Task BatchPublish_NativeTransportReturnsArrayWithNullElement_DoesNotMutateTransportArray()
    {
        var transportArray = new TransportBatchResult?[]
        {
            new(new TransportPublishResult(Confirmed: true, Routed: true)),
            null,
        };

        using var host = HostFactory.CreateHost(b =>
        {
            b.Telemetry.Enabled = false;
            b.AddTransport<NullElementBatchTransport>("null-batch", t => t.ReturnedArray = transportArray);
        });

        await host.StartAsync();

        var batchEndpoint = host.Services.GetRequiredService<IBatchPublishEndpoint>();
        var items = new[]
        {
            new OrderCreated("ok", 1m),
            new OrderCreated("null-slot", 2m),
        };

        var ex = await Assert.ThrowsAsync<BatchPublishException>(() => batchEndpoint.PublishBatch(items));
        var failure = Assert.Single(ex.Failures);
        Assert.Equal(1, failure.Index);
        Assert.Null(transportArray[1]);

        await host.StopAsync();
    }

    [Fact]
    public async Task InMemory_PublishBatch_HomogeneousFanOut_SecondTargetQueueFull_CompletesWithoutDuplicates()
    {
        await using var transport = new InMemoryTransport { QueueCapacity = 2 };
        await transport.Start("inmemory");

        var contract = new MessageContractId("fanout.bounded", 1);
        var ep1 = new EndpointDefinition("ep-1", "inmemory", [contract], null, 1, null);
        var ep2 = new EndpointDefinition("ep-2", "inmemory", [contract], null, 1, null);
        await transport.Provisioner.Provision(ep1);
        await transport.Provisioner.Provision(ep2);

        static MessageEnvelope MakeEnv(string id) => new(
            MessageId: id,
            MessageType: "fanout.bounded",
            SchemaVersion: 1,
            ContentType: "application/json",
            CreatedAtUtc: new DateTimeOffset(2026, 12, 5, 0, 0, 0, TimeSpan.Zero),
            CorrelationId: null,
            CausationId: null,
            TraceParent: null,
            TenantId: null,
            PartitionKey: null,
            Headers: new Dictionary<string, string>(StringComparer.Ordinal),
            Body: "{}"u8.ToArray());

        // Pre-fill ep-2 (capacity = 2) so ep-1 has space (t = 0 succeeds) while ep-2 is full (t = 1 hits slow path).
        Assert.True((await transport.Publisher.Send(MakeEnv("prefill-1"), "ep-2")).Routed);
        Assert.True((await transport.Publisher.Send(MakeEnv("prefill-2"), "ep-2")).Routed);

        var batchPublisher = (ITransportBatchPublisher)transport.Publisher;
        var batchItems = new TransportBatchItem[]
        {
            new(MakeEnv("batch-0"), Destination: null),
            new(MakeEnv("batch-1"), Destination: null),
            new(MakeEnv("batch-2"), Destination: null),
        };

        var batchTask = batchPublisher.PublishBatch(batchItems);
        Assert.False(batchTask.IsCompleted);

        var ep1Seen = new ConcurrentQueue<string>();
        var ep2Seen = new ConcurrentQueue<string>();
        var ep1Done = TestAsync.NewTcs();
        var ep2Done = TestAsync.NewTcs();

        await using var c1 = transport.CreateConsumer(ep1, (m, _) =>
        {
            ep1Seen.Enqueue(m.Envelope.MessageId);
            if (ep1Seen.Count == 3)
            {
                ep1Done.TrySetResult();
            }

            return Task.CompletedTask;
        });

        await using var c2 = transport.CreateConsumer(ep2, (m, _) =>
        {
            ep2Seen.Enqueue(m.Envelope.MessageId);
            if (ep2Seen.Count == 5)
            {
                ep2Done.TrySetResult();
            }

            return Task.CompletedTask;
        });

        await c1.Start();
        await c2.Start();

        var results = await batchTask.WaitAsync(TestAsync.SafetyTimeout);
        Assert.Equal(3, results.Count);
        Assert.All(results, r => Assert.True(r.Result is { Confirmed: true, Routed: true }));

        await ep1Done.Task.WaitAsync(TestAsync.SafetyTimeout);
        await ep2Done.Task.WaitAsync(TestAsync.SafetyTimeout);

        Assert.Equal(["batch-0", "batch-1", "batch-2"], ep1Seen.ToArray());
        Assert.Equal(["prefill-1", "prefill-2", "batch-0", "batch-1", "batch-2"], ep2Seen.ToArray());

        await transport.Stop();
    }
}
