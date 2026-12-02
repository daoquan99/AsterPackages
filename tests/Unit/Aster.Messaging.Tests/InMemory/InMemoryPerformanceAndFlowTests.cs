using System.Collections.Concurrent;
using Aster.Messaging;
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
}
