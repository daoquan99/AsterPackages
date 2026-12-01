using Aster.Mediator.Internal;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Mediator.Tests.HotPath;

/// <summary>
/// Behavioral guarantees of the allocation-optimised request pipeline (tech-design-p6-p9 §5.1, test-plan §5.1).
/// </summary>
public sealed class PipelineInvocationTests
{
    public sealed class PipelineProbe
    {
        private int _handlerCalls;
        private int _handlerConstructed;
        private int _innerBehaviorCalls;

        public int HandlerCalls => Volatile.Read(ref _handlerCalls);

        public int HandlerConstructed => Volatile.Read(ref _handlerConstructed);

        public int InnerBehaviorCalls => Volatile.Read(ref _innerBehaviorCalls);

        public TaskCompletionSource Gate { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public List<string> Log { get; } = [];

        public List<int> SeenValues { get; } = [];

        public RequestHandlerDelegate<int>? StoredNext { get; set; }

        public bool Tier17CallsNextTwice { get; set; }

        public void OnHandlerConstructed() => Interlocked.Increment(ref _handlerConstructed);

        public void OnHandlerCalled() => Interlocked.Increment(ref _handlerCalls);

        public void OnInnerBehaviorCalled() => Interlocked.Increment(ref _innerBehaviorCalls);

        public void Record(string entry)
        {
            lock (Log)
            {
                Log.Add(entry);
            }
        }
    }

    // ---- Next twice / concurrently ----
    public sealed record TwiceReq(int Value) : IRequest<int>;

    public sealed class TwiceReqHandler : IRequestHandler<TwiceReq, int>
    {
        private readonly PipelineProbe _probe;

        public TwiceReqHandler(PipelineProbe? probe = null)
        {
            _probe = probe ?? new PipelineProbe();
            _probe.OnHandlerConstructed();
        }

        public Task<int> Handle(TwiceReq request, CancellationToken ct)
        {
            _probe.OnHandlerCalled();
            return Task.FromResult(request.Value * 10 + _probe.HandlerCalls);
        }
    }

    public sealed class CallsNextTwiceBehavior : IPipelineBehavior<TwiceReq, int>
    {
        public async Task<int> Handle(TwiceReq request, RequestHandlerDelegate<int> next, CancellationToken ct)
        {
            var first = await next();
            var second = await next();
            return first * 1000 + second;
        }
    }

    public sealed class CountingInnerBehavior : IPipelineBehavior<TwiceReq, int>
    {
        private readonly PipelineProbe _probe;

        public CountingInnerBehavior(PipelineProbe? probe = null) => _probe = probe ?? new PipelineProbe();

        public Task<int> Handle(TwiceReq request, RequestHandlerDelegate<int> next, CancellationToken ct)
        {
            _probe.OnInnerBehaviorCalled();
            return next();
        }
    }

    public sealed record ConcurrentNextReq(int Value) : IRequest<int>;

    public sealed class ConcurrentNextReqHandler : IRequestHandler<ConcurrentNextReq, int>
    {
        private readonly PipelineProbe _probe;

        public ConcurrentNextReqHandler(PipelineProbe? probe = null) => _probe = probe ?? new PipelineProbe();

        public async Task<int> Handle(ConcurrentNextReq request, CancellationToken ct)
        {
            _probe.OnHandlerCalled();
            await _probe.Gate.Task.WaitAsync(TimeSpan.FromSeconds(10), ct);
            return request.Value;
        }
    }

    public sealed class CallsNextConcurrentlyBehavior : IPipelineBehavior<ConcurrentNextReq, int>
    {
        private readonly PipelineProbe _probe;

        public CallsNextConcurrentlyBehavior(PipelineProbe? probe = null) => _probe = probe ?? new PipelineProbe();

        public async Task<int> Handle(ConcurrentNextReq request, RequestHandlerDelegate<int> next, CancellationToken ct)
        {
            var first = next();
            var second = next();
            Assert.False(first.IsCompleted);
            Assert.False(second.IsCompleted);
            _probe.Gate.TrySetResult();
            var results = await Task.WhenAll(first, second);
            return results[0] + results[1];
        }
    }

    public sealed class PassThroughInner<TRequest, TResponse> : IPipelineBehavior<TRequest, TResponse>
        where TRequest : IRequest<TResponse>
    {
        public Task<TResponse> Handle(TRequest request, RequestHandlerDelegate<TResponse> next, CancellationToken ct) => next();
    }

    // ---- Short circuit ----
    public sealed record ShortCircuitReq(int Value) : IRequest<int>;

    public sealed class ShortCircuitReqHandler : IRequestHandler<ShortCircuitReq, int>
    {
        private readonly PipelineProbe _probe;

        public ShortCircuitReqHandler(PipelineProbe? probe = null)
        {
            _probe = probe ?? new PipelineProbe();
            _probe.OnHandlerConstructed();
        }

        public Task<int> Handle(ShortCircuitReq request, CancellationToken ct)
        {
            _probe.OnHandlerCalled();
            return Task.FromResult(-1);
        }
    }

    public sealed class ShortCircuitBehavior : IPipelineBehavior<ShortCircuitReq, int>
    {
        public Task<int> Handle(ShortCircuitReq request, RequestHandlerDelegate<int> next, CancellationToken ct) =>
            Task.FromResult(request.Value + 7);
    }

    // ---- Stored next ----
    public sealed record StoredNextReq(int Value) : IRequest<int>;

    public sealed class StoredNextReqHandler : IRequestHandler<StoredNextReq, int>
    {
        private readonly PipelineProbe _probe;

        public StoredNextReqHandler(PipelineProbe? probe = null) => _probe = probe ?? new PipelineProbe();

        public Task<int> Handle(StoredNextReq request, CancellationToken ct)
        {
            lock (_probe.SeenValues)
            {
                _probe.SeenValues.Add(request.Value);
            }

            return Task.FromResult(request.Value);
        }
    }

    public sealed class StoresNextBehavior : IPipelineBehavior<StoredNextReq, int>
    {
        private readonly PipelineProbe _probe;

        public StoresNextBehavior(PipelineProbe? probe = null) => _probe = probe ?? new PipelineProbe();

        public Task<int> Handle(StoredNextReq request, RequestHandlerDelegate<int> next, CancellationToken ct)
        {
            _probe.StoredNext ??= next;
            return next();
        }
    }

    // ---- Seventeen behaviors (frame fallback beyond 16 tiers) ----
    public sealed record SeventeenReq(int Value) : IRequest<int>;

    public sealed class SeventeenReqHandler : IRequestHandler<SeventeenReq, int>
    {
        private readonly PipelineProbe _probe;

        public SeventeenReqHandler(PipelineProbe? probe = null) => _probe = probe ?? new PipelineProbe();

        public Task<int> Handle(SeventeenReq request, CancellationToken ct)
        {
            _probe.Record("handler");
            return Task.FromResult(request.Value);
        }
    }

    public abstract class OrderedBehavior : IPipelineBehavior<SeventeenReq, int>
    {
        private readonly PipelineProbe _probe;
        private readonly int _index;

        protected OrderedBehavior(PipelineProbe probe, int index)
        {
            _probe = probe ?? new PipelineProbe();
            _index = index;
        }

        public async Task<int> Handle(SeventeenReq request, RequestHandlerDelegate<int> next, CancellationToken ct)
        {
            _probe.Record($"before:{_index}");
            var result = await next();
            if (_index == 17 && _probe.Tier17CallsNextTwice)
            {
                result += await next();
            }

            _probe.Record($"after:{_index}");
            return result;
        }
    }

    public sealed class Ordered01(PipelineProbe? p = null) : OrderedBehavior(p ?? new PipelineProbe(), 1);

    public sealed class Ordered02(PipelineProbe? p = null) : OrderedBehavior(p ?? new PipelineProbe(), 2);

    public sealed class Ordered03(PipelineProbe? p = null) : OrderedBehavior(p ?? new PipelineProbe(), 3);

    public sealed class Ordered04(PipelineProbe? p = null) : OrderedBehavior(p ?? new PipelineProbe(), 4);

    public sealed class Ordered05(PipelineProbe? p = null) : OrderedBehavior(p ?? new PipelineProbe(), 5);

    public sealed class Ordered06(PipelineProbe? p = null) : OrderedBehavior(p ?? new PipelineProbe(), 6);

    public sealed class Ordered07(PipelineProbe? p = null) : OrderedBehavior(p ?? new PipelineProbe(), 7);

    public sealed class Ordered08(PipelineProbe? p = null) : OrderedBehavior(p ?? new PipelineProbe(), 8);

    public sealed class Ordered09(PipelineProbe? p = null) : OrderedBehavior(p ?? new PipelineProbe(), 9);

    public sealed class Ordered10(PipelineProbe? p = null) : OrderedBehavior(p ?? new PipelineProbe(), 10);

    public sealed class Ordered11(PipelineProbe? p = null) : OrderedBehavior(p ?? new PipelineProbe(), 11);

    public sealed class Ordered12(PipelineProbe? p = null) : OrderedBehavior(p ?? new PipelineProbe(), 12);

    public sealed class Ordered13(PipelineProbe? p = null) : OrderedBehavior(p ?? new PipelineProbe(), 13);

    public sealed class Ordered14(PipelineProbe? p = null) : OrderedBehavior(p ?? new PipelineProbe(), 14);

    public sealed class Ordered15(PipelineProbe? p = null) : OrderedBehavior(p ?? new PipelineProbe(), 15);

    public sealed class Ordered16(PipelineProbe? p = null) : OrderedBehavior(p ?? new PipelineProbe(), 16);

    public sealed class Ordered17(PipelineProbe? p = null) : OrderedBehavior(p ?? new PipelineProbe(), 17);

    // ---- Faults ----
    public sealed record SyncThrowReq(int Value) : IRequest<int>;

    public sealed class SyncThrowReqHandler : IRequestHandler<SyncThrowReq, int>
    {
        public Task<int> Handle(SyncThrowReq request, CancellationToken ct) =>
            throw new InvalidOperationException("sync-throw");
    }

    public sealed record OnceBuiltReq(int Value) : IRequest<int>;

    public sealed class OnceBuiltReqHandler : IRequestHandler<OnceBuiltReq, int>
    {
        public Task<int> Handle(OnceBuiltReq request, CancellationToken ct) => Task.FromResult(request.Value);
    }

    private static ServiceProvider Build(PipelineProbe probe, Action<AsterMediatorOptions> configure)
    {
        var services = new ServiceCollection();
        services.AddSingleton(probe);
        services.AddAsterMediator(o =>
        {
            o.RegisterServicesFromAssemblyContaining<PipelineInvocationTests>();
            configure(o);
        });
        return services.BuildServiceProvider();
    }

    [Fact]
    public async Task Behavior_CallsNextTwice_InnerPipelineRunsTwice()
    {
        var probe = new PipelineProbe();
        await using var provider = Build(probe, o =>
        {
            o.AddBehavior<CallsNextTwiceBehavior>();
            o.AddBehavior<CountingInnerBehavior>();
        });
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();

        var result = await sender.Send(new TwiceReq(4));

        Assert.Equal(2, probe.HandlerCalls);
        Assert.Equal(2, probe.InnerBehaviorCalls);
        Assert.Equal(2, probe.HandlerConstructed);
        Assert.Equal(41 * 1000 + 42, result);
    }

    [Fact]
    public async Task Behavior_CallsNextConcurrently_BothComplete()
    {
        var probe = new PipelineProbe();
        await using var provider = Build(probe, o =>
        {
            o.AddBehavior<CallsNextConcurrentlyBehavior>();
            o.AddOpenBehavior(typeof(PassThroughInner<,>));
        });
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();

        var result = await sender.Send(new ConcurrentNextReq(21)).WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal(42, result);
        Assert.Equal(2, probe.HandlerCalls);
    }

    [Fact]
    public async Task Behavior_ShortCircuit_HandlerNotResolved()
    {
        var probe = new PipelineProbe();
        await using var provider = Build(probe, o =>
        {
            o.AddBehavior<ShortCircuitBehavior>();
            o.AddOpenBehavior(typeof(PassThroughInner<,>));
        });
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();

        var result = await sender.Send(new ShortCircuitReq(1));

        Assert.Equal(8, result);
        Assert.Equal(0, probe.HandlerConstructed);
        Assert.Equal(0, probe.HandlerCalls);
    }

    [Fact]
    public async Task Behavior_StoresNextAndCallsAfterCompletion_StillCorrectRequest()
    {
        var probe = new PipelineProbe();
        await using var provider = Build(probe, o =>
        {
            o.AddBehavior<StoresNextBehavior>();
            o.AddOpenBehavior(typeof(PassThroughInner<,>));
        });
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();

        Assert.Equal(1, await sender.Send(new StoredNextReq(1)));
        Assert.Equal(2, await sender.Send(new StoredNextReq(2)));

        var stored = Assert.IsType<RequestHandlerDelegate<int>>(probe.StoredNext);
        Assert.Equal(1, await stored());
        Assert.Equal([1, 2, 1], probe.SeenValues);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task SeventeenBehaviors_OrderPreserved(bool tier17CallsNextTwice)
    {
        var probe = new PipelineProbe { Tier17CallsNextTwice = tier17CallsNextTwice };
        await using var provider = Build(probe, o => o
            .AddBehavior<Ordered01>().AddBehavior<Ordered02>().AddBehavior<Ordered03>().AddBehavior<Ordered04>()
            .AddBehavior<Ordered05>().AddBehavior<Ordered06>().AddBehavior<Ordered07>().AddBehavior<Ordered08>()
            .AddBehavior<Ordered09>().AddBehavior<Ordered10>().AddBehavior<Ordered11>().AddBehavior<Ordered12>()
            .AddBehavior<Ordered13>().AddBehavior<Ordered14>().AddBehavior<Ordered15>().AddBehavior<Ordered16>()
            .AddBehavior<Ordered17>());
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();

        var result = await sender.Send(new SeventeenReq(5));

        var expected = new List<string>();
        for (var i = 1; i <= 17; i++)
        {
            expected.Add($"before:{i}");
        }

        expected.Add("handler");
        if (tier17CallsNextTwice)
        {
            expected.Add("handler");
        }

        for (var i = 17; i >= 1; i--)
        {
            expected.Add($"after:{i}");
        }

        Assert.Equal(expected, probe.Log);
        Assert.Equal(tier17CallsNextTwice ? 10 : 5, result);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Send_NullRequest_FaultedTask_NotSyncThrow(bool withBehaviors)
    {
        await using var provider = Build(new PipelineProbe(), o =>
        {
            if (withBehaviors)
            {
                o.AddOpenBehavior(typeof(PassThroughInner<,>));
            }
        });
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();

        var task = sender.Send<int>(null!);

        Assert.True(task.IsFaulted);
        await Assert.ThrowsAsync<ArgumentNullException>(() => task);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Send_CancelledToken_CanceledTask(bool withBehaviors)
    {
        await using var provider = Build(new PipelineProbe(), o =>
        {
            if (withBehaviors)
            {
                o.AddOpenBehavior(typeof(PassThroughInner<,>));
            }
        });
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();
        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();

        var task = sender.Send(new OnceBuiltReq(1), cts.Token);

        Assert.True(task.IsCanceled);
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => task);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Handler_SyncThrow_FaultedTask(bool withBehaviors)
    {
        await using var provider = Build(new PipelineProbe(), o =>
        {
            if (withBehaviors)
            {
                o.AddOpenBehavior(typeof(PassThroughInner<,>));
            }
        });
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();

        var task = sender.Send(new SyncThrowReq(1));

        Assert.True(task.IsFaulted);
        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => task);
        Assert.Equal("sync-throw", ex.Message);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task WrapperBuiltOncePerKey_ConcurrentFirstCalls(bool withBehaviors)
    {
        await using var provider = Build(new PipelineProbe(), o =>
        {
            if (withBehaviors)
            {
                o.AddOpenBehavior(typeof(PassThroughInner<,>));
            }
        });
        var cache = provider.GetRequiredService<MediatorDispatchCache>();

        const int concurrency = 32;
        using var barrier = new Barrier(concurrency);
        var threads = new Thread[concurrency];
        var results = new int[concurrency];
        var failures = new Exception?[concurrency];
        for (var i = 0; i < concurrency; i++)
        {
            var index = i;
            threads[i] = new Thread(() =>
            {
                try
                {
                    using var scope = provider.CreateScope();
                    var sender = scope.ServiceProvider.GetRequiredService<ISender>();
                    barrier.SignalAndWait(TimeSpan.FromSeconds(10));
                    results[index] = sender.Send(new OnceBuiltReq(index)).GetAwaiter().GetResult();
                }
                catch (Exception ex)
                {
                    failures[index] = ex;
                }
            });
            threads[i].Start();
        }

        foreach (var thread in threads)
        {
            Assert.True(thread.Join(TimeSpan.FromSeconds(30)));
        }

        Assert.All(failures, Assert.Null);
        Assert.Equal(1, cache.WrapperBuildCount);
        for (var i = 0; i < concurrency; i++)
        {
            Assert.Equal(i, results[i]);
        }

        using var lateScope = provider.CreateScope();
        Assert.Equal(7, await lateScope.ServiceProvider.GetRequiredService<ISender>().Send(new OnceBuiltReq(7)));
        Assert.Equal(1, cache.WrapperBuildCount);
    }
}
