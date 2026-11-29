using Aster.Mediator.Internal;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Mediator.Tests;

public sealed class SendTests
{
    public sealed record PingReq(string Message) : IRequest<string>;

    public sealed class PingReqHandler : IRequestHandler<PingReq, string>
    {
        public Task<string> Handle(PingReq request, CancellationToken ct) =>
            Task.FromResult($"pong:{request.Message}");
    }

    public sealed record NoResponseReq(List<string> Sink) : IRequest;

    public sealed class NoResponseReqHandler : IRequestHandler<NoResponseReq>
    {
        public Task<Unit> Handle(NoResponseReq request, CancellationToken ct)
        {
            request.Sink.Add("executed");
            return Unit.Task;
        }
    }

    public sealed record ThrowingReq(Exception ToThrow, bool ThrowSynchronously) : IRequest<string>;

    public sealed class ThrowingReqHandler : IRequestHandler<ThrowingReq, string>
    {
        public Task<string> Handle(ThrowingReq request, CancellationToken ct)
        {
            if (request.ThrowSynchronously)
            {
                throw request.ToThrow;
            }

            return ThrowAsync(request.ToThrow);
        }

        private static async Task<string> ThrowAsync(Exception ex)
        {
            await Task.Yield();
            throw ex;
        }
    }

    public sealed record TokenCaptureReq(List<CancellationToken> Captured) : IRequest<Unit>;

    public sealed class TokenCaptureHandler : IRequestHandler<TokenCaptureReq, Unit>
    {
        public Task<Unit> Handle(TokenCaptureReq request, CancellationToken ct)
        {
            request.Captured.Add(ct);
            return Unit.Task;
        }
    }

    public sealed class TokenCaptureBehavior<TRequest, TResponse> : IPipelineBehavior<TRequest, TResponse>
        where TRequest : IRequest<TResponse>
    {
        public Task<TResponse> Handle(TRequest request, RequestHandlerDelegate<TResponse> next, CancellationToken ct)
        {
            if (request is TokenCaptureReq capture)
            {
                capture.Captured.Add(ct);
            }

            return next();
        }
    }

    public sealed class ScopedDependency
    {
        public Guid InstanceId { get; } = Guid.NewGuid();
    }

    public sealed record ScopedReq : IRequest<Guid>;

    public sealed class ScopedReqHandler(ScopedDependency dependency) : IRequestHandler<ScopedReq, Guid>
    {
        public Task<Guid> Handle(ScopedReq request, CancellationToken ct) =>
            Task.FromResult(dependency.InstanceId);
    }

    public sealed record MissingReq : IRequest<string>;

    public sealed record ConcurrentCacheReq(int Id) : IRequest<int>;

    public sealed class ConcurrentCacheReqHandler : IRequestHandler<ConcurrentCacheReq, int>
    {
        public Task<int> Handle(ConcurrentCacheReq request, CancellationToken ct) =>
            Task.FromResult(request.Id);
    }

    [Fact]
    public async Task Send_NullRequest_ThrowsArgumentNull()
    {
        var services = new ServiceCollection();
        services.AddAsterMediator(_ => { });

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();

        await Assert.ThrowsAsync<ArgumentNullException>(() => sender.Send<string>(null!));
    }

    [Fact]
    public async Task Send_NoHandler_ThrowsInvalidOperationWithRequestFullName()
    {
        var services = new ServiceCollection();
        services.AddAsterMediator(o => o.RegisterServicesFromAssemblyContaining<PingReqHandler>());

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();

        var task = sender.Send(new MissingReq());
        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => task);
        Assert.Contains("No handler", ex.Message, StringComparison.Ordinal);
        Assert.Contains(typeof(MissingReq).FullName!, ex.Message, StringComparison.Ordinal);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task Send_HandlerThrows_SameExceptionInstanceNotWrapped(bool throwSynchronously)
    {
        var services = new ServiceCollection();
        services.AddAsterMediator(o => o.RegisterServicesFromAssemblyContaining<ThrowingReqHandler>());

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();

        var expected = new InvalidDataException("exact-boom");
        var task = sender.Send(new ThrowingReq(expected, throwSynchronously));
        var actual = await Assert.ThrowsAsync<InvalidDataException>(() => task);

        Assert.Same(expected, actual);
    }

    [Fact]
    public async Task Send_ResponseTypeMismatch_ThrowsInvalidOperation()
    {
        var services = new ServiceCollection();
        services.AddAsterMediator(o => o.RegisterServicesFromAssemblyContaining<PingReqHandler>());

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();

        IRequest<object> widened = new PingReq("hi");
        var task = sender.Send(widened);
        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => task);
        Assert.Contains("Response type mismatch", ex.Message, StringComparison.Ordinal);
        Assert.Contains(typeof(PingReq).FullName!, ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Send_NoResponseRequest_ReturnsUnit()
    {
        var services = new ServiceCollection();
        services.AddAsterMediator(o => o.RegisterServicesFromAssemblyContaining<NoResponseReqHandler>());

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();

        var sink = new List<string>();
        var result = await sender.Send(new NoResponseReq(sink));

        Assert.Equal(Unit.Value, result);
        Assert.Equal(["executed"], sink);
    }

    [Fact]
    public async Task Send_PreCancelledToken_ThrowsBeforeAnyBehaviorOrHandler()
    {
        var services = new ServiceCollection();
        services.AddAsterMediator(o =>
        {
            o.RegisterServicesFromAssemblyContaining<TokenCaptureHandler>();
            o.AddOpenBehavior(typeof(TokenCaptureBehavior<,>));
        });

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();

        using var cts = new CancellationTokenSource();
        cts.Cancel();

        var captured = new List<CancellationToken>();
        await Assert.ThrowsAsync<OperationCanceledException>(() =>
            sender.Send(new TokenCaptureReq(captured), cts.Token));

        Assert.Empty(captured);
    }

    [Fact]
    public async Task Send_CancellationToken_FlowsToHandlerAndEveryBehavior()
    {
        var services = new ServiceCollection();
        services.AddAsterMediator(o =>
        {
            o.RegisterServicesFromAssemblyContaining<TokenCaptureHandler>();
            o.AddOpenBehavior(typeof(TokenCaptureBehavior<,>));
        });

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();

        using var cts = new CancellationTokenSource();
        var captured = new List<CancellationToken>();
        await sender.Send(new TokenCaptureReq(captured), cts.Token);

        Assert.Equal(2, captured.Count);
        Assert.All(captured, t => Assert.Equal(cts.Token, t));
    }

    [Fact]
    public async Task Send_ScopedDependency_DifferentScopesGetDifferentInstances()
    {
        var services = new ServiceCollection();
        services.AddScoped<ScopedDependency>();
        services.AddAsterMediator(o => o.RegisterServicesFromAssemblyContaining<ScopedReqHandler>());

        await using var provider = services.BuildServiceProvider();

        Guid scope1First;
        Guid scope1Second;
        using (var scope1 = provider.CreateScope())
        {
            var sender = scope1.ServiceProvider.GetRequiredService<ISender>();
            scope1First = await sender.Send(new ScopedReq());
            scope1Second = await sender.Send(new ScopedReq());
        }

        Guid scope2Value;
        using (var scope2 = provider.CreateScope())
        {
            var sender = scope2.ServiceProvider.GetRequiredService<ISender>();
            scope2Value = await sender.Send(new ScopedReq());
        }

        Assert.Equal(scope1First, scope1Second);
        Assert.NotEqual(scope1First, scope2Value);
    }

    [Fact]
    public async Task Send_RepeatedCalls_WrapperBuiltOncePerRequestType()
    {
        var services = new ServiceCollection();
        services.AddAsterMediator(o => o.RegisterServicesFromAssemblyContaining<PingReqHandler>());

        await using var provider = services.BuildServiceProvider();
        var cache = provider.GetRequiredService<MediatorDispatchCache>();
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();

        Assert.Equal(0, cache.WrapperBuildCount);
        Assert.Equal("pong:0", await sender.Send(new PingReq("0")));
        var afterFirst = cache.WrapperBuildCount;
        Assert.Equal(1, afterFirst);

        for (var i = 1; i <= 1000; i++)
        {
            Assert.Equal("pong:hit", await sender.Send(new PingReq("hit")));
        }

        Assert.Equal(afterFirst, cache.WrapperBuildCount);
    }

    [Fact]
    public async Task Send_CalledConcurrently_BuildsWrapperExactlyOnce()
    {
        var services = new ServiceCollection();
        services.AddAsterMediator(o => o.RegisterServicesFromAssemblyContaining<ConcurrentCacheReqHandler>());

        await using var provider = services.BuildServiceProvider();
        var cache = provider.GetRequiredService<MediatorDispatchCache>();

        const int concurrency = 32;
        var readyCount = 0;
        var allReady = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var startGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var tasks = new Task<int>[concurrency];
        for (var i = 0; i < concurrency; i++)
        {
            var index = i;
            tasks[i] = Task.Run(async () =>
            {
                if (Interlocked.Increment(ref readyCount) == concurrency)
                {
                    allReady.TrySetResult();
                }

                await startGate.Task.WaitAsync(TimeSpan.FromSeconds(10));
                using var scope = provider.CreateScope();
                var sender = scope.ServiceProvider.GetRequiredService<ISender>();
                return await sender.Send(new ConcurrentCacheReq(index));
            });
        }

        await allReady.Task.WaitAsync(TimeSpan.FromSeconds(10));
        startGate.TrySetResult();

        var results = await Task.WhenAll(tasks).WaitAsync(TimeSpan.FromSeconds(10));

        Assert.Equal(1, cache.WrapperBuildCount);
        for (var i = 0; i < concurrency; i++)
        {
            Assert.Equal(i, results[i]);
        }
    }
}
