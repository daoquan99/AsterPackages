using System.Runtime.CompilerServices;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Mediator.Internal;

/// <summary>
/// One allocation per <c>Send</c> with N ≥ 1 behaviors (tech-design-p6-p9 §5.1, ADR-022). State is immutable, so
/// behaviors may call <c>next</c> repeatedly or concurrently; each tier's delegate is bound lazily to a dedicated
/// <c>NextK</c> method while tier K−1 runs. Tiers beyond 16 use a <see cref="PipelineFrame{TRequest, TResponse}"/>.
/// Instances are never pooled.
/// </summary>
internal sealed class PipelineInvocation<TRequest, TResponse>
    where TRequest : IRequest<TResponse>
{
    internal const int MaxBoundTiers = 16;

    private readonly TRequest _request;
    private readonly IServiceProvider _serviceProvider;
    private readonly RequestDispatcher<TRequest, TResponse> _dispatcher;
    private readonly CancellationToken _ct;

    public PipelineInvocation(
        TRequest request,
        IServiceProvider serviceProvider,
        RequestDispatcher<TRequest, TResponse> dispatcher,
        CancellationToken ct)
    {
        _request = request;
        _serviceProvider = serviceProvider;
        _dispatcher = dispatcher;
        _ct = ct;
    }

    /// <summary>Runs tier <paramref name="tier"/> (0-based behavior index; <c>tier == N</c> is the handler).</summary>
    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    public Task<TResponse> Invoke(int tier)
    {
        var behaviorTypes = _dispatcher.BehaviorTypes;
        if (tier >= behaviorTypes.Length)
        {
            var handler = (IRequestHandler<TRequest, TResponse>)_serviceProvider.GetRequiredService(_dispatcher.HandlerType);
            return handler.Handle(_request, _ct);
        }

        var behavior = (IPipelineBehavior<TRequest, TResponse>)_serviceProvider.GetRequiredService(behaviorTypes[tier]);
        return behavior.Handle(_request, CreateNext(tier + 1), _ct);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private RequestHandlerDelegate<TResponse> CreateNext(int tier) => tier switch
    {
        1 => Next1,
        2 => Next2,
        3 => Next3,
        4 => Next4,
        5 => Next5,
        6 => Next6,
        7 => Next7,
        8 => Next8,
        9 => Next9,
        10 => Next10,
        11 => Next11,
        12 => Next12,
        13 => Next13,
        14 => Next14,
        15 => Next15,
        16 => Next16,
        _ => new PipelineFrame<TRequest, TResponse>(this, tier).Next,
    };

    private Task<TResponse> Next1() => Invoke(1);

    private Task<TResponse> Next2() => Invoke(2);

    private Task<TResponse> Next3() => Invoke(3);

    private Task<TResponse> Next4() => Invoke(4);

    private Task<TResponse> Next5() => Invoke(5);

    private Task<TResponse> Next6() => Invoke(6);

    private Task<TResponse> Next7() => Invoke(7);

    private Task<TResponse> Next8() => Invoke(8);

    private Task<TResponse> Next9() => Invoke(9);

    private Task<TResponse> Next10() => Invoke(10);

    private Task<TResponse> Next11() => Invoke(11);

    private Task<TResponse> Next12() => Invoke(12);

    private Task<TResponse> Next13() => Invoke(13);

    private Task<TResponse> Next14() => Invoke(14);

    private Task<TResponse> Next15() => Invoke(15);

    private Task<TResponse> Next16() => Invoke(16);
}

/// <summary>Fallback tier binding for pipelines deeper than <see cref="PipelineInvocation{TRequest, TResponse}.MaxBoundTiers"/>.</summary>
internal sealed class PipelineFrame<TRequest, TResponse>(PipelineInvocation<TRequest, TResponse> invocation, int tier)
    where TRequest : IRequest<TResponse>
{
    public Task<TResponse> Next() => invocation.Invoke(tier);
}
