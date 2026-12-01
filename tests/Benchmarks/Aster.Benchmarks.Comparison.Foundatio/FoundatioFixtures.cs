using Aster.Mediator;
using Foundatio.Mediator;

[assembly: MediatorConfiguration(
    HandlerLifetime = MediatorLifetime.Transient,
    MiddlewareLifetime = MediatorLifetime.Transient)]

namespace Aster.Benchmarks.Comparison.Foundatio;

/// <summary>
/// Per-container invocation counter for <c>Aster.Benchmarks.Comparison.Foundatio</c>.
/// Instance tracking is enabled only during <c>[GlobalSetup]</c> verification.
/// </summary>
public sealed class FoundatioBenchCounter
{
    private object? _previousHandler;
    private object? _lastHandler;
    private object? _previousBehaviorOne;
    private object? _lastBehaviorOne;
    private object? _previousBehaviorTwo;
    private object? _lastBehaviorTwo;

    private long _handlerCount;
    private long _behaviorOneCount;
    private long _behaviorTwoCount;
    private long _notificationOneCount;
    private long _notificationTwoCount;

    public long HandlerCount => _handlerCount;
    public long BehaviorOneCount => _behaviorOneCount;
    public long BehaviorTwoCount => _behaviorTwoCount;
    public long NotificationOneCount => _notificationOneCount;
    public long NotificationTwoCount => _notificationTwoCount;
    public bool TrackInstances { get; set; }

    public bool SawDistinctHandlers =>
        _previousHandler is not null && _lastHandler is not null && !ReferenceEquals(_previousHandler, _lastHandler);

    public bool SawDistinctBehaviorOne =>
        _previousBehaviorOne is not null && _lastBehaviorOne is not null && !ReferenceEquals(_previousBehaviorOne, _lastBehaviorOne);

    public bool SawDistinctBehaviorTwo =>
        _previousBehaviorTwo is not null && _lastBehaviorTwo is not null && !ReferenceEquals(_previousBehaviorTwo, _lastBehaviorTwo);

    public void RecordHandler(object instance)
    {
        _handlerCount++;
        if (TrackInstances)
        {
            _previousHandler = _lastHandler;
            _lastHandler = instance;
        }
    }

    public void RecordBehaviorOne(object instance)
    {
        _behaviorOneCount++;
        if (TrackInstances)
        {
            _previousBehaviorOne = _lastBehaviorOne;
            _lastBehaviorOne = instance;
        }
    }

    public void RecordBehaviorTwo(object instance)
    {
        _behaviorTwoCount++;
        if (TrackInstances)
        {
            _previousBehaviorTwo = _lastBehaviorTwo;
            _lastBehaviorTwo = instance;
        }
    }

    public void RecordNotificationOne() => _notificationOneCount++;

    public void RecordNotificationTwo() => _notificationTwoCount++;

    public void Reset()
    {
        _handlerCount = 0;
        _behaviorOneCount = 0;
        _behaviorTwoCount = 0;
        _notificationOneCount = 0;
        _notificationTwoCount = 0;
        _previousHandler = null;
        _lastHandler = null;
        _previousBehaviorOne = null;
        _lastBehaviorOne = null;
        _previousBehaviorTwo = null;
        _lastBehaviorTwo = null;
    }
}

// Baseline ASTER generated fixtures are deliberately named *Processor (not *Handler/*Consumer)
// and annotated [FoundatioIgnore] so Foundatio's convention scanner never discovers them (ADR-024 §3).
public sealed record AsterFoundatioBenchRequest(int Value) : Aster.Mediator.IRequest<int>;

[FoundatioIgnore]
public sealed class AsterFoundatioBenchRequestProcessor(FoundatioBenchCounter counter)
    : Aster.Mediator.IRequestHandler<AsterFoundatioBenchRequest, int>
{
    public Task<int> Handle(AsterFoundatioBenchRequest request, CancellationToken ct)
    {
        counter.RecordHandler(this);
        return Task.FromResult(request.Value + 1);
    }
}

[FoundatioIgnore]
public sealed class AsterFoundatioPassThroughBehaviorOne<TRequest, TResponse>(FoundatioBenchCounter counter)
    : Aster.Mediator.IPipelineBehavior<TRequest, TResponse>
    where TRequest : Aster.Mediator.IRequest<TResponse>
{
    public Task<TResponse> Handle(
        TRequest request,
        Aster.Mediator.RequestHandlerDelegate<TResponse> next,
        CancellationToken ct)
    {
        counter.RecordBehaviorOne(this);
        return next();
    }
}

[FoundatioIgnore]
public sealed class AsterFoundatioPassThroughBehaviorTwo<TRequest, TResponse>(FoundatioBenchCounter counter)
    : Aster.Mediator.IPipelineBehavior<TRequest, TResponse>
    where TRequest : Aster.Mediator.IRequest<TResponse>
{
    public Task<TResponse> Handle(
        TRequest request,
        Aster.Mediator.RequestHandlerDelegate<TResponse> next,
        CancellationToken ct)
    {
        counter.RecordBehaviorTwo(this);
        return next();
    }
}

public sealed record AsterFoundatioBenchNotification(int Value) : Aster.Mediator.INotification;

[FoundatioIgnore]
public sealed class AsterFoundatioNotificationProcessorOne(FoundatioBenchCounter counter)
    : Aster.Mediator.INotificationHandler<AsterFoundatioBenchNotification>
{
    public Task Handle(AsterFoundatioBenchNotification notification, CancellationToken ct)
    {
        counter.RecordNotificationOne();
        return Task.CompletedTask;
    }
}

[FoundatioIgnore]
public sealed class AsterFoundatioNotificationProcessorTwo(FoundatioBenchCounter counter)
    : Aster.Mediator.INotificationHandler<AsterFoundatioBenchNotification>
{
    public Task Handle(AsterFoundatioBenchNotification notification, CancellationToken ct)
    {
        counter.RecordNotificationTwo();
        return Task.CompletedTask;
    }
}

public sealed record FoundatioNoBehaviorRequest(int Value) : global::Foundatio.Mediator.IRequest<int>;

public sealed class FoundatioNoBehaviorHandler(FoundatioBenchCounter counter)
{
    public ValueTask<int> HandleAsync(FoundatioNoBehaviorRequest request, CancellationToken cancellationToken)
    {
        counter.RecordHandler(this);
        return ValueTask.FromResult(request.Value + 1);
    }
}

public sealed record FoundatioTwoBehaviorsRequest(int Value) : global::Foundatio.Mediator.IRequest<int>;

[Middleware(ExplicitOnly = true)]
public sealed class FoundatioPassThroughMiddlewareOne(FoundatioBenchCounter counter)
{
    public ValueTask<object?> ExecuteAsync(object message, HandlerExecutionDelegate next)
    {
        counter.RecordBehaviorOne(this);
        return next();
    }
}

[Middleware(ExplicitOnly = true)]
public sealed class FoundatioPassThroughMiddlewareTwo(FoundatioBenchCounter counter)
{
    public ValueTask<object?> ExecuteAsync(object message, HandlerExecutionDelegate next)
    {
        counter.RecordBehaviorTwo(this);
        return next();
    }
}

[UseMiddleware(typeof(FoundatioPassThroughMiddlewareOne), Order = 1)]
[UseMiddleware(typeof(FoundatioPassThroughMiddlewareTwo), Order = 2)]
public sealed class FoundatioTwoBehaviorsHandler(FoundatioBenchCounter counter)
{
    public ValueTask<int> HandleAsync(FoundatioTwoBehaviorsRequest request, CancellationToken cancellationToken)
    {
        counter.RecordHandler(this);
        return ValueTask.FromResult(request.Value + 1);
    }
}

public sealed record FoundatioBenchNotification(int Value);

public sealed class FoundatioNotificationOneHandler(FoundatioBenchCounter counter)
{
    public ValueTask HandleAsync(FoundatioBenchNotification notification, CancellationToken cancellationToken)
    {
        counter.RecordNotificationOne();
        return ValueTask.CompletedTask;
    }
}

public sealed class FoundatioNotificationTwoHandler(FoundatioBenchCounter counter)
{
    public ValueTask HandleAsync(FoundatioBenchNotification notification, CancellationToken cancellationToken)
    {
        counter.RecordNotificationTwo();
        return ValueTask.CompletedTask;
    }
}
