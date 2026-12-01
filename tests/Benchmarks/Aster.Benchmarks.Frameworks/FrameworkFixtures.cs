using Aster.Mediator;
using Wolverine.Attributes;

namespace Aster.Benchmarks.Frameworks;

/// <summary>
/// Per-container invocation counter for <c>Aster.Benchmarks.Frameworks</c>.
/// Instance tracking is enabled only during <c>[GlobalSetup]</c> verification.
/// </summary>
public sealed class FrameworkBenchCounter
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

public sealed record AsterFrameworkBenchRequest(int Value) : Aster.Mediator.IRequest<int>;

[WolverineIgnore]
public sealed class AsterFrameworkBenchRequestProcessor(FrameworkBenchCounter counter)
    : Aster.Mediator.IRequestHandler<AsterFrameworkBenchRequest, int>
{
    public Task<int> Handle(AsterFrameworkBenchRequest request, CancellationToken ct)
    {
        counter.RecordHandler(this);
        return Task.FromResult(request.Value + 1);
    }
}

[WolverineIgnore]
public sealed class AsterFrameworkPassThroughBehaviorOne<TRequest, TResponse>(FrameworkBenchCounter counter)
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

[WolverineIgnore]
public sealed class AsterFrameworkPassThroughBehaviorTwo<TRequest, TResponse>(FrameworkBenchCounter counter)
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

public sealed record AsterFrameworkBenchNotification(int Value) : Aster.Mediator.INotification;

[WolverineIgnore]
public sealed class AsterFrameworkNotificationProcessorOne(FrameworkBenchCounter counter)
    : Aster.Mediator.INotificationHandler<AsterFrameworkBenchNotification>
{
    public Task Handle(AsterFrameworkBenchNotification notification, CancellationToken ct)
    {
        counter.RecordNotificationOne();
        return Task.CompletedTask;
    }
}

[WolverineIgnore]
public sealed class AsterFrameworkNotificationProcessorTwo(FrameworkBenchCounter counter)
    : Aster.Mediator.INotificationHandler<AsterFrameworkBenchNotification>
{
    public Task Handle(AsterFrameworkBenchNotification notification, CancellationToken ct)
    {
        counter.RecordNotificationTwo();
        return Task.CompletedTask;
    }
}

public sealed record WolverineNoBehaviorRequest(int Value);

public sealed class WolverineNoBehaviorHandler(FrameworkBenchCounter counter)
{
    public Task<int> HandleAsync(WolverineNoBehaviorRequest request, CancellationToken ct)
    {
        counter.RecordHandler(this);
        return Task.FromResult(request.Value + 1);
    }
}

public sealed record WolverineTwoBehaviorsRequest(int Value);

public sealed class WolverineMiddlewareOne(FrameworkBenchCounter counter)
{
    public void Before() => counter.RecordBehaviorOne(this);
}

public sealed class WolverineMiddlewareTwo(FrameworkBenchCounter counter)
{
    public void Before() => counter.RecordBehaviorTwo(this);
}

[Middleware(typeof(WolverineMiddlewareOne), typeof(WolverineMiddlewareTwo))]
public sealed class WolverineTwoBehaviorsHandler(FrameworkBenchCounter counter)
{
    public Task<int> HandleAsync(WolverineTwoBehaviorsRequest request, CancellationToken ct)
    {
        counter.RecordHandler(this);
        return Task.FromResult(request.Value + 1);
    }
}

public sealed record WolverineBenchNotification(int Value);

public sealed class WolverineNotificationHandlerOne(FrameworkBenchCounter counter)
{
    public Task HandleAsync(WolverineBenchNotification notification, CancellationToken ct)
    {
        counter.RecordNotificationOne();
        return Task.CompletedTask;
    }
}

public sealed class WolverineNotificationHandlerTwo(FrameworkBenchCounter counter)
{
    public Task HandleAsync(WolverineBenchNotification notification, CancellationToken ct)
    {
        counter.RecordNotificationTwo();
        return Task.CompletedTask;
    }
}
