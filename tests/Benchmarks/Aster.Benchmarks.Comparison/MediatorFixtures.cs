namespace Aster.Benchmarks.Comparison.Shared
{
    /// <summary>
    /// Shared per-container invocation counter for no-op handlers and behaviors (tech-design-p6-p9 §R1.12).
    /// Instance tracking is enabled only during <c>[GlobalSetup]</c> verification and disabled before measurement.
    /// </summary>
    public sealed class BenchInvocationCounter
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
}

namespace Aster.Benchmarks.Comparison.AsterMediator
{
    using Aster.Benchmarks.Comparison.Shared;
    using Aster.Mediator;

    public sealed record AsterBenchRequest(int Value) : IRequest<int>;

    public sealed class AsterBenchRequestHandler(BenchInvocationCounter counter) : IRequestHandler<AsterBenchRequest, int>
    {
        public Task<int> Handle(AsterBenchRequest request, CancellationToken ct)
        {
            counter.RecordHandler(this);
            return Task.FromResult(request.Value + 1);
        }
    }

    public sealed class AsterPassThroughBehaviorOne<TRequest, TResponse>(BenchInvocationCounter counter)
        : IPipelineBehavior<TRequest, TResponse>
        where TRequest : IRequest<TResponse>
    {
        public Task<TResponse> Handle(
            TRequest request,
            RequestHandlerDelegate<TResponse> next,
            CancellationToken ct)
        {
            counter.RecordBehaviorOne(this);
            return next();
        }
    }

    public sealed class AsterPassThroughBehaviorTwo<TRequest, TResponse>(BenchInvocationCounter counter)
        : IPipelineBehavior<TRequest, TResponse>
        where TRequest : IRequest<TResponse>
    {
        public Task<TResponse> Handle(
            TRequest request,
            RequestHandlerDelegate<TResponse> next,
            CancellationToken ct)
        {
            counter.RecordBehaviorTwo(this);
            return next();
        }
    }

    public sealed record AsterBenchNotification(int Value) : INotification;

    public sealed class AsterNotificationHandlerOne(BenchInvocationCounter counter)
        : INotificationHandler<AsterBenchNotification>
    {
        public Task Handle(AsterBenchNotification notification, CancellationToken ct)
        {
            counter.RecordNotificationOne();
            return Task.CompletedTask;
        }
    }

    public sealed class AsterNotificationHandlerTwo(BenchInvocationCounter counter)
        : INotificationHandler<AsterBenchNotification>
    {
        public Task Handle(AsterBenchNotification notification, CancellationToken ct)
        {
            counter.RecordNotificationTwo();
            return Task.CompletedTask;
        }
    }
}

namespace Aster.Benchmarks.Comparison.MediatR
{
    using Aster.Benchmarks.Comparison.Shared;
    using global::MediatR;

    public sealed record MediatRBenchRequest(int Value) : IRequest<int>;

    public sealed class MediatRBenchRequestHandler(BenchInvocationCounter counter) : IRequestHandler<MediatRBenchRequest, int>
    {
        public Task<int> Handle(MediatRBenchRequest request, CancellationToken cancellationToken)
        {
            counter.RecordHandler(this);
            return Task.FromResult(request.Value + 1);
        }
    }

    public sealed class MediatRPassThroughBehaviorOne<TRequest, TResponse>(BenchInvocationCounter counter)
        : IPipelineBehavior<TRequest, TResponse>
        where TRequest : notnull
    {
        public Task<TResponse> Handle(
            TRequest request,
            RequestHandlerDelegate<TResponse> next,
            CancellationToken cancellationToken)
        {
            counter.RecordBehaviorOne(this);
            return next(cancellationToken);
        }
    }

    public sealed class MediatRPassThroughBehaviorTwo<TRequest, TResponse>(BenchInvocationCounter counter)
        : IPipelineBehavior<TRequest, TResponse>
        where TRequest : notnull
    {
        public Task<TResponse> Handle(
            TRequest request,
            RequestHandlerDelegate<TResponse> next,
            CancellationToken cancellationToken)
        {
            counter.RecordBehaviorTwo(this);
            return next(cancellationToken);
        }
    }

    public sealed record MediatRBenchNotification(int Value) : INotification;

    public sealed class MediatRNotificationHandlerOne(BenchInvocationCounter counter)
        : INotificationHandler<MediatRBenchNotification>
    {
        public Task Handle(MediatRBenchNotification notification, CancellationToken cancellationToken)
        {
            counter.RecordNotificationOne();
            return Task.CompletedTask;
        }
    }

    public sealed class MediatRNotificationHandlerTwo(BenchInvocationCounter counter)
        : INotificationHandler<MediatRBenchNotification>
    {
        public Task Handle(MediatRBenchNotification notification, CancellationToken cancellationToken)
        {
            counter.RecordNotificationTwo();
            return Task.CompletedTask;
        }
    }
}

namespace Comparison.MartinothamarMediator
{
    using Aster.Benchmarks.Comparison.Shared;
    using Mediator;

    public sealed record MartinothamarBenchRequest(int Value) : IRequest<int>;

    public sealed class MartinothamarBenchRequestHandler(BenchInvocationCounter counter)
        : IRequestHandler<MartinothamarBenchRequest, int>
    {
        public ValueTask<int> Handle(MartinothamarBenchRequest request, CancellationToken cancellationToken)
        {
            counter.RecordHandler(this);
            return ValueTask.FromResult(request.Value + 1);
        }
    }

    public sealed class MartinothamarPassThroughBehaviorOne<TMessage, TResponse>(BenchInvocationCounter counter)
        : IPipelineBehavior<TMessage, TResponse>
        where TMessage : IMessage
    {
        public ValueTask<TResponse> Handle(
            TMessage message,
            MessageHandlerDelegate<TMessage, TResponse> next,
            CancellationToken cancellationToken)
        {
            counter.RecordBehaviorOne(this);
            return next(message, cancellationToken);
        }
    }

    public sealed class MartinothamarPassThroughBehaviorTwo<TMessage, TResponse>(BenchInvocationCounter counter)
        : IPipelineBehavior<TMessage, TResponse>
        where TMessage : IMessage
    {
        public ValueTask<TResponse> Handle(
            TMessage message,
            MessageHandlerDelegate<TMessage, TResponse> next,
            CancellationToken cancellationToken)
        {
            counter.RecordBehaviorTwo(this);
            return next(message, cancellationToken);
        }
    }

    public sealed record MartinothamarBenchNotification(int Value) : INotification;

    public sealed class MartinothamarNotificationHandlerOne(BenchInvocationCounter counter)
        : INotificationHandler<MartinothamarBenchNotification>
    {
        public ValueTask Handle(MartinothamarBenchNotification notification, CancellationToken cancellationToken)
        {
            counter.RecordNotificationOne();
            return ValueTask.CompletedTask;
        }
    }

    public sealed class MartinothamarNotificationHandlerTwo(BenchInvocationCounter counter)
        : INotificationHandler<MartinothamarBenchNotification>
    {
        public ValueTask Handle(MartinothamarBenchNotification notification, CancellationToken cancellationToken)
        {
            counter.RecordNotificationTwo();
            return ValueTask.CompletedTask;
        }
    }
}

namespace Aster.Benchmarks.Comparison.MassTransitMediator
{
    using Aster.Benchmarks.Comparison.Shared;
    using global::MassTransit;

    public sealed record MassTransitBenchRequest(int Value);

    public sealed record MassTransitBenchResponse(int Value);

    public sealed class MassTransitBenchRequestConsumer(BenchInvocationCounter counter)
        : IConsumer<MassTransitBenchRequest>
    {
        public Task Consume(ConsumeContext<MassTransitBenchRequest> context)
        {
            counter.RecordHandler(this);
            return context.RespondAsync(new MassTransitBenchResponse(context.Message.Value + 1));
        }
    }

    public sealed class MassTransitPassThroughFilterOne<T>(BenchInvocationCounter counter)
        : IFilter<ConsumeContext<T>>
        where T : class
    {
        public Task Send(ConsumeContext<T> context, IPipe<ConsumeContext<T>> next)
        {
            counter.RecordBehaviorOne(this);
            return next.Send(context);
        }

        public void Probe(ProbeContext context)
        {
        }
    }

    public sealed class MassTransitPassThroughFilterTwo<T>(BenchInvocationCounter counter)
        : IFilter<ConsumeContext<T>>
        where T : class
    {
        public Task Send(ConsumeContext<T> context, IPipe<ConsumeContext<T>> next)
        {
            counter.RecordBehaviorTwo(this);
            return next.Send(context);
        }

        public void Probe(ProbeContext context)
        {
        }
    }

    public sealed record MassTransitBenchNotification(int Value);

    public sealed class MassTransitNotificationConsumerOne(BenchInvocationCounter counter)
        : IConsumer<MassTransitBenchNotification>
    {
        public Task Consume(ConsumeContext<MassTransitBenchNotification> context)
        {
            counter.RecordNotificationOne();
            return Task.CompletedTask;
        }
    }

    public sealed class MassTransitNotificationConsumerTwo(BenchInvocationCounter counter)
        : IConsumer<MassTransitBenchNotification>
    {
        public Task Consume(ConsumeContext<MassTransitBenchNotification> context)
        {
            counter.RecordNotificationTwo();
            return Task.CompletedTask;
        }
    }
}
