using BenchmarkDotNet.Attributes;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Benchmarks.Mediator;

[MemoryDiagnoser]
public class MediatorBenchmarks
{
    private ServiceProvider _noBehaviorProvider = null!;
    private ServiceProvider _twoBehaviorProvider = null!;
    private ServiceProvider _publishProvider = null!;

    private IServiceScope _noBehaviorScope = null!;
    private IServiceScope _twoBehaviorScope = null!;
    private IServiceScope _publishScope = null!;

    private Aster.Mediator.ISender _senderNoBehavior = null!;
    private Aster.Mediator.ISender _senderTwoBehaviors = null!;
    private Aster.Mediator.IPublisher _publisherTwoHandlers = null!;

    private static readonly BenchRequest Request = new(42);
    private static readonly BenchNotification Notification = new(42);

    [GlobalSetup]
    public void Setup()
    {
        var noBehaviorServices = new ServiceCollection();
        noBehaviorServices.AddAsterMediator(o =>
            o.RegisterServicesFromAssemblyContaining<BenchRequestHandler>());
        _noBehaviorProvider = noBehaviorServices.BuildServiceProvider();
        _noBehaviorScope = _noBehaviorProvider.CreateScope();
        _senderNoBehavior = _noBehaviorScope.ServiceProvider.GetRequiredService<Aster.Mediator.ISender>();

        var twoBehaviorServices = new ServiceCollection();
        twoBehaviorServices.AddAsterMediator(o =>
        {
            o.RegisterServicesFromAssemblyContaining<BenchRequestHandler>();
            o.AddOpenBehavior(typeof(PassThroughBehaviorOne<,>));
            o.AddOpenBehavior(typeof(PassThroughBehaviorTwo<,>));
        });
        _twoBehaviorProvider = twoBehaviorServices.BuildServiceProvider();
        _twoBehaviorScope = _twoBehaviorProvider.CreateScope();
        _senderTwoBehaviors = _twoBehaviorScope.ServiceProvider.GetRequiredService<Aster.Mediator.ISender>();

        var publishServices = new ServiceCollection();
        publishServices.AddAsterMediator(o =>
            o.RegisterServicesFromAssemblyContaining<BenchNotificationHandlerOne>());
        _publishProvider = publishServices.BuildServiceProvider();
        _publishScope = _publishProvider.CreateScope();
        _publisherTwoHandlers = _publishScope.ServiceProvider.GetRequiredService<Aster.Mediator.IPublisher>();

        // Warm up dispatch cache so benchmarks measure steady-state hot path.
        _senderNoBehavior.Send(Request).GetAwaiter().GetResult();
        _senderTwoBehaviors.Send(Request).GetAwaiter().GetResult();
        _publisherTwoHandlers.Publish(Notification).GetAwaiter().GetResult();
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        _noBehaviorScope.Dispose();
        _twoBehaviorScope.Dispose();
        _publishScope.Dispose();
        _noBehaviorProvider.Dispose();
        _twoBehaviorProvider.Dispose();
        _publishProvider.Dispose();
    }

    [Benchmark]
    public Task<int> Send_NoBehavior() => _senderNoBehavior.Send(Request);

    [Benchmark]
    public Task<int> Send_TwoBehaviors() => _senderTwoBehaviors.Send(Request);

    [Benchmark]
    public Task Publish_TwoHandlers() => _publisherTwoHandlers.Publish(Notification);

    public sealed record BenchRequest(int Value) : Aster.Mediator.IRequest<int>;

    public sealed class BenchRequestHandler : Aster.Mediator.IRequestHandler<BenchRequest, int>
    {
        public Task<int> Handle(BenchRequest request, CancellationToken ct) =>
            Task.FromResult(request.Value + 1);
    }

    public sealed class PassThroughBehaviorOne<TRequest, TResponse> : Aster.Mediator.IPipelineBehavior<TRequest, TResponse>
        where TRequest : Aster.Mediator.IRequest<TResponse>
    {
        public Task<TResponse> Handle(
            TRequest request,
            Aster.Mediator.RequestHandlerDelegate<TResponse> next,
            CancellationToken ct) => next();
    }

    public sealed class PassThroughBehaviorTwo<TRequest, TResponse> : Aster.Mediator.IPipelineBehavior<TRequest, TResponse>
        where TRequest : Aster.Mediator.IRequest<TResponse>
    {
        public Task<TResponse> Handle(
            TRequest request,
            Aster.Mediator.RequestHandlerDelegate<TResponse> next,
            CancellationToken ct) => next();
    }

    public sealed record BenchNotification(int Value) : Aster.Mediator.INotification;

    public sealed class BenchNotificationHandlerOne : Aster.Mediator.INotificationHandler<BenchNotification>
    {
        public Task Handle(BenchNotification notification, CancellationToken ct) =>
            Task.CompletedTask;
    }

    public sealed class BenchNotificationHandlerTwo : Aster.Mediator.INotificationHandler<BenchNotification>
    {
        public Task Handle(BenchNotification notification, CancellationToken ct) =>
            Task.CompletedTask;
    }
}
