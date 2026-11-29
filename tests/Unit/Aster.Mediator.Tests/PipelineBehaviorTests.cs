using Microsoft.Extensions.DependencyInjection;

namespace Aster.Mediator.Tests;

public sealed class PipelineBehaviorTests
{
    public interface IAuditableRequest;

    public sealed record RegularBehaviorReq(string Input) : IRequest<string>;

    public sealed record AuditableBehaviorReq(string Input) : IRequest<string>, IAuditableRequest;

    public sealed class RegularBehaviorReqHandler(ExecutionLog log) : IRequestHandler<RegularBehaviorReq, string>
    {
        public Task<string> Handle(RegularBehaviorReq request, CancellationToken ct)
        {
            log.Record("handler:regular");
            return Task.FromResult(request.Input);
        }
    }

    public sealed class AuditableBehaviorReqHandler(ExecutionLog log) : IRequestHandler<AuditableBehaviorReq, string>
    {
        public Task<string> Handle(AuditableBehaviorReq request, CancellationToken ct)
        {
            log.Record("handler:auditable");
            return Task.FromResult(request.Input);
        }
    }

    public sealed class FirstClosedBehavior(ExecutionLog log) : IPipelineBehavior<RegularBehaviorReq, string>
    {
        public async Task<string> Handle(
            RegularBehaviorReq request,
            RequestHandlerDelegate<string> next,
            CancellationToken ct)
        {
            log.Record("first:before");
            var res = await next();
            log.Record("first:after");
            return res;
        }
    }

    public sealed class SecondClosedBehavior(ExecutionLog log) : IPipelineBehavior<RegularBehaviorReq, string>
    {
        public async Task<string> Handle(
            RegularBehaviorReq request,
            RequestHandlerDelegate<string> next,
            CancellationToken ct)
        {
            log.Record("second:before");
            var res = await next();
            log.Record("second:after");
            return res;
        }
    }

    public sealed class OpenBehaviorA<TRequest, TResponse>(ExecutionLog log) : IPipelineBehavior<TRequest, TResponse>
        where TRequest : IRequest<TResponse>
    {
        public async Task<TResponse> Handle(
            TRequest request,
            RequestHandlerDelegate<TResponse> next,
            CancellationToken ct)
        {
            log.Record("openA:before");
            var res = await next();
            log.Record("openA:after");
            return res;
        }
    }

    public sealed class OpenBehaviorB<TRequest, TResponse>(ExecutionLog log) : IPipelineBehavior<TRequest, TResponse>
        where TRequest : IRequest<TResponse>
    {
        public async Task<TResponse> Handle(
            TRequest request,
            RequestHandlerDelegate<TResponse> next,
            CancellationToken ct)
        {
            log.Record("openB:before");
            var res = await next();
            log.Record("openB:after");
            return res;
        }
    }

    public sealed class AuditableOnlyOpenBehavior<TRequest, TResponse>(ExecutionLog log)
        : IPipelineBehavior<TRequest, TResponse>
        where TRequest : IRequest<TResponse>, IAuditableRequest
    {
        public async Task<TResponse> Handle(
            TRequest request,
            RequestHandlerDelegate<TResponse> next,
            CancellationToken ct)
        {
            log.Record("auditable:before");
            var res = await next();
            log.Record("auditable:after");
            return res;
        }
    }

    public sealed class NotAPipelineBehavior;

    public sealed class NotAnOpenPipelineGeneric<T>;

    public sealed record GetNumbersReq(int Count) : IRequest<List<int>>;

    public sealed class GetNumbersReqHandler(ExecutionLog log) : IRequestHandler<GetNumbersReq, List<int>>
    {
        public Task<List<int>> Handle(GetNumbersReq request, CancellationToken ct)
        {
            log.Record("handler:numbers");
            var list = new List<int>(request.Count);
            for (var i = 1; i <= request.Count; i++)
            {
                list.Add(i);
            }

            return Task.FromResult(list);
        }
    }

    public sealed class ListBehavior<TRequest, TItem>(ExecutionLog log)
        : IPipelineBehavior<TRequest, List<TItem>>
        where TRequest : IRequest<List<TItem>>
    {
        public async Task<List<TItem>> Handle(
            TRequest request,
            RequestHandlerDelegate<List<TItem>> next,
            CancellationToken ct)
        {
            log.Record($"list<{typeof(TItem).Name}>:before");
            var result = await next();
            log.Record($"list<{typeof(TItem).Name}>:after");
            return result;
        }
    }

    public abstract class AbstractPipelineBehavior : IPipelineBehavior<RegularBehaviorReq, string>
    {
        public abstract Task<string> Handle(
            RegularBehaviorReq request,
            RequestHandlerDelegate<string> next,
            CancellationToken ct);
    }

    [Fact]
    public async Task Send_WhenTwoBehaviors_FirstRegisteredIsOutermost()
    {
        var log = new ExecutionLog();
        var services = new ServiceCollection();
        services.AddSingleton(log);
        services.AddAsterMediator(o =>
        {
            o.RegisterServicesFromAssemblyContaining<RegularBehaviorReqHandler>();
            o.AddBehavior<FirstClosedBehavior>();
            o.AddBehavior<SecondClosedBehavior>();
        });

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();

        var result = await sender.Send(new RegularBehaviorReq("val"));

        Assert.Equal("val", result);
        Assert.Equal(
            ["first:before", "second:before", "handler:regular", "second:after", "first:after"],
            log.Snapshot());
    }

    [Fact]
    public async Task Send_MixedOpenAndClosedBehaviors_FollowRegistrationCallOrder()
    {
        var log = new ExecutionLog();
        var services = new ServiceCollection();
        services.AddSingleton(log);
        services.AddAsterMediator(o =>
        {
            o.RegisterServicesFromAssemblyContaining<RegularBehaviorReqHandler>();
            o.AddOpenBehavior(typeof(OpenBehaviorA<,>));
            o.AddBehavior<FirstClosedBehavior>();
            o.AddOpenBehavior(typeof(OpenBehaviorB<,>));
            o.AddBehavior<SecondClosedBehavior>();
        });

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();

        await sender.Send(new RegularBehaviorReq("mix"));

        Assert.Equal(
            [
                "openA:before",
                "first:before",
                "openB:before",
                "second:before",
                "handler:regular",
                "second:after",
                "openB:after",
                "first:after",
                "openA:after",
            ],
            log.Snapshot());
    }

    [Fact]
    public async Task Send_OpenBehaviorWithUnsatisfiableConstraint_IsSkippedForThatRequest()
    {
        var log = new ExecutionLog();
        var services = new ServiceCollection();
        services.AddSingleton(log);
        services.AddAsterMediator(o =>
        {
            o.RegisterServicesFromAssemblyContaining<RegularBehaviorReqHandler>();
            o.AddOpenBehavior(typeof(AuditableOnlyOpenBehavior<,>));
        });

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();

        await sender.Send(new RegularBehaviorReq("regular"));
        Assert.Equal(["handler:regular"], log.Snapshot());

        await sender.Send(new AuditableBehaviorReq("audit"));
        Assert.Equal(
            ["handler:regular", "auditable:before", "handler:auditable", "auditable:after"],
            log.Snapshot());
    }

    [Fact]
    public async Task AddBehavior_SameTypeTwice_RunsOnce()
    {
        var log = new ExecutionLog();
        var services = new ServiceCollection();
        services.AddSingleton(log);
        services.AddAsterMediator(o =>
        {
            o.RegisterServicesFromAssemblyContaining<RegularBehaviorReqHandler>();
            o.AddBehavior<FirstClosedBehavior>();
            o.AddOpenBehavior(typeof(OpenBehaviorA<,>));
            o.AddBehavior<FirstClosedBehavior>();
            o.AddOpenBehavior(typeof(OpenBehaviorA<,>));
        });

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();

        await sender.Send(new RegularBehaviorReq("once"));

        Assert.Equal(
            ["first:before", "openA:before", "handler:regular", "openA:after", "first:after"],
            log.Snapshot());
    }

    [Fact]
    public void AddOpenBehavior_NonOpenGeneric_ThrowsArgumentException()
    {
        var services = new ServiceCollection();

        Assert.Throws<ArgumentNullException>(() =>
            services.AddAsterMediator(o => o.AddOpenBehavior(null!)));

        Assert.Throws<ArgumentException>(() =>
            services.AddAsterMediator(o => o.AddOpenBehavior(typeof(FirstClosedBehavior))));

        Assert.Throws<ArgumentException>(() =>
            services.AddAsterMediator(o => o.AddOpenBehavior(typeof(OpenBehaviorA<RegularBehaviorReq, string>))));

        Assert.Throws<ArgumentException>(() =>
            services.AddAsterMediator(o => o.AddOpenBehavior(typeof(NotAnOpenPipelineGeneric<>))));

        Assert.Throws<ArgumentException>(() =>
            services.AddAsterMediator(o => o.AddOpenBehavior(typeof(IPipelineBehavior<,>))));
    }

    [Fact]
    public void AddBehavior_TypeNotImplementingPipeline_ThrowsArgumentException()
    {
        var services = new ServiceCollection();

        Assert.Throws<ArgumentException>(() =>
            services.AddAsterMediator(o => o.AddBehavior<NotAPipelineBehavior>()));

        Assert.Throws<ArgumentException>(() =>
            services.AddAsterMediator(o => o.AddBehavior<AbstractPipelineBehavior>()));

        Assert.Throws<ArgumentException>(() =>
            services.AddAsterMediator(o => o.AddBehavior<IPipelineBehavior<RegularBehaviorReq, string>>()));
    }

    [Fact]
    public async Task Send_OpenBehaviorWithNestedGenericResponse_ClosesForMatchingRequestAndSkipsOthers()
    {
        var log = new ExecutionLog();
        var services = new ServiceCollection();
        services.AddSingleton(log);
        services.AddAsterMediator(o =>
        {
            o.RegisterServicesFromAssemblyContaining<GetNumbersReqHandler>();
            o.AddOpenBehavior(typeof(ListBehavior<,>));
        });

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();

        var numbers = await sender.Send(new GetNumbersReq(3));
        Assert.Equal([1, 2, 3], numbers);

        var regular = await sender.Send(new RegularBehaviorReq("plain"));
        Assert.Equal("plain", regular);

        Assert.Equal(
            [
                "list<Int32>:before",
                "handler:numbers",
                "list<Int32>:after",
                "handler:regular",
            ],
            log.Snapshot());
    }
}
