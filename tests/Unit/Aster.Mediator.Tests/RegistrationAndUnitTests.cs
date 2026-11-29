using Microsoft.Extensions.DependencyInjection;

namespace Aster.Mediator.Tests;

public sealed class UnitTests
{
    [Fact]
    public async Task Unit_EqualsGetHashCodeToString()
    {
        var a = Unit.Value;
        var b = default(Unit);

        Assert.True(a.Equals(b));
        Assert.True(a.Equals((object)b));
        Assert.False(a.Equals(null));
        Assert.False(a.Equals("()"));
        Assert.True(a == b);
        Assert.False(a != b);
        Assert.Equal(0, a.GetHashCode());
        Assert.Equal(b.GetHashCode(), a.GetHashCode());
        Assert.Equal("()", a.ToString());
        Assert.True(Unit.Task.IsCompletedSuccessfully);
        Assert.Equal(Unit.Value, await Unit.Task);
        Assert.Same(Unit.Task, Unit.Task);
    }
}

public sealed class RegistrationTests
{
    public sealed record DuplicateReq : IRequest<string>;

    public sealed record LifetimeCheckReq : IRequest<Guid>;

    public sealed record UnhandledReq : IRequest<int>;

    public sealed record ManualOnlyReq : IRequest<string>;

    private sealed class ManualOnlyHandler : IRequestHandler<ManualOnlyReq, string>
    {
        public Task<string> Handle(ManualOnlyReq request, CancellationToken ct) =>
            Task.FromResult("manual");
    }

    public sealed record SampleScannedReq(string Text) : IRequest<string>;

    public abstract class AbstractSampleHandler : IRequestHandler<SampleScannedReq, string>
    {
        public abstract Task<string> Handle(SampleScannedReq request, CancellationToken ct);
    }

    public sealed class OpenGenericSkippedHandler<TReq, TResp> : IRequestHandler<TReq, TResp>
        where TReq : IRequest<TResp>
    {
        public Task<TResp> Handle(TReq request, CancellationToken ct) =>
            throw new NotSupportedException("Should never be registered.");
    }

    public sealed class ConcreteSampleHandler : IRequestHandler<SampleScannedReq, string>
    {
        public Task<string> Handle(SampleScannedReq request, CancellationToken ct) =>
            Task.FromResult($"handled:{request.Text}");
    }

    [Fact]
    public void AddAsterMediator_NullServicesOrConfigure_Throws()
    {
        IServiceCollection? nullServices = null;
        Assert.Throws<ArgumentNullException>(() => nullServices!.AddAsterMediator(_ => { }));

        var services = new ServiceCollection();
        Assert.Throws<ArgumentNullException>(() => services.AddAsterMediator(null!));
    }

    [Fact]
    public void AddAsterMediator_CalledTwice_Throws()
    {
        var services = new ServiceCollection();
        services.AddAsterMediator(_ => { });

        Assert.Throws<InvalidOperationException>(() => services.AddAsterMediator(_ => { }));
    }

    [Fact]
    public void AddAsterMediator_SingletonMediatorLifetime_ThrowsArgumentException()
    {
        var services = new ServiceCollection();

        var ex = Assert.Throws<ArgumentException>(() =>
            services.AddAsterMediator(o => o.MediatorLifetime = ServiceLifetime.Singleton));

        Assert.Equal("configure", ex.ParamName);
    }

    [Fact]
    public void AddAsterMediator_InvalidLifetimesOrStrategy_ThrowWithConfigureParamName()
    {
        var ex1 = Assert.Throws<ArgumentOutOfRangeException>(() =>
            new ServiceCollection().AddAsterMediator(o => o.MediatorLifetime = (ServiceLifetime)99));
        Assert.Equal("configure", ex1.ParamName);

        var ex2 = Assert.Throws<ArgumentOutOfRangeException>(() =>
            new ServiceCollection().AddAsterMediator(o => o.HandlerLifetime = (ServiceLifetime)99));
        Assert.Equal("configure", ex2.ParamName);

        var ex3 = Assert.Throws<ArgumentOutOfRangeException>(() =>
            new ServiceCollection().AddAsterMediator(o => o.NotificationPublishStrategy = (NotificationPublishStrategy)99));
        Assert.Equal("configure", ex3.ParamName);
    }

    [Fact]
    public void AddAsterMediator_TwoHandlersForSameRequest_ThrowsNamingBothHandlersAndRequest()
    {
        var asm = DynamicTestAssemblyFactory.CreateAssemblyWithHandlers(
            "Aster.Mediator.Dynamic.DuplicateHandlers",
            [
                ("DynamicTests.FirstDuplicateHandler", typeof(IRequestHandler<DuplicateReq, string>)),
                ("DynamicTests.SecondDuplicateHandler", typeof(IRequestHandler<DuplicateReq, string>)),
            ]);

        var services = new ServiceCollection();
        var ex = Assert.Throws<InvalidOperationException>(() =>
            services.AddAsterMediator(o => o.RegisterServicesFromAssembly(asm)));

        Assert.Contains(typeof(DuplicateReq).FullName!, ex.Message, StringComparison.Ordinal);
        Assert.Contains("FirstDuplicateHandler", ex.Message, StringComparison.Ordinal);
        Assert.Contains("SecondDuplicateHandler", ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Scan_SameAssemblyTwice_RegistersHandlersOnce()
    {
        var asm = typeof(ConcreteSampleHandler).Assembly;
        var services = new ServiceCollection();
        services.AddAsterMediator(o =>
        {
            o.RegisterServicesFromAssembly(asm);
            o.RegisterServicesFromAssemblies(asm, asm);
            o.RegisterServicesFromAssemblyContaining<ConcreteSampleHandler>();
        });

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();

        var result = await sender.Send(new SampleScannedReq("ok"));
        Assert.Equal("handled:ok", result);
    }

    [Fact]
    public async Task Scan_SkipsAbstractAndOpenGenericHandlers()
    {
        var services = new ServiceCollection();
        services.AddAsterMediator(o => o.RegisterServicesFromAssemblyContaining<ConcreteSampleHandler>());

        Assert.DoesNotContain(services, static d =>
            d.ServiceType == typeof(OpenGenericSkippedHandler<,>) ||
            d.ImplementationType == typeof(OpenGenericSkippedHandler<,>));
        Assert.DoesNotContain(services, static d =>
            d.ServiceType == typeof(AbstractSampleHandler) ||
            d.ImplementationType == typeof(AbstractSampleHandler));

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();

        var result = await sender.Send(new SampleScannedReq("concrete"));
        Assert.Equal("handled:concrete", result);

        var missingEx = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            sender.Send(new UnhandledReq()));
        Assert.Contains("No handler", missingEx.Message, StringComparison.Ordinal);
        Assert.Contains(typeof(UnhandledReq).FullName!, missingEx.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task AddAsterMediator_NoAssemblies_IsValidAndMissingHandlerThrows()
    {
        var services = new ServiceCollection();
        services.AddAsterMediator(_ => { });

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();

        var ex = await Assert.ThrowsAsync<InvalidOperationException>(() =>
            sender.Send(new UnhandledReq()));
        Assert.Contains(typeof(UnhandledReq).FullName!, ex.Message, StringComparison.Ordinal);
    }

    [Fact]
    public async Task ManuallyRegisteredHandlerOutsideAddAsterMediator_IsNotUsed()
    {
        var services = new ServiceCollection();
        services.AddTransient<IRequestHandler<ManualOnlyReq, string>, ManualOnlyHandler>();
        services.AddAsterMediator(_ => { });

        await using var provider = services.BuildServiceProvider();
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            sender.Send(new ManualOnlyReq()));
    }

    [Fact]
    public async Task Mediator_ISenderIPublisherIMediator_ResolveSameInstanceWithinScope()
    {
        var services = new ServiceCollection();
        services.AddAsterMediator(_ => { });

        await using var provider = services.BuildServiceProvider();
        using var scope1 = provider.CreateScope();
        using var scope2 = provider.CreateScope();

        var mediator1 = scope1.ServiceProvider.GetRequiredService<IMediator>();
        var sender1 = scope1.ServiceProvider.GetRequiredService<ISender>();
        var publisher1 = scope1.ServiceProvider.GetRequiredService<IPublisher>();

        Assert.Same(mediator1, sender1);
        Assert.Same(mediator1, publisher1);

        var mediator2 = scope2.ServiceProvider.GetRequiredService<IMediator>();
        Assert.NotSame(mediator1, mediator2);
    }

    [Fact]
    public async Task AddAsterMediator_WithValidateScopesAndValidateOnBuild_BuildsAndDispatches()
    {
        var log = new ExecutionLog();
        var services = new ServiceCollection();
        services.AddSingleton(log);
        services.AddScoped<SendTests.ScopedDependency>();
        services.AddAsterMediator(o =>
        {
            o.RegisterServicesFromAssemblyContaining<ConcreteSampleHandler>();
            o.AddOpenBehavior(typeof(PipelineBehaviorTests.OpenBehaviorA<,>));
            o.AddOpenBehavior(typeof(PipelineBehaviorTests.AuditableOnlyOpenBehavior<,>));
            o.AddBehavior<PipelineBehaviorTests.FirstClosedBehavior>();
        });

        await using var provider = services.BuildServiceProvider(
            new ServiceProviderOptions { ValidateScopes = true, ValidateOnBuild = true });

        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<ISender>();
        var response = await sender.Send(new SampleScannedReq("strict"));
        Assert.Equal("handled:strict", response);
    }

    [Fact]
    public async Task MediatorLifetime_Transient_ResolvesDifferentInstancesPerResolve()
    {
        var services = new ServiceCollection();
        services.AddAsterMediator(o =>
        {
            o.MediatorLifetime = ServiceLifetime.Transient;
            o.RegisterServicesFromAssemblyContaining<ConcreteSampleHandler>();
        });

        await using var provider = services.BuildServiceProvider(
            new ServiceProviderOptions { ValidateScopes = true });
        using var scope = provider.CreateScope();

        var sender1 = scope.ServiceProvider.GetRequiredService<ISender>();
        var sender2 = scope.ServiceProvider.GetRequiredService<ISender>();

        Assert.NotSame(sender1, sender2);
        Assert.Equal("handled:transient", await sender1.Send(new SampleScannedReq("transient")));
    }

    [Fact]
    public async Task HandlerLifetime_Singleton_WithValidateScopes_ReusesSameInstanceAcrossDispatchesAndScopes()
    {
        var asm = DynamicTestAssemblyFactory.CreateAssemblyWithInstanceIdRequestHandler(
            "Aster.Mediator.Dynamic.SingletonHandler",
            "DynamicTests.SingletonHandler",
            typeof(LifetimeCheckReq));

        var counter = new InstanceCreationCounter();
        var services = new ServiceCollection();
        services.AddSingleton(counter);
        services.AddAsterMediator(o =>
        {
            o.HandlerLifetime = ServiceLifetime.Singleton;
            o.RegisterServicesFromAssembly(asm);
        });

        await using var provider = services.BuildServiceProvider(
            new ServiceProviderOptions { ValidateScopes = true, ValidateOnBuild = true });

        Guid scope1First;
        Guid scope1Second;
        using (var scope1 = provider.CreateScope())
        {
            var sender1 = scope1.ServiceProvider.GetRequiredService<ISender>();
            scope1First = await sender1.Send(new LifetimeCheckReq());
            scope1Second = await sender1.Send(new LifetimeCheckReq());
        }

        Guid scope2First;
        using (var scope2 = provider.CreateScope())
        {
            var sender2 = scope2.ServiceProvider.GetRequiredService<ISender>();
            scope2First = await sender2.Send(new LifetimeCheckReq());
        }

        Assert.Equal(scope1First, scope1Second);
        Assert.Equal(scope1First, scope2First);
        Assert.Equal(1, counter.Count);
    }

    [Fact]
    public async Task HandlerLifetime_Scoped_ReusesWithinScopeAndDiffersAcrossScopes()
    {
        var asm = DynamicTestAssemblyFactory.CreateAssemblyWithInstanceIdRequestHandler(
            "Aster.Mediator.Dynamic.ScopedHandler",
            "DynamicTests.ScopedHandler",
            typeof(LifetimeCheckReq));

        var counter = new InstanceCreationCounter();
        var services = new ServiceCollection();
        services.AddSingleton(counter);
        services.AddAsterMediator(o =>
        {
            o.HandlerLifetime = ServiceLifetime.Scoped;
            o.RegisterServicesFromAssembly(asm);
        });

        await using var provider = services.BuildServiceProvider(
            new ServiceProviderOptions { ValidateScopes = true, ValidateOnBuild = true });

        Guid scope1First;
        Guid scope1Second;
        using (var scope1 = provider.CreateScope())
        {
            var sender1 = scope1.ServiceProvider.GetRequiredService<ISender>();
            scope1First = await sender1.Send(new LifetimeCheckReq());
            scope1Second = await sender1.Send(new LifetimeCheckReq());
        }

        Guid scope2First;
        using (var scope2 = provider.CreateScope())
        {
            var sender2 = scope2.ServiceProvider.GetRequiredService<ISender>();
            scope2First = await sender2.Send(new LifetimeCheckReq());
        }

        Assert.Equal(scope1First, scope1Second);
        Assert.NotEqual(scope1First, scope2First);
        Assert.Equal(2, counter.Count);
    }

    [Fact]
    public async Task HandlerLifetime_Transient_CreatesNewInstancePerDispatch()
    {
        var asm = DynamicTestAssemblyFactory.CreateAssemblyWithInstanceIdRequestHandler(
            "Aster.Mediator.Dynamic.TransientHandler",
            "DynamicTests.TransientHandler",
            typeof(LifetimeCheckReq));

        var counter = new InstanceCreationCounter();
        var services = new ServiceCollection();
        services.AddSingleton(counter);
        services.AddAsterMediator(o =>
        {
            o.HandlerLifetime = ServiceLifetime.Transient;
            o.RegisterServicesFromAssembly(asm);
        });

        await using var provider = services.BuildServiceProvider(
            new ServiceProviderOptions { ValidateScopes = true, ValidateOnBuild = true });

        Guid scope1First;
        Guid scope1Second;
        using (var scope1 = provider.CreateScope())
        {
            var sender1 = scope1.ServiceProvider.GetRequiredService<ISender>();
            scope1First = await sender1.Send(new LifetimeCheckReq());
            scope1Second = await sender1.Send(new LifetimeCheckReq());
        }

        Guid scope2First;
        using (var scope2 = provider.CreateScope())
        {
            var sender2 = scope2.ServiceProvider.GetRequiredService<ISender>();
            scope2First = await sender2.Send(new LifetimeCheckReq());
        }

        Assert.NotEqual(scope1First, scope1Second);
        Assert.NotEqual(scope1First, scope2First);
        Assert.NotEqual(scope1Second, scope2First);
        Assert.Equal(3, counter.Count);
    }
}
