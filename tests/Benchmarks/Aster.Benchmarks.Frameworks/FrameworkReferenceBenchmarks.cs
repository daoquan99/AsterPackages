using System.Reflection;
using Aster.Mediator;
using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Configs;
using JasperFx.CodeGeneration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Wolverine;

namespace Aster.Benchmarks.Frameworks;

/// <summary>
/// Separate framework-reference comparison between ASTER generated registration and WolverineFx 6.67.0
/// (<c>IMessageBus.InvokeAsync</c>, <c>TypeLoadMode.Dynamic</c>, <c>DisableConventionalDiscovery</c> + <c>IncludeType</c>;
/// tech-design-p10 §2.1, §2.2; ADR-024). Wolverine is a full messaging framework and is reported in a separate
/// "framework reference" table rather than ranked directly with mediator-only libraries.
/// </summary>
[MemoryDiagnoser]
[GroupBenchmarksBy(BenchmarkLogicalGroupRule.ByCategory)]
public class FrameworkReferenceBenchmarks
{
    private FrameworkBenchmarkSuite _suite = null!;

    private IServiceScope _asterNoBehaviorScope = null!;
    private IServiceScope _asterTwoBehaviorsScope = null!;
    private IServiceScope _wolverineNoBehaviorScope = null!;
    private IServiceScope _wolverineTwoBehaviorsScope = null!;

    private Aster.Mediator.ISender _asterSenderNoBehavior = null!;
    private Aster.Mediator.ISender _asterSenderTwoBehaviors = null!;
    private Aster.Mediator.IPublisher _asterPublisher = null!;
    private IMessageBus _wolverineNoBehaviorBus = null!;
    private IMessageBus _wolverineTwoBehaviorsBus = null!;

    [GlobalSetup]
    public void Setup()
    {
        _suite = FrameworkBenchmarkSuite.CreateAndVerify();

        _asterNoBehaviorScope = _suite.AsterNoBehaviorProvider.CreateScope();
        _asterTwoBehaviorsScope = _suite.AsterTwoBehaviorsProvider.CreateScope();
        _wolverineNoBehaviorScope = _suite.WolverineNoBehaviorHost.Services.CreateScope();
        _wolverineTwoBehaviorsScope = _suite.WolverineTwoBehaviorsHost.Services.CreateScope();

        _asterSenderNoBehavior = _asterNoBehaviorScope.ServiceProvider.GetRequiredService<Aster.Mediator.ISender>();
        _asterSenderTwoBehaviors = _asterTwoBehaviorsScope.ServiceProvider.GetRequiredService<Aster.Mediator.ISender>();
        _asterPublisher = _asterNoBehaviorScope.ServiceProvider.GetRequiredService<Aster.Mediator.IPublisher>();

        _wolverineNoBehaviorBus = _wolverineNoBehaviorScope.ServiceProvider.GetRequiredService<IMessageBus>();
        _wolverineTwoBehaviorsBus = _wolverineTwoBehaviorsScope.ServiceProvider.GetRequiredService<IMessageBus>();
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        DisposeScope(_asterNoBehaviorScope);
        DisposeScope(_asterTwoBehaviorsScope);
        DisposeScope(_wolverineNoBehaviorScope);
        DisposeScope(_wolverineTwoBehaviorsScope);
        _suite.Dispose();
    }

    internal void ResetCountersForVerification() => _suite.ResetCounters();

    internal void AssertCountersAfterVerificationPasses() => _suite.AssertCountersAfterDualPass();

    [Benchmark(Baseline = true)]
    [BenchmarkCategory("ResolveOnce_Send_NoBehavior")]
    public Task<int> ResolveOnce_Send_NoBehavior_AsterGenerated() =>
        _asterSenderNoBehavior.Send(FrameworkBenchmarkSuite.AsterRequest);

    [Benchmark]
    [BenchmarkCategory("ResolveOnce_Send_NoBehavior")]
    public Task<int> ResolveOnce_Send_NoBehavior_Wolverine() =>
        _wolverineNoBehaviorBus.InvokeAsync<int>(FrameworkBenchmarkSuite.WolverineNoBehaviorReq);

    [Benchmark(Baseline = true)]
    [BenchmarkCategory("ResolveOnce_Send_TwoBehaviors")]
    public Task<int> ResolveOnce_Send_TwoBehaviors_AsterGenerated() =>
        _asterSenderTwoBehaviors.Send(FrameworkBenchmarkSuite.AsterRequest);

    [Benchmark]
    [BenchmarkCategory("ResolveOnce_Send_TwoBehaviors")]
    public Task<int> ResolveOnce_Send_TwoBehaviors_Wolverine() =>
        _wolverineTwoBehaviorsBus.InvokeAsync<int>(FrameworkBenchmarkSuite.WolverineTwoBehaviorsReq);

    [Benchmark(Baseline = true)]
    [BenchmarkCategory("ResolveOnce_Publish_TwoHandlers")]
    public Task ResolveOnce_Publish_TwoHandlers_AsterGenerated() =>
        _asterPublisher.Publish(FrameworkBenchmarkSuite.AsterNotification);

    [Benchmark]
    [BenchmarkCategory("ResolveOnce_Publish_TwoHandlers")]
    public Task ResolveOnce_Publish_TwoHandlers_Wolverine() =>
        _wolverineNoBehaviorBus.InvokeAsync(FrameworkBenchmarkSuite.WolverineNotification);

    [Benchmark(Baseline = true)]
    [BenchmarkCategory("ScopePerRequest_Send_NoBehavior")]
    public async Task<int> ScopePerRequest_Send_NoBehavior_AsterGenerated()
    {
        await using var s = _suite.AsterNoBehaviorProvider.CreateAsyncScope();
        var sender = s.ServiceProvider.GetRequiredService<Aster.Mediator.ISender>();
        return await sender.Send(FrameworkBenchmarkSuite.AsterRequest);
    }

    [Benchmark]
    [BenchmarkCategory("ScopePerRequest_Send_NoBehavior")]
    public async Task<int> ScopePerRequest_Send_NoBehavior_Wolverine()
    {
        await using var s = _suite.WolverineNoBehaviorHost.Services.CreateAsyncScope();
        var bus = s.ServiceProvider.GetRequiredService<IMessageBus>();
        return await bus.InvokeAsync<int>(FrameworkBenchmarkSuite.WolverineNoBehaviorReq);
    }

    [Benchmark(Baseline = true)]
    [BenchmarkCategory("ScopePerRequest_Send_TwoBehaviors")]
    public async Task<int> ScopePerRequest_Send_TwoBehaviors_AsterGenerated()
    {
        await using var s = _suite.AsterTwoBehaviorsProvider.CreateAsyncScope();
        var sender = s.ServiceProvider.GetRequiredService<Aster.Mediator.ISender>();
        return await sender.Send(FrameworkBenchmarkSuite.AsterRequest);
    }

    [Benchmark]
    [BenchmarkCategory("ScopePerRequest_Send_TwoBehaviors")]
    public async Task<int> ScopePerRequest_Send_TwoBehaviors_Wolverine()
    {
        await using var s = _suite.WolverineTwoBehaviorsHost.Services.CreateAsyncScope();
        var bus = s.ServiceProvider.GetRequiredService<IMessageBus>();
        return await bus.InvokeAsync<int>(FrameworkBenchmarkSuite.WolverineTwoBehaviorsReq);
    }

    [Benchmark(Baseline = true)]
    [BenchmarkCategory("ScopePerRequest_Publish_TwoHandlers")]
    public async Task ScopePerRequest_Publish_TwoHandlers_AsterGenerated()
    {
        await using var s = _suite.AsterNoBehaviorProvider.CreateAsyncScope();
        var publisher = s.ServiceProvider.GetRequiredService<Aster.Mediator.IPublisher>();
        await publisher.Publish(FrameworkBenchmarkSuite.AsterNotification);
    }

    [Benchmark]
    [BenchmarkCategory("ScopePerRequest_Publish_TwoHandlers")]
    public async Task ScopePerRequest_Publish_TwoHandlers_Wolverine()
    {
        await using var s = _suite.WolverineNoBehaviorHost.Services.CreateAsyncScope();
        var bus = s.ServiceProvider.GetRequiredService<IMessageBus>();
        await bus.InvokeAsync(FrameworkBenchmarkSuite.WolverineNotification);
    }

    private static void DisposeScope(IServiceScope scope)
    {
        if (scope is IAsyncDisposable asyncDisposable)
        {
            asyncDisposable.DisposeAsync().AsTask().GetAwaiter().GetResult();
        }
        else
        {
            scope.Dispose();
        }
    }
}

internal sealed class FrameworkBenchmarkSuite : IDisposable
{
    public static readonly AsterFrameworkBenchRequest AsterRequest = new(42);
    public static readonly AsterFrameworkBenchNotification AsterNotification = new(42);
    public static readonly WolverineNoBehaviorRequest WolverineNoBehaviorReq = new(42);
    public static readonly WolverineTwoBehaviorsRequest WolverineTwoBehaviorsReq = new(42);
    public static readonly WolverineBenchNotification WolverineNotification = new(42);

    private readonly FrameworkBenchCounter _asterNoBehaviorCounter = new();
    private readonly FrameworkBenchCounter _asterTwoBehaviorsCounter = new();
    private readonly FrameworkBenchCounter _wolverineNoBehaviorCounter = new();
    private readonly FrameworkBenchCounter _wolverineTwoBehaviorsCounter = new();

    public ServiceProvider AsterNoBehaviorProvider { get; }
    public ServiceProvider AsterTwoBehaviorsProvider { get; }
    public IHost WolverineNoBehaviorHost { get; }
    public IHost WolverineTwoBehaviorsHost { get; }

    private FrameworkBenchmarkSuite()
    {
        AsterNoBehaviorProvider = BuildAsterProvider(_asterNoBehaviorCounter, withBehaviors: false, "Frameworks/AsterGenerated(0)");
        AsterTwoBehaviorsProvider = BuildAsterProvider(_asterTwoBehaviorsCounter, withBehaviors: true, "Frameworks/AsterGenerated(2)");
        WolverineNoBehaviorHost = BuildWolverineHost(_wolverineNoBehaviorCounter, withBehaviors: false);
        WolverineTwoBehaviorsHost = BuildWolverineHost(_wolverineTwoBehaviorsCounter, withBehaviors: true);
    }

    public static FrameworkBenchmarkSuite CreateAndVerify()
    {
        FrameworkParity.Require(
            typeof(FrameworkBenchmarkSuite).Assembly.GetCustomAttribute<AsterGeneratedMediatorModuleAttribute>() is not null,
            "Aster.Mediator.SourceGenerator did not emit AsterGeneratedMediatorModuleAttribute on Aster.Benchmarks.Frameworks.");

        AssertNoDisposableFixtures();

        var suite = new FrameworkBenchmarkSuite();
        suite.WolverineNoBehaviorHost.StartAsync().GetAwaiter().GetResult();
        suite.WolverineTwoBehaviorsHost.StartAsync().GetAwaiter().GetResult();

        VerifyAsterProvider(suite.AsterNoBehaviorProvider, suite._asterNoBehaviorCounter, withBehaviors: false, "AsterGenerated(0)", verifyScopePerRequest: false);
        VerifyAsterProvider(suite.AsterNoBehaviorProvider, suite._asterNoBehaviorCounter, withBehaviors: false, "AsterGenerated(0)/Scope", verifyScopePerRequest: true);
        VerifyAsterProvider(suite.AsterTwoBehaviorsProvider, suite._asterTwoBehaviorsCounter, withBehaviors: true, "AsterGenerated(2)", verifyScopePerRequest: false);
        VerifyAsterProvider(suite.AsterTwoBehaviorsProvider, suite._asterTwoBehaviorsCounter, withBehaviors: true, "AsterGenerated(2)/Scope", verifyScopePerRequest: true);

        VerifyWolverineHost(suite.WolverineNoBehaviorHost, suite._wolverineNoBehaviorCounter, withBehaviors: false, "Wolverine(0)", verifyScopePerRequest: false);
        VerifyWolverineHost(suite.WolverineNoBehaviorHost, suite._wolverineNoBehaviorCounter, withBehaviors: false, "Wolverine(0)/Scope", verifyScopePerRequest: true);
        VerifyWolverineHost(suite.WolverineTwoBehaviorsHost, suite._wolverineTwoBehaviorsCounter, withBehaviors: true, "Wolverine(2)", verifyScopePerRequest: false);
        VerifyWolverineHost(suite.WolverineTwoBehaviorsHost, suite._wolverineTwoBehaviorsCounter, withBehaviors: true, "Wolverine(2)/Scope", verifyScopePerRequest: true);

        return suite;
    }

    public void ResetCounters()
    {
        _asterNoBehaviorCounter.Reset();
        _asterTwoBehaviorsCounter.Reset();
        _wolverineNoBehaviorCounter.Reset();
        _wolverineTwoBehaviorsCounter.Reset();
    }

    public void AssertCountersAfterDualPass()
    {
        AssertDualPass(_asterNoBehaviorCounter, withBehaviors: false, expectPublish: true, "AsterGenerated(0)");
        AssertDualPass(_asterTwoBehaviorsCounter, withBehaviors: true, expectPublish: false, "AsterGenerated(2)");
        AssertDualPass(_wolverineNoBehaviorCounter, withBehaviors: false, expectPublish: true, "Wolverine(0)");
        AssertDualPass(_wolverineTwoBehaviorsCounter, withBehaviors: true, expectPublish: false, "Wolverine(2)");
    }

    public void Dispose()
    {
        StopAndDisposeHost(WolverineNoBehaviorHost);
        StopAndDisposeHost(WolverineTwoBehaviorsHost);
        AsterNoBehaviorProvider.Dispose();
        AsterTwoBehaviorsProvider.Dispose();
    }

    private static void StopAndDisposeHost(IHost host)
    {
        try
        {
            host.StopAsync().GetAwaiter().GetResult();
        }
        finally
        {
            if (host is IAsyncDisposable asyncDisposable)
            {
                asyncDisposable.DisposeAsync().AsTask().GetAwaiter().GetResult();
            }
            else
            {
                host.Dispose();
            }
        }
    }

    private static void AssertNoDisposableFixtures()
    {
        Type[] fixtureTypes =
        [
            typeof(AsterFrameworkBenchRequestProcessor),
            typeof(AsterFrameworkPassThroughBehaviorOne<,>),
            typeof(AsterFrameworkPassThroughBehaviorTwo<,>),
            typeof(AsterFrameworkNotificationProcessorOne),
            typeof(AsterFrameworkNotificationProcessorTwo),
            typeof(WolverineNoBehaviorHandler),
            typeof(WolverineTwoBehaviorsHandler),
            typeof(WolverineMiddlewareOne),
            typeof(WolverineMiddlewareTwo),
            typeof(WolverineNotificationHandlerOne),
            typeof(WolverineNotificationHandlerTwo),
        ];

        foreach (var type in fixtureTypes)
        {
            FrameworkParity.Require(
                !typeof(IDisposable).IsAssignableFrom(type) && !typeof(IAsyncDisposable).IsAssignableFrom(type),
                $"Fixture type '{type.FullName}' must not implement IDisposable or IAsyncDisposable (ADR-024 §1).");
        }
    }

    private static ServiceProvider BuildAsterProvider(
        FrameworkBenchCounter counter,
        bool withBehaviors,
        string label)
    {
        var services = new ServiceCollection();
        services.AddSingleton(counter);

        AsterMediatorOptions? capturedOptions = null;
        services.AddAsterMediator(o =>
        {
            capturedOptions = o;
            o.UseGeneratedRegistrations = true;
            o.MediatorLifetime = ServiceLifetime.Transient;
            o.HandlerLifetime = ServiceLifetime.Transient;
            o.RegisterServicesFromAssemblyContaining<AsterFrameworkBenchRequestProcessor>();
            if (withBehaviors)
            {
                o.AddOpenBehavior(typeof(AsterFrameworkPassThroughBehaviorOne<,>));
                o.AddOpenBehavior(typeof(AsterFrameworkPassThroughBehaviorTwo<,>));
            }
        });

        FrameworkParity.Require(capturedOptions is not null, $"{label}: options delegate was not invoked.");
        var reflectionScanCount = ReadInternalIntProperty(capturedOptions!, "ReflectionScanCount");
        var generatedModuleUseCount = ReadInternalIntProperty(capturedOptions!, "GeneratedModuleUseCount");
        FrameworkParity.Require(
            generatedModuleUseCount == 1 && reflectionScanCount == 0,
            $"{label}: expected generated module registration (generated={generatedModuleUseCount}, reflection={reflectionScanCount}).");

        AssertTransientRegistrations(services, typeof(Aster.Mediator.ISender), label);
        AssertTransientRegistrations(services, typeof(Aster.Mediator.IPublisher), label);
        AssertTransientRegistrations(services, typeof(AsterFrameworkBenchRequestProcessor), label);
        AssertTransientRegistrations(services, typeof(AsterFrameworkNotificationProcessorOne), label);
        AssertTransientRegistrations(services, typeof(AsterFrameworkNotificationProcessorTwo), label);
        if (withBehaviors)
        {
            AssertTransientRegistrations(services, typeof(AsterFrameworkPassThroughBehaviorOne<,>), label);
            AssertTransientRegistrations(services, typeof(AsterFrameworkPassThroughBehaviorTwo<,>), label);
        }

        return services.BuildServiceProvider();
    }

    private static IHost BuildWolverineHost(FrameworkBenchCounter counter, bool withBehaviors)
    {
        var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings
        {
            DisableDefaults = true,
        });
        builder.Services.AddSingleton(counter);
        builder.UseWolverine(opts =>
        {
            opts.CodeGeneration.TypeLoadMode = TypeLoadMode.Dynamic;
            opts.Discovery.DisableConventionalDiscovery();
            if (withBehaviors)
            {
                opts.Discovery.IncludeType<WolverineTwoBehaviorsHandler>();
            }
            else
            {
                opts.Discovery
                    .IncludeType<WolverineNoBehaviorHandler>()
                    .IncludeType<WolverineNotificationHandlerOne>()
                    .IncludeType<WolverineNotificationHandlerTwo>();
            }
        });

        return builder.Build();
    }

    private static void VerifyAsterProvider(
        ServiceProvider provider,
        FrameworkBenchCounter counter,
        bool withBehaviors,
        string label,
        bool verifyScopePerRequest)
    {
        counter.Reset();
        counter.TrackInstances = true;

        int first;
        int second;
        if (verifyScopePerRequest)
        {
            using (var s1 = provider.CreateScope())
            {
                first = s1.ServiceProvider.GetRequiredService<Aster.Mediator.ISender>().Send(AsterRequest).GetAwaiter().GetResult();
            }

            using (var s2 = provider.CreateScope())
            {
                second = s2.ServiceProvider.GetRequiredService<Aster.Mediator.ISender>().Send(AsterRequest).GetAwaiter().GetResult();
            }
        }
        else
        {
            using var scope = provider.CreateScope();
            var sender = scope.ServiceProvider.GetRequiredService<Aster.Mediator.ISender>();
            first = sender.Send(AsterRequest).GetAwaiter().GetResult();
            second = sender.Send(AsterRequest).GetAwaiter().GetResult();
        }

        FrameworkParity.Require(first == 43 && second == 43, $"{label}: Send returned {first}, {second}; expected 43.");
        AssertTwoSendCounters(counter, withBehaviors, expectDistinctInstances: true, label);

        if (!withBehaviors)
        {
            using var scope = provider.CreateScope();
            scope.ServiceProvider.GetRequiredService<Aster.Mediator.IPublisher>().Publish(AsterNotification).GetAwaiter().GetResult();
            FrameworkParity.Require(
                counter.NotificationOneCount == 1 && counter.NotificationTwoCount == 1,
                $"{label}: Publish invoked ({counter.NotificationOneCount}, {counter.NotificationTwoCount}) handlers, expected (1, 1).");
        }

        counter.TrackInstances = false;
        counter.Reset();
    }

    private static void VerifyWolverineHost(
        IHost host,
        FrameworkBenchCounter counter,
        bool withBehaviors,
        string label,
        bool verifyScopePerRequest)
    {
        counter.Reset();
        counter.TrackInstances = true;

        int first;
        int second;
        if (verifyScopePerRequest)
        {
            var s1 = host.Services.CreateAsyncScope();
            try
            {
                var bus1 = s1.ServiceProvider.GetRequiredService<IMessageBus>();
                first = withBehaviors
                    ? bus1.InvokeAsync<int>(WolverineTwoBehaviorsReq).GetAwaiter().GetResult()
                    : bus1.InvokeAsync<int>(WolverineNoBehaviorReq).GetAwaiter().GetResult();
            }
            finally
            {
                s1.DisposeAsync().AsTask().GetAwaiter().GetResult();
            }

            var s2 = host.Services.CreateAsyncScope();
            try
            {
                var bus2 = s2.ServiceProvider.GetRequiredService<IMessageBus>();
                second = withBehaviors
                    ? bus2.InvokeAsync<int>(WolverineTwoBehaviorsReq).GetAwaiter().GetResult()
                    : bus2.InvokeAsync<int>(WolverineNoBehaviorReq).GetAwaiter().GetResult();
            }
            finally
            {
                s2.DisposeAsync().AsTask().GetAwaiter().GetResult();
            }
        }
        else
        {
            var scope = host.Services.CreateAsyncScope();
            try
            {
                var bus = scope.ServiceProvider.GetRequiredService<IMessageBus>();
                if (withBehaviors)
                {
                    first = bus.InvokeAsync<int>(WolverineTwoBehaviorsReq).GetAwaiter().GetResult();
                    second = bus.InvokeAsync<int>(WolverineTwoBehaviorsReq).GetAwaiter().GetResult();
                }
                else
                {
                    first = bus.InvokeAsync<int>(WolverineNoBehaviorReq).GetAwaiter().GetResult();
                    second = bus.InvokeAsync<int>(WolverineNoBehaviorReq).GetAwaiter().GetResult();
                }
            }
            finally
            {
                scope.DisposeAsync().AsTask().GetAwaiter().GetResult();
            }
        }

        FrameworkParity.Require(first == 43 && second == 43, $"{label}: InvokeAsync returned {first}, {second}; expected 43.");
        AssertTwoSendCounters(counter, withBehaviors, expectDistinctInstances: true, label);

        if (!withBehaviors)
        {
            var scope = host.Services.CreateAsyncScope();
            try
            {
                var bus = scope.ServiceProvider.GetRequiredService<IMessageBus>();
                bus.InvokeAsync(WolverineNotification).GetAwaiter().GetResult();
                FrameworkParity.Require(
                    counter.NotificationOneCount == 1 && counter.NotificationTwoCount == 1,
                    $"{label}: InvokeAsync(notification) invoked ({counter.NotificationOneCount}, {counter.NotificationTwoCount}) handlers, expected (1, 1).");
            }
            finally
            {
                scope.DisposeAsync().AsTask().GetAwaiter().GetResult();
            }
        }

        counter.TrackInstances = false;
        counter.Reset();
    }

    private static void AssertTransientRegistrations(
        IServiceCollection services,
        Type serviceType,
        string label,
        int expectedCount = 1)
    {
        var descriptors = services.Where(d => d.ServiceType == serviceType).ToArray();
        FrameworkParity.Require(
            descriptors.Length == expectedCount,
            $"{label}: expected {expectedCount} descriptor(s) for {serviceType.Name}, found {descriptors.Length}.");

        foreach (var descriptor in descriptors)
        {
            FrameworkParity.Require(
                descriptor.Lifetime == ServiceLifetime.Transient,
                $"{label}: descriptor for {serviceType.Name} has lifetime {descriptor.Lifetime}, expected Transient.");
        }
    }

    private static void AssertTwoSendCounters(
        FrameworkBenchCounter counter,
        bool withBehaviors,
        bool expectDistinctInstances,
        string label)
    {
        FrameworkParity.Require(counter.HandlerCount == 2, $"{label}: expected HandlerCount=2, got {counter.HandlerCount}.");
        if (expectDistinctInstances)
        {
            FrameworkParity.Require(counter.SawDistinctHandlers, $"{label}: handler instances were not distinct across two calls.");
        }

        var expectedBehaviorCalls = withBehaviors ? 2 : 0;
        FrameworkParity.Require(
            counter.BehaviorOneCount == expectedBehaviorCalls && counter.BehaviorTwoCount == expectedBehaviorCalls,
            $"{label}: expected behavior calls ({expectedBehaviorCalls}, {expectedBehaviorCalls}), got ({counter.BehaviorOneCount}, {counter.BehaviorTwoCount}).");

        if (withBehaviors && expectDistinctInstances)
        {
            FrameworkParity.Require(counter.SawDistinctBehaviorOne, $"{label}: middleware 1 was not distinct across two calls.");
            FrameworkParity.Require(counter.SawDistinctBehaviorTwo, $"{label}: middleware 2 was not distinct across two calls.");
        }
    }

    private static void AssertDualPass(FrameworkBenchCounter counter, bool withBehaviors, bool expectPublish, string label)
    {
        FrameworkParity.Require(counter.HandlerCount == 2, $"{label}: expected HandlerCount=2 across ResolveOnce+ScopePerRequest, got {counter.HandlerCount}.");
        var expectedBehaviorCount = withBehaviors ? 2 : 0;
        FrameworkParity.Require(
            counter.BehaviorOneCount == expectedBehaviorCount && counter.BehaviorTwoCount == expectedBehaviorCount,
            $"{label}: expected behavior calls ({expectedBehaviorCount}, {expectedBehaviorCount}), got ({counter.BehaviorOneCount}, {counter.BehaviorTwoCount}).");

        var expectedNotifications = expectPublish ? 2 : 0;
        FrameworkParity.Require(
            counter.NotificationOneCount == expectedNotifications && counter.NotificationTwoCount == expectedNotifications,
            $"{label}: expected notification calls ({expectedNotifications}, {expectedNotifications}), got ({counter.NotificationOneCount}, {counter.NotificationTwoCount}).");
    }

    private static int ReadInternalIntProperty(AsterMediatorOptions options, string propertyName)
    {
        var prop = typeof(AsterMediatorOptions).GetProperty(propertyName, BindingFlags.Instance | BindingFlags.NonPublic);
        FrameworkParity.Require(prop is not null, $"Missing internal property AsterMediatorOptions.{propertyName}.");
        return (int)prop!.GetValue(options)!;
    }
}
