using System.Reflection;
using Aster.Mediator;
using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Configs;
using Foundatio.Mediator;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Benchmarks.Comparison.Foundatio;

/// <summary>
/// Resolve-once comparison between ASTER generated registration and Foundatio.Mediator 1.3.3
/// (tech-design-p10 §2.1, §2.2; ADR-024), isolated in its own assembly so Foundatio's interceptors
/// and convention discovery do not scan fixtures of other libraries.
/// </summary>
[MemoryDiagnoser]
[GroupBenchmarksBy(BenchmarkLogicalGroupRule.ByCategory)]
public class FoundatioResolveOnceBenchmarks
{
    private FoundatioBenchmarkSuite _suite = null!;
    private IServiceScope _asterNoBehaviorScope = null!;
    private IServiceScope _asterTwoBehaviorsScope = null!;
    private IServiceScope _foundatioNoBehaviorScope = null!;
    private IServiceScope _foundatioTwoBehaviorsScope = null!;

    private Aster.Mediator.ISender _asterSenderNoBehavior = null!;
    private Aster.Mediator.ISender _asterSenderTwoBehaviors = null!;
    private Aster.Mediator.IPublisher _asterPublisher = null!;
    private global::Foundatio.Mediator.IMediator _foundatioNoBehavior = null!;
    private global::Foundatio.Mediator.IMediator _foundatioTwoBehaviors = null!;

    [GlobalSetup]
    public void Setup()
    {
        _suite = FoundatioBenchmarkSuite.CreateAndVerify(verifyScopePerRequest: false);

        _asterNoBehaviorScope = _suite.AsterNoBehaviorProvider.CreateScope();
        _asterTwoBehaviorsScope = _suite.AsterTwoBehaviorsProvider.CreateScope();
        _foundatioNoBehaviorScope = _suite.FoundatioNoBehaviorProvider.CreateScope();
        _foundatioTwoBehaviorsScope = _suite.FoundatioTwoBehaviorsProvider.CreateScope();

        _asterSenderNoBehavior = _asterNoBehaviorScope.ServiceProvider.GetRequiredService<Aster.Mediator.ISender>();
        _asterSenderTwoBehaviors = _asterTwoBehaviorsScope.ServiceProvider.GetRequiredService<Aster.Mediator.ISender>();
        _asterPublisher = _asterNoBehaviorScope.ServiceProvider.GetRequiredService<Aster.Mediator.IPublisher>();

        _foundatioNoBehavior = _foundatioNoBehaviorScope.ServiceProvider.GetRequiredService<global::Foundatio.Mediator.IMediator>();
        _foundatioTwoBehaviors = _foundatioTwoBehaviorsScope.ServiceProvider.GetRequiredService<global::Foundatio.Mediator.IMediator>();
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        _asterNoBehaviorScope.Dispose();
        _asterTwoBehaviorsScope.Dispose();
        _foundatioNoBehaviorScope.Dispose();
        _foundatioTwoBehaviorsScope.Dispose();
        _suite.Dispose();
    }

    internal void ResetCountersForVerification() => _suite.ResetCounters();

    internal void AssertCountersAfterSinglePass(string label) => _suite.AssertCountersAfterSinglePass(label);

    [Benchmark(Baseline = true)]
    [BenchmarkCategory("Send_NoBehavior")]
    public Task<int> Send_NoBehavior_AsterGenerated() =>
        _asterSenderNoBehavior.Send(FoundatioBenchmarkSuite.AsterRequest);

    [Benchmark]
    [BenchmarkCategory("Send_NoBehavior")]
    public ValueTask<int> Send_NoBehavior_Foundatio() =>
        _foundatioNoBehavior.InvokeAsync(FoundatioBenchmarkSuite.FoundatioNoBehaviorReq);

    [Benchmark(Baseline = true)]
    [BenchmarkCategory("Send_TwoBehaviors")]
    public Task<int> Send_TwoBehaviors_AsterGenerated() =>
        _asterSenderTwoBehaviors.Send(FoundatioBenchmarkSuite.AsterRequest);

    [Benchmark]
    [BenchmarkCategory("Send_TwoBehaviors")]
    public ValueTask<int> Send_TwoBehaviors_Foundatio() =>
        _foundatioTwoBehaviors.InvokeAsync(FoundatioBenchmarkSuite.FoundatioTwoBehaviorsReq);

    [Benchmark(Baseline = true)]
    [BenchmarkCategory("Publish_TwoHandlers")]
    public Task Publish_TwoHandlers_AsterGenerated() =>
        _asterPublisher.Publish(FoundatioBenchmarkSuite.AsterNotification);

    [Benchmark]
    [BenchmarkCategory("Publish_TwoHandlers")]
    public ValueTask Publish_TwoHandlers_Foundatio() =>
        _foundatioNoBehavior.PublishAsync(FoundatioBenchmarkSuite.FoundatioNotification);
}

/// <summary>
/// Scope-per-request comparison between ASTER generated registration and Foundatio.Mediator 1.3.3
/// (tech-design-p10 §2.1, §2.2; ADR-024): every invocation creates an <see cref="AsyncServiceScope"/>,
/// resolves the mediator/sender, dispatches, and disposes the scope.
/// </summary>
[MemoryDiagnoser]
[GroupBenchmarksBy(BenchmarkLogicalGroupRule.ByCategory)]
public class FoundatioScopePerRequestBenchmarks
{
    private FoundatioBenchmarkSuite _suite = null!;

    [GlobalSetup]
    public void Setup()
    {
        _suite = FoundatioBenchmarkSuite.CreateAndVerify(verifyScopePerRequest: true);
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        _suite.Dispose();
    }

    internal void ResetCountersForVerification() => _suite.ResetCounters();

    internal void AssertCountersAfterSinglePass(string label) => _suite.AssertCountersAfterSinglePass(label);

    [Benchmark(Baseline = true)]
    [BenchmarkCategory("Send_NoBehavior")]
    public async Task<int> Send_NoBehavior_AsterGenerated()
    {
        await using var s = _suite.AsterNoBehaviorProvider.CreateAsyncScope();
        var sender = s.ServiceProvider.GetRequiredService<Aster.Mediator.ISender>();
        return await sender.Send(FoundatioBenchmarkSuite.AsterRequest);
    }

    [Benchmark]
    [BenchmarkCategory("Send_NoBehavior")]
    public async ValueTask<int> Send_NoBehavior_Foundatio()
    {
        await using var s = _suite.FoundatioNoBehaviorProvider.CreateAsyncScope();
        var mediator = s.ServiceProvider.GetRequiredService<global::Foundatio.Mediator.IMediator>();
        return await mediator.InvokeAsync(FoundatioBenchmarkSuite.FoundatioNoBehaviorReq);
    }

    [Benchmark(Baseline = true)]
    [BenchmarkCategory("Send_TwoBehaviors")]
    public async Task<int> Send_TwoBehaviors_AsterGenerated()
    {
        await using var s = _suite.AsterTwoBehaviorsProvider.CreateAsyncScope();
        var sender = s.ServiceProvider.GetRequiredService<Aster.Mediator.ISender>();
        return await sender.Send(FoundatioBenchmarkSuite.AsterRequest);
    }

    [Benchmark]
    [BenchmarkCategory("Send_TwoBehaviors")]
    public async ValueTask<int> Send_TwoBehaviors_Foundatio()
    {
        await using var s = _suite.FoundatioTwoBehaviorsProvider.CreateAsyncScope();
        var mediator = s.ServiceProvider.GetRequiredService<global::Foundatio.Mediator.IMediator>();
        return await mediator.InvokeAsync(FoundatioBenchmarkSuite.FoundatioTwoBehaviorsReq);
    }

    [Benchmark(Baseline = true)]
    [BenchmarkCategory("Publish_TwoHandlers")]
    public async Task Publish_TwoHandlers_AsterGenerated()
    {
        await using var s = _suite.AsterNoBehaviorProvider.CreateAsyncScope();
        var publisher = s.ServiceProvider.GetRequiredService<Aster.Mediator.IPublisher>();
        await publisher.Publish(FoundatioBenchmarkSuite.AsterNotification);
    }

    [Benchmark]
    [BenchmarkCategory("Publish_TwoHandlers")]
    public async ValueTask Publish_TwoHandlers_Foundatio()
    {
        await using var s = _suite.FoundatioNoBehaviorProvider.CreateAsyncScope();
        var mediator = s.ServiceProvider.GetRequiredService<global::Foundatio.Mediator.IMediator>();
        await mediator.PublishAsync(FoundatioBenchmarkSuite.FoundatioNotification);
    }
}

internal sealed class FoundatioBenchmarkSuite : IDisposable
{
    public static readonly AsterFoundatioBenchRequest AsterRequest = new(42);
    public static readonly AsterFoundatioBenchNotification AsterNotification = new(42);
    public static readonly FoundatioNoBehaviorRequest FoundatioNoBehaviorReq = new(42);
    public static readonly FoundatioTwoBehaviorsRequest FoundatioTwoBehaviorsReq = new(42);
    public static readonly FoundatioBenchNotification FoundatioNotification = new(42);

    private readonly FoundatioBenchCounter _asterNoBehaviorCounter = new();
    private readonly FoundatioBenchCounter _asterTwoBehaviorsCounter = new();
    private readonly FoundatioBenchCounter _foundatioNoBehaviorCounter = new();
    private readonly FoundatioBenchCounter _foundatioTwoBehaviorsCounter = new();

    public ServiceProvider AsterNoBehaviorProvider { get; }
    public ServiceProvider AsterTwoBehaviorsProvider { get; }
    public ServiceProvider FoundatioNoBehaviorProvider { get; }
    public ServiceProvider FoundatioTwoBehaviorsProvider { get; }

    private FoundatioBenchmarkSuite()
    {
        AsterNoBehaviorProvider = BuildAsterProvider(_asterNoBehaviorCounter, withBehaviors: false, "Foundatio/AsterGenerated(0)");
        AsterTwoBehaviorsProvider = BuildAsterProvider(_asterTwoBehaviorsCounter, withBehaviors: true, "Foundatio/AsterGenerated(2)");
        FoundatioNoBehaviorProvider = BuildFoundatioProvider(_foundatioNoBehaviorCounter, "Foundatio(0)");
        FoundatioTwoBehaviorsProvider = BuildFoundatioProvider(_foundatioTwoBehaviorsCounter, "Foundatio(2)");
    }

    public static FoundatioBenchmarkSuite CreateAndVerify(bool verifyScopePerRequest)
    {
        var assembly = typeof(FoundatioBenchmarkSuite).Assembly;
        FoundatioParity.Require(
            assembly.GetCustomAttribute<AsterGeneratedMediatorModuleAttribute>() is not null,
            "Aster.Mediator.SourceGenerator did not emit AsterGeneratedMediatorModuleAttribute on Aster.Benchmarks.Comparison.Foundatio.");
        FoundatioParity.Require(
            assembly.GetCustomAttribute<FoundatioModuleAttribute>() is not null,
            "Foundatio.Mediator did not emit FoundatioModuleAttribute on Aster.Benchmarks.Comparison.Foundatio.");

        AssertNoDisposableFixtures();

        var suite = new FoundatioBenchmarkSuite();
        VerifyAsterProvider(suite.AsterNoBehaviorProvider, suite._asterNoBehaviorCounter, withBehaviors: false, "AsterGenerated(0)", verifyScopePerRequest);
        VerifyAsterProvider(suite.AsterTwoBehaviorsProvider, suite._asterTwoBehaviorsCounter, withBehaviors: true, "AsterGenerated(2)", verifyScopePerRequest);
        VerifyFoundatioProvider(suite.FoundatioNoBehaviorProvider, suite._foundatioNoBehaviorCounter, withBehaviors: false, "Foundatio(0)", verifyScopePerRequest);
        VerifyFoundatioProvider(suite.FoundatioTwoBehaviorsProvider, suite._foundatioTwoBehaviorsCounter, withBehaviors: true, "Foundatio(2)", verifyScopePerRequest);
        return suite;
    }

    public void ResetCounters()
    {
        _asterNoBehaviorCounter.Reset();
        _asterTwoBehaviorsCounter.Reset();
        _foundatioNoBehaviorCounter.Reset();
        _foundatioTwoBehaviorsCounter.Reset();
    }

    public void AssertCountersAfterSinglePass(string label)
    {
        AssertSinglePass(_asterNoBehaviorCounter, withBehaviors: false, expectPublish: true, $"{label}/AsterGenerated(0)");
        AssertSinglePass(_asterTwoBehaviorsCounter, withBehaviors: true, expectPublish: false, $"{label}/AsterGenerated(2)");
        AssertSinglePass(_foundatioNoBehaviorCounter, withBehaviors: false, expectPublish: true, $"{label}/Foundatio(0)");
        AssertSinglePass(_foundatioTwoBehaviorsCounter, withBehaviors: true, expectPublish: false, $"{label}/Foundatio(2)");
    }

    public void Dispose()
    {
        AsterNoBehaviorProvider.Dispose();
        AsterTwoBehaviorsProvider.Dispose();
        FoundatioNoBehaviorProvider.Dispose();
        FoundatioTwoBehaviorsProvider.Dispose();
    }

    private static void AssertNoDisposableFixtures()
    {
        Type[] fixtureTypes =
        [
            typeof(AsterFoundatioBenchRequestProcessor),
            typeof(AsterFoundatioPassThroughBehaviorOne<,>),
            typeof(AsterFoundatioPassThroughBehaviorTwo<,>),
            typeof(AsterFoundatioNotificationProcessorOne),
            typeof(AsterFoundatioNotificationProcessorTwo),
            typeof(FoundatioNoBehaviorHandler),
            typeof(FoundatioTwoBehaviorsHandler),
            typeof(FoundatioPassThroughMiddlewareOne),
            typeof(FoundatioPassThroughMiddlewareTwo),
            typeof(FoundatioNotificationOneHandler),
            typeof(FoundatioNotificationTwoHandler),
        ];

        foreach (var type in fixtureTypes)
        {
            FoundatioParity.Require(
                !typeof(IDisposable).IsAssignableFrom(type) && !typeof(IAsyncDisposable).IsAssignableFrom(type),
                $"Fixture type '{type.FullName}' must not implement IDisposable or IAsyncDisposable (ADR-024 §1).");
        }
    }

    private static ServiceProvider BuildAsterProvider(
        FoundatioBenchCounter counter,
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
            o.RegisterServicesFromAssemblyContaining<AsterFoundatioBenchRequestProcessor>();
            if (withBehaviors)
            {
                o.AddOpenBehavior(typeof(AsterFoundatioPassThroughBehaviorOne<,>));
                o.AddOpenBehavior(typeof(AsterFoundatioPassThroughBehaviorTwo<,>));
            }
        });

        FoundatioParity.Require(capturedOptions is not null, $"{label}: options delegate was not invoked.");
        var reflectionScanCount = ReadInternalIntProperty(capturedOptions!, "ReflectionScanCount");
        var generatedModuleUseCount = ReadInternalIntProperty(capturedOptions!, "GeneratedModuleUseCount");
        FoundatioParity.Require(
            generatedModuleUseCount == 1 && reflectionScanCount == 0,
            $"{label}: expected generated module registration (generated={generatedModuleUseCount}, reflection={reflectionScanCount}).");

        AssertTransientRegistrations(services, typeof(Aster.Mediator.ISender), label);
        AssertTransientRegistrations(services, typeof(Aster.Mediator.IPublisher), label);
        AssertTransientRegistrations(services, typeof(AsterFoundatioBenchRequestProcessor), label);
        AssertTransientRegistrations(services, typeof(AsterFoundatioNotificationProcessorOne), label);
        AssertTransientRegistrations(services, typeof(AsterFoundatioNotificationProcessorTwo), label);
        if (withBehaviors)
        {
            AssertTransientRegistrations(services, typeof(AsterFoundatioPassThroughBehaviorOne<,>), label);
            AssertTransientRegistrations(services, typeof(AsterFoundatioPassThroughBehaviorTwo<,>), label);
        }

        return services.BuildServiceProvider();
    }

    private static ServiceProvider BuildFoundatioProvider(
        FoundatioBenchCounter counter,
        string label)
    {
        var services = new ServiceCollection();
        services.AddSingleton(counter);
        global::Foundatio.Mediator.MediatorExtensions.AddMediator(
            services,
            b => b.SetMediatorLifetime(ServiceLifetime.Transient));

        AssertTransientRegistrations(services, typeof(global::Foundatio.Mediator.IMediator), label);
        AssertTransientRegistrations(services, typeof(FoundatioNoBehaviorHandler), label);
        AssertTransientRegistrations(services, typeof(FoundatioTwoBehaviorsHandler), label);
        AssertTransientRegistrations(services, typeof(FoundatioPassThroughMiddlewareOne), label);
        AssertTransientRegistrations(services, typeof(FoundatioPassThroughMiddlewareTwo), label);
        AssertTransientRegistrations(services, typeof(FoundatioNotificationOneHandler), label);
        AssertTransientRegistrations(services, typeof(FoundatioNotificationTwoHandler), label);

        var registry = services
            .Select(d => d.ImplementationInstance)
            .OfType<HandlerRegistry>()
            .SingleOrDefault();
        FoundatioParity.Require(registry is not null, $"{label}: HandlerRegistry was not registered.");
        FoundatioParity.Require(
            registry!.GetRegistrationsForMessageType(typeof(AsterFoundatioBenchRequest)).Count == 0
            && registry.GetRegistrationsForMessageType(typeof(AsterFoundatioBenchNotification)).Count == 0,
            $"{label}: Foundatio scanned ASTER *Processor fixture types unexpectedly.");

        return services.BuildServiceProvider();
    }

    private static void VerifyAsterProvider(
        ServiceProvider provider,
        FoundatioBenchCounter counter,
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

        FoundatioParity.Require(first == 43 && second == 43, $"{label}: Send returned {first}, {second}; expected 43.");
        AssertTwoSendCounters(counter, withBehaviors, label);

        if (!withBehaviors)
        {
            using var scope = provider.CreateScope();
            scope.ServiceProvider.GetRequiredService<Aster.Mediator.IPublisher>().Publish(AsterNotification).GetAwaiter().GetResult();
            FoundatioParity.Require(
                counter.NotificationOneCount == 1 && counter.NotificationTwoCount == 1,
                $"{label}: Publish invoked ({counter.NotificationOneCount}, {counter.NotificationTwoCount}) handlers, expected (1, 1).");
        }

        counter.TrackInstances = false;
        counter.Reset();
    }

    private static void VerifyFoundatioProvider(
        ServiceProvider provider,
        FoundatioBenchCounter counter,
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
                var m1 = s1.ServiceProvider.GetRequiredService<global::Foundatio.Mediator.IMediator>();
                first = withBehaviors
                    ? m1.InvokeAsync(FoundatioTwoBehaviorsReq).AsTask().GetAwaiter().GetResult()
                    : m1.InvokeAsync(FoundatioNoBehaviorReq).AsTask().GetAwaiter().GetResult();
            }

            using (var s2 = provider.CreateScope())
            {
                var m2 = s2.ServiceProvider.GetRequiredService<global::Foundatio.Mediator.IMediator>();
                second = withBehaviors
                    ? m2.InvokeAsync(FoundatioTwoBehaviorsReq).AsTask().GetAwaiter().GetResult()
                    : m2.InvokeAsync(FoundatioNoBehaviorReq).AsTask().GetAwaiter().GetResult();
            }
        }
        else
        {
            using var scope = provider.CreateScope();
            var m = scope.ServiceProvider.GetRequiredService<global::Foundatio.Mediator.IMediator>();
            if (withBehaviors)
            {
                first = m.InvokeAsync(FoundatioTwoBehaviorsReq).AsTask().GetAwaiter().GetResult();
                second = m.InvokeAsync(FoundatioTwoBehaviorsReq).AsTask().GetAwaiter().GetResult();
            }
            else
            {
                first = m.InvokeAsync(FoundatioNoBehaviorReq).AsTask().GetAwaiter().GetResult();
                second = m.InvokeAsync(FoundatioNoBehaviorReq).AsTask().GetAwaiter().GetResult();
            }
        }

        FoundatioParity.Require(first == 43 && second == 43, $"{label}: InvokeAsync returned {first}, {second}; expected 43.");
        AssertTwoSendCounters(counter, withBehaviors, label);

        if (!withBehaviors)
        {
            using var scope = provider.CreateScope();
            scope.ServiceProvider.GetRequiredService<global::Foundatio.Mediator.IMediator>()
                .PublishAsync(FoundatioNotification).AsTask().GetAwaiter().GetResult();
            FoundatioParity.Require(
                counter.NotificationOneCount == 1 && counter.NotificationTwoCount == 1,
                $"{label}: PublishAsync invoked ({counter.NotificationOneCount}, {counter.NotificationTwoCount}) handlers, expected (1, 1).");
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
        FoundatioParity.Require(
            descriptors.Length == expectedCount,
            $"{label}: expected {expectedCount} descriptor(s) for {serviceType.Name}, found {descriptors.Length}.");

        foreach (var descriptor in descriptors)
        {
            FoundatioParity.Require(
                descriptor.Lifetime == ServiceLifetime.Transient,
                $"{label}: descriptor for {serviceType.Name} has lifetime {descriptor.Lifetime}, expected Transient.");
        }
    }

    private static void AssertTwoSendCounters(
        FoundatioBenchCounter counter,
        bool withBehaviors,
        string label)
    {
        FoundatioParity.Require(counter.HandlerCount == 2, $"{label}: expected HandlerCount=2, got {counter.HandlerCount}.");
        FoundatioParity.Require(counter.SawDistinctHandlers, $"{label}: handler instances were not distinct across two calls.");

        var expectedBehaviorCalls = withBehaviors ? 2 : 0;
        FoundatioParity.Require(
            counter.BehaviorOneCount == expectedBehaviorCalls && counter.BehaviorTwoCount == expectedBehaviorCalls,
            $"{label}: expected behavior calls ({expectedBehaviorCalls}, {expectedBehaviorCalls}), got ({counter.BehaviorOneCount}, {counter.BehaviorTwoCount}).");

        if (withBehaviors)
        {
            FoundatioParity.Require(counter.SawDistinctBehaviorOne, $"{label}: middleware 1 was not distinct across two calls.");
            FoundatioParity.Require(counter.SawDistinctBehaviorTwo, $"{label}: middleware 2 was not distinct across two calls.");
        }
    }

    private static void AssertSinglePass(FoundatioBenchCounter counter, bool withBehaviors, bool expectPublish, string label)
    {
        FoundatioParity.Require(counter.HandlerCount == 1, $"{label}: expected HandlerCount=1, got {counter.HandlerCount}.");
        var expectedBehaviorCount = withBehaviors ? 1 : 0;
        FoundatioParity.Require(
            counter.BehaviorOneCount == expectedBehaviorCount && counter.BehaviorTwoCount == expectedBehaviorCount,
            $"{label}: expected behavior calls ({expectedBehaviorCount}, {expectedBehaviorCount}), got ({counter.BehaviorOneCount}, {counter.BehaviorTwoCount}).");

        var expectedNotifications = expectPublish ? 1 : 0;
        FoundatioParity.Require(
            counter.NotificationOneCount == expectedNotifications && counter.NotificationTwoCount == expectedNotifications,
            $"{label}: expected notification calls ({expectedNotifications}, {expectedNotifications}), got ({counter.NotificationOneCount}, {counter.NotificationTwoCount}).");
    }

    private static int ReadInternalIntProperty(AsterMediatorOptions options, string propertyName)
    {
        var prop = typeof(AsterMediatorOptions).GetProperty(propertyName, BindingFlags.Instance | BindingFlags.NonPublic);
        FoundatioParity.Require(prop is not null, $"Missing internal property AsterMediatorOptions.{propertyName}.");
        return (int)prop!.GetValue(options)!;
    }
}
