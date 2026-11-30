using System.Reflection;
using Aster.Benchmarks.Comparison.AsterMediator;
using Aster.Benchmarks.Comparison.MediatR;
using Aster.Benchmarks.Comparison.Shared;
using Aster.Mediator;
using BenchmarkDotNet.Attributes;
using Comparison.MartinothamarMediator;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Benchmarks.Comparison;

/// <summary>
/// Cross-library mediator comparison across ASTER (runtime reflection vs generated module), MediatR 12.5.0,
/// and Mediator 3.0.2 (martinothamar), all using <see cref="ServiceCollection"/> with <see cref="ServiceLifetime.Transient"/>
/// handlers and behaviors and one scope per iteration setup (tech-design-p6-p9 §5.5, §R1.12).
/// </summary>
[MemoryDiagnoser]
public class MediatorComparisonBenchmarks
{
    private ServiceProvider _asterRuntimeNoBehaviorProvider = null!;
    private ServiceProvider _asterRuntimeTwoBehaviorsProvider = null!;
    private ServiceProvider _asterGeneratedNoBehaviorProvider = null!;
    private ServiceProvider _asterGeneratedTwoBehaviorsProvider = null!;
    private ServiceProvider _mediatRNoBehaviorProvider = null!;
    private ServiceProvider _mediatRTwoBehaviorsProvider = null!;
    private ServiceProvider _mediatorNoBehaviorProvider = null!;
    private ServiceProvider _mediatorTwoBehaviorsProvider = null!;

    private IServiceScope? _asterRuntimeNoBehaviorScope;
    private IServiceScope? _asterRuntimeTwoBehaviorsScope;
    private IServiceScope? _asterGeneratedNoBehaviorScope;
    private IServiceScope? _asterGeneratedTwoBehaviorsScope;
    private IServiceScope? _mediatRNoBehaviorScope;
    private IServiceScope? _mediatRTwoBehaviorsScope;
    private IServiceScope? _mediatorNoBehaviorScope;
    private IServiceScope? _mediatorTwoBehaviorsScope;

    private Aster.Mediator.ISender _asterRuntimeSenderNoBehavior = null!;
    private Aster.Mediator.ISender _asterRuntimeSenderTwoBehaviors = null!;
    private Aster.Mediator.IPublisher _asterRuntimePublisher = null!;
    private Aster.Mediator.ISender _asterGeneratedSenderNoBehavior = null!;
    private Aster.Mediator.ISender _asterGeneratedSenderTwoBehaviors = null!;
    private Aster.Mediator.IPublisher _asterGeneratedPublisher = null!;
    private global::MediatR.ISender _mediatRSenderNoBehavior = null!;
    private global::MediatR.ISender _mediatRSenderTwoBehaviors = null!;
    private global::MediatR.IPublisher _mediatRPublisher = null!;
    private global::Mediator.ISender _mediatorSenderNoBehavior = null!;
    private global::Mediator.ISender _mediatorSenderTwoBehaviors = null!;
    private global::Mediator.IPublisher _mediatorPublisher = null!;

    private static readonly AsterBenchRequest AsterRequest = new(42);
    private static readonly AsterBenchNotification AsterNotification = new(42);
    private static readonly MediatRBenchRequest MediatRRequest = new(42);
    private static readonly MediatRBenchNotification MediatRNotification = new(42);
    private static readonly MartinothamarBenchRequest MediatorRequest = new(42);
    private static readonly MartinothamarBenchNotification MediatorNotification = new(42);

    [GlobalSetup]
    public void Setup()
    {
        ParityAssertions.Require(
            typeof(MediatorComparisonBenchmarks).Assembly.GetCustomAttribute<AsterGeneratedMediatorModuleAttribute>() is not null,
            "Aster.Mediator.SourceGenerator did not emit AsterGeneratedMediatorModuleAttribute on the Comparison assembly.");

        var asterRuntimeNoBehaviorCounter = new BenchInvocationCounter();
        var asterRuntimeTwoBehaviorsCounter = new BenchInvocationCounter();
        var asterGeneratedNoBehaviorCounter = new BenchInvocationCounter();
        var asterGeneratedTwoBehaviorsCounter = new BenchInvocationCounter();
        var mediatRNoBehaviorCounter = new BenchInvocationCounter();
        var mediatRTwoBehaviorsCounter = new BenchInvocationCounter();
        var mediatorNoBehaviorCounter = new BenchInvocationCounter();
        var mediatorTwoBehaviorsCounter = new BenchInvocationCounter();

        _asterRuntimeNoBehaviorProvider = BuildAsterProvider(asterRuntimeNoBehaviorCounter, useGenerated: false, withBehaviors: false, "AsterRuntime(0)");
        _asterRuntimeTwoBehaviorsProvider = BuildAsterProvider(asterRuntimeTwoBehaviorsCounter, useGenerated: false, withBehaviors: true, "AsterRuntime(2)");
        _asterGeneratedNoBehaviorProvider = BuildAsterProvider(asterGeneratedNoBehaviorCounter, useGenerated: true, withBehaviors: false, "AsterGenerated(0)");
        _asterGeneratedTwoBehaviorsProvider = BuildAsterProvider(asterGeneratedTwoBehaviorsCounter, useGenerated: true, withBehaviors: true, "AsterGenerated(2)");
        _mediatRNoBehaviorProvider = BuildMediatRProvider(mediatRNoBehaviorCounter, withBehaviors: false, "MediatR(0)");
        _mediatRTwoBehaviorsProvider = BuildMediatRProvider(mediatRTwoBehaviorsCounter, withBehaviors: true, "MediatR(2)");
        _mediatorNoBehaviorProvider = BuildMartinothamarProvider(mediatorNoBehaviorCounter, withBehaviors: false, "Mediator(0)");
        _mediatorTwoBehaviorsProvider = BuildMartinothamarProvider(mediatorTwoBehaviorsCounter, withBehaviors: true, "Mediator(2)");

        VerifyAsterProvider(_asterRuntimeNoBehaviorProvider, asterRuntimeNoBehaviorCounter, withBehaviors: false, "AsterRuntime(0)");
        VerifyAsterProvider(_asterRuntimeTwoBehaviorsProvider, asterRuntimeTwoBehaviorsCounter, withBehaviors: true, "AsterRuntime(2)");
        VerifyAsterProvider(_asterGeneratedNoBehaviorProvider, asterGeneratedNoBehaviorCounter, withBehaviors: false, "AsterGenerated(0)");
        VerifyAsterProvider(_asterGeneratedTwoBehaviorsProvider, asterGeneratedTwoBehaviorsCounter, withBehaviors: true, "AsterGenerated(2)");
        VerifyMediatRProvider(_mediatRNoBehaviorProvider, mediatRNoBehaviorCounter, withBehaviors: false, "MediatR(0)");
        VerifyMediatRProvider(_mediatRTwoBehaviorsProvider, mediatRTwoBehaviorsCounter, withBehaviors: true, "MediatR(2)");
        VerifyMartinothamarProvider(_mediatorNoBehaviorProvider, mediatorNoBehaviorCounter, withBehaviors: false, "Mediator(0)");
        VerifyMartinothamarProvider(_mediatorTwoBehaviorsProvider, mediatorTwoBehaviorsCounter, withBehaviors: true, "Mediator(2)");
    }

    [IterationSetup]
    public void IterationSetup()
    {
        _asterRuntimeNoBehaviorScope = _asterRuntimeNoBehaviorProvider.CreateScope();
        _asterRuntimeTwoBehaviorsScope = _asterRuntimeTwoBehaviorsProvider.CreateScope();
        _asterGeneratedNoBehaviorScope = _asterGeneratedNoBehaviorProvider.CreateScope();
        _asterGeneratedTwoBehaviorsScope = _asterGeneratedTwoBehaviorsProvider.CreateScope();
        _mediatRNoBehaviorScope = _mediatRNoBehaviorProvider.CreateScope();
        _mediatRTwoBehaviorsScope = _mediatRTwoBehaviorsProvider.CreateScope();
        _mediatorNoBehaviorScope = _mediatorNoBehaviorProvider.CreateScope();
        _mediatorTwoBehaviorsScope = _mediatorTwoBehaviorsProvider.CreateScope();

        _asterRuntimeSenderNoBehavior = _asterRuntimeNoBehaviorScope.ServiceProvider.GetRequiredService<Aster.Mediator.ISender>();
        _asterRuntimeSenderTwoBehaviors = _asterRuntimeTwoBehaviorsScope.ServiceProvider.GetRequiredService<Aster.Mediator.ISender>();
        _asterRuntimePublisher = _asterRuntimeNoBehaviorScope.ServiceProvider.GetRequiredService<Aster.Mediator.IPublisher>();

        _asterGeneratedSenderNoBehavior = _asterGeneratedNoBehaviorScope.ServiceProvider.GetRequiredService<Aster.Mediator.ISender>();
        _asterGeneratedSenderTwoBehaviors = _asterGeneratedTwoBehaviorsScope.ServiceProvider.GetRequiredService<Aster.Mediator.ISender>();
        _asterGeneratedPublisher = _asterGeneratedNoBehaviorScope.ServiceProvider.GetRequiredService<Aster.Mediator.IPublisher>();

        _mediatRSenderNoBehavior = _mediatRNoBehaviorScope.ServiceProvider.GetRequiredService<global::MediatR.ISender>();
        _mediatRSenderTwoBehaviors = _mediatRTwoBehaviorsScope.ServiceProvider.GetRequiredService<global::MediatR.ISender>();
        _mediatRPublisher = _mediatRNoBehaviorScope.ServiceProvider.GetRequiredService<global::MediatR.IPublisher>();

        _mediatorSenderNoBehavior = _mediatorNoBehaviorScope.ServiceProvider.GetRequiredService<global::Mediator.ISender>();
        _mediatorSenderTwoBehaviors = _mediatorTwoBehaviorsScope.ServiceProvider.GetRequiredService<global::Mediator.ISender>();
        _mediatorPublisher = _mediatorNoBehaviorScope.ServiceProvider.GetRequiredService<global::Mediator.IPublisher>();
    }

    [IterationCleanup]
    public void IterationCleanup()
    {
        _asterRuntimeNoBehaviorScope?.Dispose();
        _asterRuntimeTwoBehaviorsScope?.Dispose();
        _asterGeneratedNoBehaviorScope?.Dispose();
        _asterGeneratedTwoBehaviorsScope?.Dispose();
        _mediatRNoBehaviorScope?.Dispose();
        _mediatRTwoBehaviorsScope?.Dispose();
        _mediatorNoBehaviorScope?.Dispose();
        _mediatorTwoBehaviorsScope?.Dispose();

        _asterRuntimeNoBehaviorScope = null;
        _asterRuntimeTwoBehaviorsScope = null;
        _asterGeneratedNoBehaviorScope = null;
        _asterGeneratedTwoBehaviorsScope = null;
        _mediatRNoBehaviorScope = null;
        _mediatRTwoBehaviorsScope = null;
        _mediatorNoBehaviorScope = null;
        _mediatorTwoBehaviorsScope = null;
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        IterationCleanup();
        _asterRuntimeNoBehaviorProvider.Dispose();
        _asterRuntimeTwoBehaviorsProvider.Dispose();
        _asterGeneratedNoBehaviorProvider.Dispose();
        _asterGeneratedTwoBehaviorsProvider.Dispose();
        _mediatRNoBehaviorProvider.Dispose();
        _mediatRTwoBehaviorsProvider.Dispose();
        _mediatorNoBehaviorProvider.Dispose();
        _mediatorTwoBehaviorsProvider.Dispose();
    }

    [Benchmark]
    public Task<int> Send_NoBehavior_AsterRuntime() => _asterRuntimeSenderNoBehavior.Send(AsterRequest);

    [Benchmark]
    public Task<int> Send_NoBehavior_AsterGenerated() => _asterGeneratedSenderNoBehavior.Send(AsterRequest);

    [Benchmark]
    public Task<int> Send_NoBehavior_MediatR() => _mediatRSenderNoBehavior.Send(MediatRRequest);

    [Benchmark]
    public ValueTask<int> Send_NoBehavior_Mediator() => _mediatorSenderNoBehavior.Send(MediatorRequest);

    [Benchmark]
    public Task<int> Send_TwoBehaviors_AsterRuntime() => _asterRuntimeSenderTwoBehaviors.Send(AsterRequest);

    [Benchmark]
    public Task<int> Send_TwoBehaviors_AsterGenerated() => _asterGeneratedSenderTwoBehaviors.Send(AsterRequest);

    [Benchmark]
    public Task<int> Send_TwoBehaviors_MediatR() => _mediatRSenderTwoBehaviors.Send(MediatRRequest);

    [Benchmark]
    public ValueTask<int> Send_TwoBehaviors_Mediator() => _mediatorSenderTwoBehaviors.Send(MediatorRequest);

    [Benchmark]
    public Task Publish_TwoHandlers_AsterRuntime() => _asterRuntimePublisher.Publish(AsterNotification);

    [Benchmark]
    public Task Publish_TwoHandlers_AsterGenerated() => _asterGeneratedPublisher.Publish(AsterNotification);

    [Benchmark]
    public Task Publish_TwoHandlers_MediatR() => _mediatRPublisher.Publish(MediatRNotification);

    [Benchmark]
    public ValueTask Publish_TwoHandlers_Mediator() => _mediatorPublisher.Publish(MediatorNotification);

    private static ServiceProvider BuildAsterProvider(
        BenchInvocationCounter counter,
        bool useGenerated,
        bool withBehaviors,
        string label)
    {
        var services = new ServiceCollection();
        services.AddSingleton(counter);

        AsterMediatorOptions? capturedOptions = null;
        services.AddAsterMediator(o =>
        {
            capturedOptions = o;
            o.UseGeneratedRegistrations = useGenerated;
            o.MediatorLifetime = ServiceLifetime.Transient;
            o.HandlerLifetime = ServiceLifetime.Transient;
            o.RegisterServicesFromAssemblyContaining<AsterBenchRequestHandler>();
            if (withBehaviors)
            {
                o.AddOpenBehavior(typeof(AsterPassThroughBehaviorOne<,>));
                o.AddOpenBehavior(typeof(AsterPassThroughBehaviorTwo<,>));
            }
        });

        ParityAssertions.Require(capturedOptions is not null, $"{label}: options delegate was not invoked.");
        var reflectionScanCount = ReadInternalIntProperty(capturedOptions!, "ReflectionScanCount");
        var generatedModuleUseCount = ReadInternalIntProperty(capturedOptions!, "GeneratedModuleUseCount");
        if (useGenerated)
        {
            ParityAssertions.Require(
                generatedModuleUseCount == 1 && reflectionScanCount == 0,
                $"{label}: expected generated module registration (generated={generatedModuleUseCount}, reflection={reflectionScanCount}).");
        }
        else
        {
            ParityAssertions.Require(
                reflectionScanCount == 1 && generatedModuleUseCount == 0,
                $"{label}: expected reflection scan (generated={generatedModuleUseCount}, reflection={reflectionScanCount}).");
        }

        ParityAssertions.AssertTransientRegistrations(services, typeof(Aster.Mediator.ISender), label);
        ParityAssertions.AssertTransientRegistrations(services, typeof(Aster.Mediator.IPublisher), label);
        ParityAssertions.AssertTransientRegistrations(services, typeof(AsterBenchRequestHandler), label);
        ParityAssertions.AssertTransientRegistrations(services, typeof(AsterNotificationHandlerOne), label);
        ParityAssertions.AssertTransientRegistrations(services, typeof(AsterNotificationHandlerTwo), label);
        if (withBehaviors)
        {
            ParityAssertions.AssertTransientRegistrations(services, typeof(AsterPassThroughBehaviorOne<,>), label);
            ParityAssertions.AssertTransientRegistrations(services, typeof(AsterPassThroughBehaviorTwo<,>), label);
        }

        return services.BuildServiceProvider();
    }

    private static ServiceProvider BuildMediatRProvider(
        BenchInvocationCounter counter,
        bool withBehaviors,
        string label)
    {
        var services = new ServiceCollection();
        services.AddSingleton(counter);
        services.AddMediatR(c =>
        {
            c.Lifetime = ServiceLifetime.Transient;
            c.RegisterServicesFromAssemblyContaining<MediatRBenchRequestHandler>();
            if (withBehaviors)
            {
                c.AddOpenBehavior(typeof(MediatRPassThroughBehaviorOne<,>), ServiceLifetime.Transient);
                c.AddOpenBehavior(typeof(MediatRPassThroughBehaviorTwo<,>), ServiceLifetime.Transient);
            }
        });

        ParityAssertions.AssertTransientRegistrations(services, typeof(global::MediatR.ISender), label);
        ParityAssertions.AssertTransientRegistrations(services, typeof(global::MediatR.IPublisher), label);
        ParityAssertions.AssertTransientRegistrations(services, typeof(global::MediatR.IRequestHandler<MediatRBenchRequest, int>), label);
        ParityAssertions.AssertTransientRegistrations(services, typeof(global::MediatR.INotificationHandler<MediatRBenchNotification>), label, expectedHandlerCount: 2);
        if (withBehaviors)
        {
            ParityAssertions.AssertTransientRegistrations(services, typeof(global::MediatR.IPipelineBehavior<,>), label, expectedHandlerCount: 2);
        }

        return services.BuildServiceProvider();
    }

    private static ServiceProvider BuildMartinothamarProvider(
        BenchInvocationCounter counter,
        bool withBehaviors,
        string label)
    {
        var services = new ServiceCollection();
        services.AddSingleton(counter);
        services.AddMediator();
        if (withBehaviors)
        {
            services.AddTransient(typeof(global::Mediator.IPipelineBehavior<,>), typeof(MartinothamarPassThroughBehaviorOne<,>));
            services.AddTransient(typeof(global::Mediator.IPipelineBehavior<,>), typeof(MartinothamarPassThroughBehaviorTwo<,>));
        }

        ParityAssertions.AssertTransientRegistrations(services, typeof(global::Mediator.ISender), label);
        ParityAssertions.AssertTransientRegistrations(services, typeof(global::Mediator.IPublisher), label);
        ParityAssertions.AssertTransientRegistrations(services, typeof(global::Mediator.IRequestHandler<MartinothamarBenchRequest, int>), label);
        ParityAssertions.AssertTransientRegistrations(services, typeof(global::Mediator.INotificationHandler<MartinothamarBenchNotification>), label, expectedHandlerCount: 2);
        if (withBehaviors)
        {
            ParityAssertions.AssertTransientRegistrations(services, typeof(global::Mediator.IPipelineBehavior<,>), label, expectedHandlerCount: 2);
        }

        return services.BuildServiceProvider();
    }

    private static void VerifyAsterProvider(
        ServiceProvider provider,
        BenchInvocationCounter counter,
        bool withBehaviors,
        string label)
    {
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<Aster.Mediator.ISender>();
        var publisher = scope.ServiceProvider.GetRequiredService<Aster.Mediator.IPublisher>();

        counter.Reset();
        counter.TrackInstances = true;

        var first = sender.Send(AsterRequest).GetAwaiter().GetResult();
        var second = sender.Send(AsterRequest).GetAwaiter().GetResult();
        ParityAssertions.Require(first == 43 && second == 43, $"{label}: Send returned {first}, {second}; expected 43.");
        AssertSendCounters(counter, withBehaviors, label);

        if (!withBehaviors)
        {
            publisher.Publish(AsterNotification).GetAwaiter().GetResult();
            ParityAssertions.Require(
                counter.NotificationOneCount == 1 && counter.NotificationTwoCount == 1,
                $"{label}: Publish invoked ({counter.NotificationOneCount}, {counter.NotificationTwoCount}) handlers, expected (1, 1).");
        }

        counter.TrackInstances = false;
        counter.Reset();
    }

    private static void VerifyMediatRProvider(
        ServiceProvider provider,
        BenchInvocationCounter counter,
        bool withBehaviors,
        string label)
    {
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<global::MediatR.ISender>();
        var publisher = scope.ServiceProvider.GetRequiredService<global::MediatR.IPublisher>();

        counter.Reset();
        counter.TrackInstances = true;

        var first = sender.Send(MediatRRequest).GetAwaiter().GetResult();
        var second = sender.Send(MediatRRequest).GetAwaiter().GetResult();
        ParityAssertions.Require(first == 43 && second == 43, $"{label}: Send returned {first}, {second}; expected 43.");
        AssertSendCounters(counter, withBehaviors, label);

        if (!withBehaviors)
        {
            publisher.Publish(MediatRNotification).GetAwaiter().GetResult();
            ParityAssertions.Require(
                counter.NotificationOneCount == 1 && counter.NotificationTwoCount == 1,
                $"{label}: Publish invoked ({counter.NotificationOneCount}, {counter.NotificationTwoCount}) handlers, expected (1, 1).");
        }

        counter.TrackInstances = false;
        counter.Reset();
    }

    private static void VerifyMartinothamarProvider(
        ServiceProvider provider,
        BenchInvocationCounter counter,
        bool withBehaviors,
        string label)
    {
        using var scope = provider.CreateScope();
        var sender = scope.ServiceProvider.GetRequiredService<global::Mediator.ISender>();
        var publisher = scope.ServiceProvider.GetRequiredService<global::Mediator.IPublisher>();

        counter.Reset();
        counter.TrackInstances = true;

        var first = sender.Send(MediatorRequest).AsTask().GetAwaiter().GetResult();
        var second = sender.Send(MediatorRequest).AsTask().GetAwaiter().GetResult();
        ParityAssertions.Require(first == 43 && second == 43, $"{label}: Send returned {first}, {second}; expected 43.");
        AssertSendCounters(counter, withBehaviors, label);

        if (!withBehaviors)
        {
            publisher.Publish(MediatorNotification).AsTask().GetAwaiter().GetResult();
            ParityAssertions.Require(
                counter.NotificationOneCount == 1 && counter.NotificationTwoCount == 1,
                $"{label}: Publish invoked ({counter.NotificationOneCount}, {counter.NotificationTwoCount}) handlers, expected (1, 1).");
        }

        counter.TrackInstances = false;
        counter.Reset();
    }

    private static void AssertSendCounters(BenchInvocationCounter counter, bool withBehaviors, string label)
    {
        ParityAssertions.Require(counter.HandlerCount == 2, $"{label}: expected HandlerCount=2, got {counter.HandlerCount}.");
        ParityAssertions.Require(counter.SawDistinctHandlers, $"{label}: handler instances were not Transient across two Send calls.");

        var expectedBehaviorCalls = withBehaviors ? 2 : 0;
        ParityAssertions.Require(
            counter.BehaviorOneCount == expectedBehaviorCalls && counter.BehaviorTwoCount == expectedBehaviorCalls,
            $"{label}: expected behavior calls ({expectedBehaviorCalls}, {expectedBehaviorCalls}), got ({counter.BehaviorOneCount}, {counter.BehaviorTwoCount}).");

        if (withBehaviors)
        {
            ParityAssertions.Require(counter.SawDistinctBehaviorOne, $"{label}: behavior 1 was not Transient across two Send calls.");
            ParityAssertions.Require(counter.SawDistinctBehaviorTwo, $"{label}: behavior 2 was not Transient across two Send calls.");
        }
    }

    private static int ReadInternalIntProperty(AsterMediatorOptions options, string propertyName)
    {
        var prop = typeof(AsterMediatorOptions).GetProperty(propertyName, BindingFlags.Instance | BindingFlags.NonPublic);
        ParityAssertions.Require(prop is not null, $"Missing internal property AsterMediatorOptions.{propertyName}.");
        return (int)prop!.GetValue(options)!;
    }
}
