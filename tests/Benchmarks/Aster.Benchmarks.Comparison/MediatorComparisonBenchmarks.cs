using System.Reflection;
using Aster.Benchmarks.Comparison.AsterMediator;
using Aster.Benchmarks.Comparison.MassTransitMediator;
using Aster.Benchmarks.Comparison.MediatR;
using Aster.Benchmarks.Comparison.Shared;
using Aster.Mediator;
using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Configs;
using Comparison.MartinothamarMediator;
using MassTransit;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Benchmarks.Comparison;

/// <summary>
/// Resolve-once Mediator comparison (tech-design-p10 §2.1, §2.2; ADR-024):
/// root provider, a single long-lived scope, and resolved senders/publishers/request-clients are created in
/// <c>[GlobalSetup]</c> without <c>[IterationSetup]</c>.
/// </summary>
/// <remarks>
/// Semantic differences (tech-design-p10 §2.2, ADR-024 §6):
/// <list type="bullet">
///   <item><description><b>ExecutionContext:</b> ASTER and MediatR return <c>Task</c>/<c>Task&lt;T&gt;</c> (isolated <c>AsyncLocal</c> flow); Mediator 3.0.2 returns <c>ValueTask</c>/<c>ValueTask&lt;T&gt;</c>; MassTransit returns <c>Task</c> across its async pipe.</description></item>
///   <item><description><b>Internal scope:</b> ASTER, MediatR, and Mediator 3.0.2 use the caller's DI scope (handlers/behaviors registered Transient); MassTransit creates/uses an internal consume scope and <c>ConsumeContext</c> (consumers/filters registered Scoped by <c>AddMediator</c>, with <c>IMediator</c> Singleton creating a per-message consume scope in ResolveOnce and <c>IScopedMediator</c> binding to the per-request scope in ScopePerRequest).</description></item>
///   <item><description><b>Startup validation:</b> ASTER validates duplicate handlers and open-behavior bindability eagerly; MediatR validates lazily; Mediator 3.0.2 validates via Roslyn source generator diagnostics; MassTransit builds pipe topology at startup.</description></item>
///   <item><description><b>Registration mechanism:</b> ASTER supports both reflection scanning (<c>AsterRuntime</c>) and generated registration modules (<c>AsterGenerated</c>); MediatR uses reflection assembly scanning; Mediator 3.0.2 uses Roslyn source generation; MassTransit uses explicit consumer registration + expression/pipe compilation.</description></item>
///   <item><description><b>Behavior model:</b> ASTER, MediatR, and Mediator 3.0.2 use <c>IPipelineBehavior&lt;,&gt;</c> wrapping the request handler; MassTransit uses <c>IFilter&lt;ConsumeContext&lt;T&gt;&gt;</c> via <c>UseConsumeFilter</c> on the consume pipe.</description></item>
/// </list>
/// </remarks>
[MemoryDiagnoser]
[GroupBenchmarksBy(BenchmarkLogicalGroupRule.ByCategory)]
public class MediatorResolveOnceBenchmarks
{
    private MediatorBenchmarkSuite _suite = null!;
    private IServiceScope _asterRuntimeNoBehaviorScope = null!;
    private IServiceScope _asterRuntimeTwoBehaviorsScope = null!;
    private IServiceScope _asterGeneratedNoBehaviorScope = null!;
    private IServiceScope _asterGeneratedTwoBehaviorsScope = null!;
    private IServiceScope _mediatRNoBehaviorScope = null!;
    private IServiceScope _mediatRTwoBehaviorsScope = null!;
    private IServiceScope _mediatorNoBehaviorScope = null!;
    private IServiceScope _mediatorTwoBehaviorsScope = null!;
    private IServiceScope _massTransitNoBehaviorScope = null!;
    private IServiceScope _massTransitTwoBehaviorsScope = null!;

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
    private global::MassTransit.IRequestClient<MassTransitBenchRequest> _massTransitClientNoBehavior = null!;
    private global::MassTransit.IRequestClient<MassTransitBenchRequest> _massTransitClientTwoBehaviors = null!;
    private global::MassTransit.Mediator.IMediator _massTransitPublisher = null!;

    [GlobalSetup]
    public void Setup()
    {
        _suite = MediatorBenchmarkSuite.CreateAndVerify(verifyScopePerRequest: false);

        _asterRuntimeNoBehaviorScope = _suite.AsterRuntimeNoBehaviorProvider.CreateScope();
        _asterRuntimeTwoBehaviorsScope = _suite.AsterRuntimeTwoBehaviorsProvider.CreateScope();
        _asterGeneratedNoBehaviorScope = _suite.AsterGeneratedNoBehaviorProvider.CreateScope();
        _asterGeneratedTwoBehaviorsScope = _suite.AsterGeneratedTwoBehaviorsProvider.CreateScope();
        _mediatRNoBehaviorScope = _suite.MediatRNoBehaviorProvider.CreateScope();
        _mediatRTwoBehaviorsScope = _suite.MediatRTwoBehaviorsProvider.CreateScope();
        _mediatorNoBehaviorScope = _suite.MediatorNoBehaviorProvider.CreateScope();
        _mediatorTwoBehaviorsScope = _suite.MediatorTwoBehaviorsProvider.CreateScope();
        _massTransitNoBehaviorScope = _suite.MassTransitNoBehaviorProvider.CreateScope();
        _massTransitTwoBehaviorsScope = _suite.MassTransitTwoBehaviorsProvider.CreateScope();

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

        var mtNoBehaviorMediator = _massTransitNoBehaviorScope.ServiceProvider.GetRequiredService<global::MassTransit.Mediator.IMediator>();
        var mtTwoBehaviorsMediator = _massTransitTwoBehaviorsScope.ServiceProvider.GetRequiredService<global::MassTransit.Mediator.IMediator>();
        _massTransitClientNoBehavior = mtNoBehaviorMediator.CreateRequestClient<MassTransitBenchRequest>();
        _massTransitClientTwoBehaviors = mtTwoBehaviorsMediator.CreateRequestClient<MassTransitBenchRequest>();
        _massTransitPublisher = mtNoBehaviorMediator;
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        _asterRuntimeNoBehaviorScope.Dispose();
        _asterRuntimeTwoBehaviorsScope.Dispose();
        _asterGeneratedNoBehaviorScope.Dispose();
        _asterGeneratedTwoBehaviorsScope.Dispose();
        _mediatRNoBehaviorScope.Dispose();
        _mediatRTwoBehaviorsScope.Dispose();
        _mediatorNoBehaviorScope.Dispose();
        _mediatorTwoBehaviorsScope.Dispose();
        DisposeScope(_massTransitNoBehaviorScope);
        DisposeScope(_massTransitTwoBehaviorsScope);
        _suite.Dispose();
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

    internal void ResetCountersForVerification() => _suite.ResetCounters();

    internal void AssertCountersAfterSinglePass(string label) => _suite.AssertCountersAfterSinglePass(label);

    [Benchmark]
    [BenchmarkCategory("Send_NoBehavior")]
    public Task<int> Send_NoBehavior_AsterRuntime() =>
        _asterRuntimeSenderNoBehavior.Send(MediatorBenchmarkSuite.AsterRequest);

    [Benchmark(Baseline = true)]
    [BenchmarkCategory("Send_NoBehavior")]
    public Task<int> Send_NoBehavior_AsterGenerated() =>
        _asterGeneratedSenderNoBehavior.Send(MediatorBenchmarkSuite.AsterRequest);

    [Benchmark]
    [BenchmarkCategory("Send_NoBehavior")]
    public Task<int> Send_NoBehavior_MediatR() =>
        _mediatRSenderNoBehavior.Send(MediatorBenchmarkSuite.MediatRRequest);

    [Benchmark]
    [BenchmarkCategory("Send_NoBehavior")]
    public ValueTask<int> Send_NoBehavior_Mediator() =>
        _mediatorSenderNoBehavior.Send(MediatorBenchmarkSuite.MediatorRequest);

    [Benchmark]
    [BenchmarkCategory("Send_NoBehavior")]
    public async Task<int> Send_NoBehavior_MassTransit()
    {
        var response = await _massTransitClientNoBehavior.GetResponse<MassTransitBenchResponse>(MediatorBenchmarkSuite.MassTransitRequest);
        return response.Message.Value;
    }

    [Benchmark]
    [BenchmarkCategory("Send_TwoBehaviors")]
    public Task<int> Send_TwoBehaviors_AsterRuntime() =>
        _asterRuntimeSenderTwoBehaviors.Send(MediatorBenchmarkSuite.AsterRequest);

    [Benchmark(Baseline = true)]
    [BenchmarkCategory("Send_TwoBehaviors")]
    public Task<int> Send_TwoBehaviors_AsterGenerated() =>
        _asterGeneratedSenderTwoBehaviors.Send(MediatorBenchmarkSuite.AsterRequest);

    [Benchmark]
    [BenchmarkCategory("Send_TwoBehaviors")]
    public Task<int> Send_TwoBehaviors_MediatR() =>
        _mediatRSenderTwoBehaviors.Send(MediatorBenchmarkSuite.MediatRRequest);

    [Benchmark]
    [BenchmarkCategory("Send_TwoBehaviors")]
    public ValueTask<int> Send_TwoBehaviors_Mediator() =>
        _mediatorSenderTwoBehaviors.Send(MediatorBenchmarkSuite.MediatorRequest);

    [Benchmark]
    [BenchmarkCategory("Send_TwoBehaviors")]
    public async Task<int> Send_TwoBehaviors_MassTransit()
    {
        var response = await _massTransitClientTwoBehaviors.GetResponse<MassTransitBenchResponse>(MediatorBenchmarkSuite.MassTransitRequest);
        return response.Message.Value;
    }

    [Benchmark]
    [BenchmarkCategory("Publish_TwoHandlers")]
    public Task Publish_TwoHandlers_AsterRuntime() =>
        _asterRuntimePublisher.Publish(MediatorBenchmarkSuite.AsterNotification);

    [Benchmark(Baseline = true)]
    [BenchmarkCategory("Publish_TwoHandlers")]
    public Task Publish_TwoHandlers_AsterGenerated() =>
        _asterGeneratedPublisher.Publish(MediatorBenchmarkSuite.AsterNotification);

    [Benchmark]
    [BenchmarkCategory("Publish_TwoHandlers")]
    public Task Publish_TwoHandlers_MediatR() =>
        _mediatRPublisher.Publish(MediatorBenchmarkSuite.MediatRNotification);

    [Benchmark]
    [BenchmarkCategory("Publish_TwoHandlers")]
    public ValueTask Publish_TwoHandlers_Mediator() =>
        _mediatorPublisher.Publish(MediatorBenchmarkSuite.MediatorNotification);

    [Benchmark]
    [BenchmarkCategory("Publish_TwoHandlers")]
    public Task Publish_TwoHandlers_MassTransit() =>
        _massTransitPublisher.Publish(MediatorBenchmarkSuite.MassTransitNotification);
}

/// <summary>
/// Scope-per-request Mediator comparison (tech-design-p10 §2.1, §2.2; ADR-024):
/// every invocation creates an <see cref="AsyncServiceScope"/> via <c>CreateAsyncScope()</c>, resolves the sender/publisher/client,
/// dispatches, and disposes the scope.
/// </summary>
[MemoryDiagnoser]
[GroupBenchmarksBy(BenchmarkLogicalGroupRule.ByCategory)]
public class MediatorScopePerRequestBenchmarks
{
    private MediatorBenchmarkSuite _suite = null!;

    [GlobalSetup]
    public void Setup()
    {
        _suite = MediatorBenchmarkSuite.CreateAndVerify(verifyScopePerRequest: true);
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        _suite.Dispose();
    }

    internal void ResetCountersForVerification() => _suite.ResetCounters();

    internal void AssertCountersAfterSinglePass(string label) => _suite.AssertCountersAfterSinglePass(label);

    [Benchmark]
    [BenchmarkCategory("Send_NoBehavior")]
    public async Task<int> Send_NoBehavior_AsterRuntime()
    {
        await using var s = _suite.AsterRuntimeNoBehaviorProvider.CreateAsyncScope();
        var sender = s.ServiceProvider.GetRequiredService<Aster.Mediator.ISender>();
        return await sender.Send(MediatorBenchmarkSuite.AsterRequest);
    }

    [Benchmark(Baseline = true)]
    [BenchmarkCategory("Send_NoBehavior")]
    public async Task<int> Send_NoBehavior_AsterGenerated()
    {
        await using var s = _suite.AsterGeneratedNoBehaviorProvider.CreateAsyncScope();
        var sender = s.ServiceProvider.GetRequiredService<Aster.Mediator.ISender>();
        return await sender.Send(MediatorBenchmarkSuite.AsterRequest);
    }

    [Benchmark]
    [BenchmarkCategory("Send_NoBehavior")]
    public async Task<int> Send_NoBehavior_MediatR()
    {
        await using var s = _suite.MediatRNoBehaviorProvider.CreateAsyncScope();
        var sender = s.ServiceProvider.GetRequiredService<global::MediatR.ISender>();
        return await sender.Send(MediatorBenchmarkSuite.MediatRRequest);
    }

    [Benchmark]
    [BenchmarkCategory("Send_NoBehavior")]
    public async ValueTask<int> Send_NoBehavior_Mediator()
    {
        await using var s = _suite.MediatorNoBehaviorProvider.CreateAsyncScope();
        var sender = s.ServiceProvider.GetRequiredService<global::Mediator.ISender>();
        return await sender.Send(MediatorBenchmarkSuite.MediatorRequest);
    }

    [Benchmark]
    [BenchmarkCategory("Send_NoBehavior")]
    public async Task<int> Send_NoBehavior_MassTransit()
    {
        await using var s = _suite.MassTransitNoBehaviorProvider.CreateAsyncScope();
        var mediator = s.ServiceProvider.GetRequiredService<global::MassTransit.Mediator.IScopedMediator>();
        var client = mediator.CreateRequestClient<MassTransitBenchRequest>();
        var response = await client.GetResponse<MassTransitBenchResponse>(MediatorBenchmarkSuite.MassTransitRequest);
        return response.Message.Value;
    }

    [Benchmark]
    [BenchmarkCategory("Send_TwoBehaviors")]
    public async Task<int> Send_TwoBehaviors_AsterRuntime()
    {
        await using var s = _suite.AsterRuntimeTwoBehaviorsProvider.CreateAsyncScope();
        var sender = s.ServiceProvider.GetRequiredService<Aster.Mediator.ISender>();
        return await sender.Send(MediatorBenchmarkSuite.AsterRequest);
    }

    [Benchmark(Baseline = true)]
    [BenchmarkCategory("Send_TwoBehaviors")]
    public async Task<int> Send_TwoBehaviors_AsterGenerated()
    {
        await using var s = _suite.AsterGeneratedTwoBehaviorsProvider.CreateAsyncScope();
        var sender = s.ServiceProvider.GetRequiredService<Aster.Mediator.ISender>();
        return await sender.Send(MediatorBenchmarkSuite.AsterRequest);
    }

    [Benchmark]
    [BenchmarkCategory("Send_TwoBehaviors")]
    public async Task<int> Send_TwoBehaviors_MediatR()
    {
        await using var s = _suite.MediatRTwoBehaviorsProvider.CreateAsyncScope();
        var sender = s.ServiceProvider.GetRequiredService<global::MediatR.ISender>();
        return await sender.Send(MediatorBenchmarkSuite.MediatRRequest);
    }

    [Benchmark]
    [BenchmarkCategory("Send_TwoBehaviors")]
    public async ValueTask<int> Send_TwoBehaviors_Mediator()
    {
        await using var s = _suite.MediatorTwoBehaviorsProvider.CreateAsyncScope();
        var sender = s.ServiceProvider.GetRequiredService<global::Mediator.ISender>();
        return await sender.Send(MediatorBenchmarkSuite.MediatorRequest);
    }

    [Benchmark]
    [BenchmarkCategory("Send_TwoBehaviors")]
    public async Task<int> Send_TwoBehaviors_MassTransit()
    {
        await using var s = _suite.MassTransitTwoBehaviorsProvider.CreateAsyncScope();
        var mediator = s.ServiceProvider.GetRequiredService<global::MassTransit.Mediator.IScopedMediator>();
        var client = mediator.CreateRequestClient<MassTransitBenchRequest>();
        var response = await client.GetResponse<MassTransitBenchResponse>(MediatorBenchmarkSuite.MassTransitRequest);
        return response.Message.Value;
    }

    [Benchmark]
    [BenchmarkCategory("Publish_TwoHandlers")]
    public async Task Publish_TwoHandlers_AsterRuntime()
    {
        await using var s = _suite.AsterRuntimeNoBehaviorProvider.CreateAsyncScope();
        var publisher = s.ServiceProvider.GetRequiredService<Aster.Mediator.IPublisher>();
        await publisher.Publish(MediatorBenchmarkSuite.AsterNotification);
    }

    [Benchmark(Baseline = true)]
    [BenchmarkCategory("Publish_TwoHandlers")]
    public async Task Publish_TwoHandlers_AsterGenerated()
    {
        await using var s = _suite.AsterGeneratedNoBehaviorProvider.CreateAsyncScope();
        var publisher = s.ServiceProvider.GetRequiredService<Aster.Mediator.IPublisher>();
        await publisher.Publish(MediatorBenchmarkSuite.AsterNotification);
    }

    [Benchmark]
    [BenchmarkCategory("Publish_TwoHandlers")]
    public async Task Publish_TwoHandlers_MediatR()
    {
        await using var s = _suite.MediatRNoBehaviorProvider.CreateAsyncScope();
        var publisher = s.ServiceProvider.GetRequiredService<global::MediatR.IPublisher>();
        await publisher.Publish(MediatorBenchmarkSuite.MediatRNotification);
    }

    [Benchmark]
    [BenchmarkCategory("Publish_TwoHandlers")]
    public async ValueTask Publish_TwoHandlers_Mediator()
    {
        await using var s = _suite.MediatorNoBehaviorProvider.CreateAsyncScope();
        var publisher = s.ServiceProvider.GetRequiredService<global::Mediator.IPublisher>();
        await publisher.Publish(MediatorBenchmarkSuite.MediatorNotification);
    }

    [Benchmark]
    [BenchmarkCategory("Publish_TwoHandlers")]
    public async Task Publish_TwoHandlers_MassTransit()
    {
        await using var s = _suite.MassTransitNoBehaviorProvider.CreateAsyncScope();
        var mediator = s.ServiceProvider.GetRequiredService<global::MassTransit.Mediator.IScopedMediator>();
        await mediator.Publish(MediatorBenchmarkSuite.MassTransitNotification);
    }
}

internal sealed class MediatorBenchmarkSuite : IDisposable
{
    public static readonly AsterBenchRequest AsterRequest = new(42);
    public static readonly AsterBenchNotification AsterNotification = new(42);
    public static readonly MediatRBenchRequest MediatRRequest = new(42);
    public static readonly MediatRBenchNotification MediatRNotification = new(42);
    public static readonly MartinothamarBenchRequest MediatorRequest = new(42);
    public static readonly MartinothamarBenchNotification MediatorNotification = new(42);
    public static readonly MassTransitBenchRequest MassTransitRequest = new(42);
    public static readonly MassTransitBenchNotification MassTransitNotification = new(42);

    private readonly BenchInvocationCounter _asterRuntimeNoBehaviorCounter = new();
    private readonly BenchInvocationCounter _asterRuntimeTwoBehaviorsCounter = new();
    private readonly BenchInvocationCounter _asterGeneratedNoBehaviorCounter = new();
    private readonly BenchInvocationCounter _asterGeneratedTwoBehaviorsCounter = new();
    private readonly BenchInvocationCounter _mediatRNoBehaviorCounter = new();
    private readonly BenchInvocationCounter _mediatRTwoBehaviorsCounter = new();
    private readonly BenchInvocationCounter _mediatorNoBehaviorCounter = new();
    private readonly BenchInvocationCounter _mediatorTwoBehaviorsCounter = new();
    private readonly BenchInvocationCounter _massTransitNoBehaviorCounter = new();
    private readonly BenchInvocationCounter _massTransitTwoBehaviorsCounter = new();

    public ServiceProvider AsterRuntimeNoBehaviorProvider { get; }
    public ServiceProvider AsterRuntimeTwoBehaviorsProvider { get; }
    public ServiceProvider AsterGeneratedNoBehaviorProvider { get; }
    public ServiceProvider AsterGeneratedTwoBehaviorsProvider { get; }
    public ServiceProvider MediatRNoBehaviorProvider { get; }
    public ServiceProvider MediatRTwoBehaviorsProvider { get; }
    public ServiceProvider MediatorNoBehaviorProvider { get; }
    public ServiceProvider MediatorTwoBehaviorsProvider { get; }
    public ServiceProvider MassTransitNoBehaviorProvider { get; }
    public ServiceProvider MassTransitTwoBehaviorsProvider { get; }

    private MediatorBenchmarkSuite()
    {
        AsterRuntimeNoBehaviorProvider = BuildAsterProvider(_asterRuntimeNoBehaviorCounter, useGenerated: false, withBehaviors: false, "AsterRuntime(0)");
        AsterRuntimeTwoBehaviorsProvider = BuildAsterProvider(_asterRuntimeTwoBehaviorsCounter, useGenerated: false, withBehaviors: true, "AsterRuntime(2)");
        AsterGeneratedNoBehaviorProvider = BuildAsterProvider(_asterGeneratedNoBehaviorCounter, useGenerated: true, withBehaviors: false, "AsterGenerated(0)");
        AsterGeneratedTwoBehaviorsProvider = BuildAsterProvider(_asterGeneratedTwoBehaviorsCounter, useGenerated: true, withBehaviors: true, "AsterGenerated(2)");
        MediatRNoBehaviorProvider = BuildMediatRProvider(_mediatRNoBehaviorCounter, withBehaviors: false, "MediatR(0)");
        MediatRTwoBehaviorsProvider = BuildMediatRProvider(_mediatRTwoBehaviorsCounter, withBehaviors: true, "MediatR(2)");
        MediatorNoBehaviorProvider = BuildMartinothamarProvider(_mediatorNoBehaviorCounter, withBehaviors: false, "Mediator(0)");
        MediatorTwoBehaviorsProvider = BuildMartinothamarProvider(_mediatorTwoBehaviorsCounter, withBehaviors: true, "Mediator(2)");
        MassTransitNoBehaviorProvider = BuildMassTransitProvider(_massTransitNoBehaviorCounter, withBehaviors: false, "MassTransit(0)");
        MassTransitTwoBehaviorsProvider = BuildMassTransitProvider(_massTransitTwoBehaviorsCounter, withBehaviors: true, "MassTransit(2)");
    }

    public static MediatorBenchmarkSuite CreateAndVerify(bool verifyScopePerRequest)
    {
        ParityAssertions.Require(
            typeof(MediatorBenchmarkSuite).Assembly.GetCustomAttribute<AsterGeneratedMediatorModuleAttribute>() is not null,
            "Aster.Mediator.SourceGenerator did not emit AsterGeneratedMediatorModuleAttribute on the Comparison assembly.");

        AssertNoDisposableFixtures();

        var suite = new MediatorBenchmarkSuite();
        VerifyAsterProvider(suite.AsterRuntimeNoBehaviorProvider, suite._asterRuntimeNoBehaviorCounter, withBehaviors: false, "AsterRuntime(0)", verifyScopePerRequest);
        VerifyAsterProvider(suite.AsterRuntimeTwoBehaviorsProvider, suite._asterRuntimeTwoBehaviorsCounter, withBehaviors: true, "AsterRuntime(2)", verifyScopePerRequest);
        VerifyAsterProvider(suite.AsterGeneratedNoBehaviorProvider, suite._asterGeneratedNoBehaviorCounter, withBehaviors: false, "AsterGenerated(0)", verifyScopePerRequest);
        VerifyAsterProvider(suite.AsterGeneratedTwoBehaviorsProvider, suite._asterGeneratedTwoBehaviorsCounter, withBehaviors: true, "AsterGenerated(2)", verifyScopePerRequest);
        VerifyMediatRProvider(suite.MediatRNoBehaviorProvider, suite._mediatRNoBehaviorCounter, withBehaviors: false, "MediatR(0)", verifyScopePerRequest);
        VerifyMediatRProvider(suite.MediatRTwoBehaviorsProvider, suite._mediatRTwoBehaviorsCounter, withBehaviors: true, "MediatR(2)", verifyScopePerRequest);
        VerifyMartinothamarProvider(suite.MediatorNoBehaviorProvider, suite._mediatorNoBehaviorCounter, withBehaviors: false, "Mediator(0)", verifyScopePerRequest);
        VerifyMartinothamarProvider(suite.MediatorTwoBehaviorsProvider, suite._mediatorTwoBehaviorsCounter, withBehaviors: true, "Mediator(2)", verifyScopePerRequest);
        VerifyMassTransitProvider(suite.MassTransitNoBehaviorProvider, suite._massTransitNoBehaviorCounter, withBehaviors: false, "MassTransit(0)", verifyScopePerRequest);
        VerifyMassTransitProvider(suite.MassTransitTwoBehaviorsProvider, suite._massTransitTwoBehaviorsCounter, withBehaviors: true, "MassTransit(2)", verifyScopePerRequest);
        return suite;
    }

    public void ResetCounters()
    {
        _asterRuntimeNoBehaviorCounter.Reset();
        _asterRuntimeTwoBehaviorsCounter.Reset();
        _asterGeneratedNoBehaviorCounter.Reset();
        _asterGeneratedTwoBehaviorsCounter.Reset();
        _mediatRNoBehaviorCounter.Reset();
        _mediatRTwoBehaviorsCounter.Reset();
        _mediatorNoBehaviorCounter.Reset();
        _mediatorTwoBehaviorsCounter.Reset();
        _massTransitNoBehaviorCounter.Reset();
        _massTransitTwoBehaviorsCounter.Reset();
    }

    public void AssertCountersAfterSinglePass(string label)
    {
        AssertSinglePass(_asterRuntimeNoBehaviorCounter, withBehaviors: false, expectPublish: true, $"{label}/AsterRuntime(0)");
        AssertSinglePass(_asterRuntimeTwoBehaviorsCounter, withBehaviors: true, expectPublish: false, $"{label}/AsterRuntime(2)");
        AssertSinglePass(_asterGeneratedNoBehaviorCounter, withBehaviors: false, expectPublish: true, $"{label}/AsterGenerated(0)");
        AssertSinglePass(_asterGeneratedTwoBehaviorsCounter, withBehaviors: true, expectPublish: false, $"{label}/AsterGenerated(2)");
        AssertSinglePass(_mediatRNoBehaviorCounter, withBehaviors: false, expectPublish: true, $"{label}/MediatR(0)");
        AssertSinglePass(_mediatRTwoBehaviorsCounter, withBehaviors: true, expectPublish: false, $"{label}/MediatR(2)");
        AssertSinglePass(_mediatorNoBehaviorCounter, withBehaviors: false, expectPublish: true, $"{label}/Mediator(0)");
        AssertSinglePass(_mediatorTwoBehaviorsCounter, withBehaviors: true, expectPublish: false, $"{label}/Mediator(2)");
        AssertSinglePass(_massTransitNoBehaviorCounter, withBehaviors: false, expectPublish: true, $"{label}/MassTransit(0)");
        AssertSinglePass(_massTransitTwoBehaviorsCounter, withBehaviors: true, expectPublish: false, $"{label}/MassTransit(2)");
    }

    public void Dispose()
    {
        AsterRuntimeNoBehaviorProvider.Dispose();
        AsterRuntimeTwoBehaviorsProvider.Dispose();
        AsterGeneratedNoBehaviorProvider.Dispose();
        AsterGeneratedTwoBehaviorsProvider.Dispose();
        MediatRNoBehaviorProvider.Dispose();
        MediatRTwoBehaviorsProvider.Dispose();
        MediatorNoBehaviorProvider.Dispose();
        MediatorTwoBehaviorsProvider.Dispose();
        MassTransitNoBehaviorProvider.DisposeAsync().AsTask().GetAwaiter().GetResult();
        MassTransitTwoBehaviorsProvider.DisposeAsync().AsTask().GetAwaiter().GetResult();
    }

    private static void AssertNoDisposableFixtures()
    {
        Type[] fixtureTypes =
        [
            typeof(AsterBenchRequestHandler),
            typeof(AsterPassThroughBehaviorOne<,>),
            typeof(AsterPassThroughBehaviorTwo<,>),
            typeof(AsterNotificationHandlerOne),
            typeof(AsterNotificationHandlerTwo),
            typeof(MediatRBenchRequestHandler),
            typeof(MediatRPassThroughBehaviorOne<,>),
            typeof(MediatRPassThroughBehaviorTwo<,>),
            typeof(MediatRNotificationHandlerOne),
            typeof(MediatRNotificationHandlerTwo),
            typeof(MartinothamarBenchRequestHandler),
            typeof(MartinothamarPassThroughBehaviorOne<,>),
            typeof(MartinothamarPassThroughBehaviorTwo<,>),
            typeof(MartinothamarNotificationHandlerOne),
            typeof(MartinothamarNotificationHandlerTwo),
            typeof(MassTransitBenchRequestConsumer),
            typeof(MassTransitPassThroughFilterOne<>),
            typeof(MassTransitPassThroughFilterTwo<>),
            typeof(MassTransitNotificationConsumerOne),
            typeof(MassTransitNotificationConsumerTwo),
        ];

        foreach (var type in fixtureTypes)
        {
            ParityAssertions.Require(
                !typeof(IDisposable).IsAssignableFrom(type) && !typeof(IAsyncDisposable).IsAssignableFrom(type),
                $"Fixture type '{type.FullName}' must not implement IDisposable or IAsyncDisposable (ADR-024 §1).");
        }
    }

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

    private static ServiceProvider BuildMassTransitProvider(
        BenchInvocationCounter counter,
        bool withBehaviors,
        string label)
    {
        var services = new ServiceCollection();
        services.AddSingleton(counter);
        services.AddMediator(cfg =>
        {
            cfg.AddConsumer<MassTransitBenchRequestConsumer>();
            if (!withBehaviors)
            {
                cfg.AddConsumer<MassTransitNotificationConsumerOne>();
                cfg.AddConsumer<MassTransitNotificationConsumerTwo>();
            }
            else
            {
                cfg.ConfigureMediator((ctx, m) =>
                {
                    m.UseConsumeFilter(typeof(MassTransitPassThroughFilterOne<>), ctx);
                    m.UseConsumeFilter(typeof(MassTransitPassThroughFilterTwo<>), ctx);
                });
            }
        });

        // MassTransit AddMediator registers IMediator (Singleton), IScopedMediator (Scoped), and consumers (Scoped) per §2.2.
        ParityAssertions.Require(
            services.Any(d => d.ServiceType == typeof(global::MassTransit.Mediator.IMediator)),
            $"{label}: missing MassTransit IMediator descriptor.");
        ParityAssertions.Require(
            services.Any(d => d.ServiceType == typeof(global::MassTransit.Mediator.IScopedMediator)),
            $"{label}: missing MassTransit IScopedMediator descriptor.");
        ParityAssertions.Require(
            services.Any(d => d.ServiceType == typeof(MassTransitBenchRequestConsumer)),
            $"{label}: missing MassTransitBenchRequestConsumer descriptor.");

        return services.BuildServiceProvider();
    }

    private static void VerifyAsterProvider(
        ServiceProvider provider,
        BenchInvocationCounter counter,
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

        ParityAssertions.Require(first == 43 && second == 43, $"{label}: Send returned {first}, {second}; expected 43.");
        AssertTwoSendCounters(counter, withBehaviors, expectDistinctInstances: true, label);

        if (!withBehaviors)
        {
            using var scope = provider.CreateScope();
            scope.ServiceProvider.GetRequiredService<Aster.Mediator.IPublisher>().Publish(AsterNotification).GetAwaiter().GetResult();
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
                first = s1.ServiceProvider.GetRequiredService<global::MediatR.ISender>().Send(MediatRRequest).GetAwaiter().GetResult();
            }

            using (var s2 = provider.CreateScope())
            {
                second = s2.ServiceProvider.GetRequiredService<global::MediatR.ISender>().Send(MediatRRequest).GetAwaiter().GetResult();
            }
        }
        else
        {
            using var scope = provider.CreateScope();
            var sender = scope.ServiceProvider.GetRequiredService<global::MediatR.ISender>();
            first = sender.Send(MediatRRequest).GetAwaiter().GetResult();
            second = sender.Send(MediatRRequest).GetAwaiter().GetResult();
        }

        ParityAssertions.Require(first == 43 && second == 43, $"{label}: Send returned {first}, {second}; expected 43.");
        AssertTwoSendCounters(counter, withBehaviors, expectDistinctInstances: true, label);

        if (!withBehaviors)
        {
            using var scope = provider.CreateScope();
            scope.ServiceProvider.GetRequiredService<global::MediatR.IPublisher>().Publish(MediatRNotification).GetAwaiter().GetResult();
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
                first = s1.ServiceProvider.GetRequiredService<global::Mediator.ISender>().Send(MediatorRequest).AsTask().GetAwaiter().GetResult();
            }

            using (var s2 = provider.CreateScope())
            {
                second = s2.ServiceProvider.GetRequiredService<global::Mediator.ISender>().Send(MediatorRequest).AsTask().GetAwaiter().GetResult();
            }
        }
        else
        {
            using var scope = provider.CreateScope();
            var sender = scope.ServiceProvider.GetRequiredService<global::Mediator.ISender>();
            first = sender.Send(MediatorRequest).AsTask().GetAwaiter().GetResult();
            second = sender.Send(MediatorRequest).AsTask().GetAwaiter().GetResult();
        }

        ParityAssertions.Require(first == 43 && second == 43, $"{label}: Send returned {first}, {second}; expected 43.");
        AssertTwoSendCounters(counter, withBehaviors, expectDistinctInstances: true, label);

        if (!withBehaviors)
        {
            using var scope = provider.CreateScope();
            scope.ServiceProvider.GetRequiredService<global::Mediator.IPublisher>().Publish(MediatorNotification).AsTask().GetAwaiter().GetResult();
            ParityAssertions.Require(
                counter.NotificationOneCount == 1 && counter.NotificationTwoCount == 1,
                $"{label}: Publish invoked ({counter.NotificationOneCount}, {counter.NotificationTwoCount}) handlers, expected (1, 1).");
        }

        counter.TrackInstances = false;
        counter.Reset();
    }

    private static void VerifyMassTransitProvider(
        ServiceProvider provider,
        BenchInvocationCounter counter,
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
            var s1 = provider.CreateAsyncScope();
            try
            {
                var client1 = s1.ServiceProvider.GetRequiredService<global::MassTransit.Mediator.IScopedMediator>()
                    .CreateRequestClient<MassTransitBenchRequest>();
                first = client1.GetResponse<MassTransitBenchResponse>(MassTransitRequest).GetAwaiter().GetResult().Message.Value;
            }
            finally
            {
                s1.DisposeAsync().AsTask().GetAwaiter().GetResult();
            }

            var s2 = provider.CreateAsyncScope();
            try
            {
                var client2 = s2.ServiceProvider.GetRequiredService<global::MassTransit.Mediator.IScopedMediator>()
                    .CreateRequestClient<MassTransitBenchRequest>();
                second = client2.GetResponse<MassTransitBenchResponse>(MassTransitRequest).GetAwaiter().GetResult().Message.Value;
            }
            finally
            {
                s2.DisposeAsync().AsTask().GetAwaiter().GetResult();
            }
        }
        else
        {
            var scope = provider.CreateAsyncScope();
            try
            {
                var client = scope.ServiceProvider.GetRequiredService<global::MassTransit.Mediator.IMediator>()
                    .CreateRequestClient<MassTransitBenchRequest>();
                first = client.GetResponse<MassTransitBenchResponse>(MassTransitRequest).GetAwaiter().GetResult().Message.Value;
                second = client.GetResponse<MassTransitBenchResponse>(MassTransitRequest).GetAwaiter().GetResult().Message.Value;
            }
            finally
            {
                scope.DisposeAsync().AsTask().GetAwaiter().GetResult();
            }
        }

        ParityAssertions.Require(first == 43 && second == 43, $"{label}: Send returned {first}, {second}; expected 43.");
        AssertTwoSendCounters(counter, withBehaviors, expectDistinctInstances: true, label);

        if (!withBehaviors)
        {
            var scope = provider.CreateAsyncScope();
            try
            {
                var mediator = verifyScopePerRequest
                    ? (global::MassTransit.Mediator.IMediator)scope.ServiceProvider.GetRequiredService<global::MassTransit.Mediator.IScopedMediator>()
                    : scope.ServiceProvider.GetRequiredService<global::MassTransit.Mediator.IMediator>();
                mediator.Publish(MassTransitNotification).GetAwaiter().GetResult();
                ParityAssertions.Require(
                    counter.NotificationOneCount == 1 && counter.NotificationTwoCount == 1,
                    $"{label}: Publish invoked ({counter.NotificationOneCount}, {counter.NotificationTwoCount}) handlers, expected (1, 1).");
            }
            finally
            {
                scope.DisposeAsync().AsTask().GetAwaiter().GetResult();
            }
        }

        counter.TrackInstances = false;
        counter.Reset();
    }

    private static void AssertTwoSendCounters(
        BenchInvocationCounter counter,
        bool withBehaviors,
        bool expectDistinctInstances,
        string label)
    {
        ParityAssertions.Require(counter.HandlerCount == 2, $"{label}: expected HandlerCount=2, got {counter.HandlerCount}.");
        if (expectDistinctInstances)
        {
            ParityAssertions.Require(counter.SawDistinctHandlers, $"{label}: handler instances were not distinct across two calls.");
        }

        var expectedBehaviorCalls = withBehaviors ? 2 : 0;
        ParityAssertions.Require(
            counter.BehaviorOneCount == expectedBehaviorCalls && counter.BehaviorTwoCount == expectedBehaviorCalls,
            $"{label}: expected behavior calls ({expectedBehaviorCalls}, {expectedBehaviorCalls}), got ({counter.BehaviorOneCount}, {counter.BehaviorTwoCount}).");

        if (withBehaviors && expectDistinctInstances)
        {
            ParityAssertions.Require(counter.SawDistinctBehaviorOne, $"{label}: behavior 1 was not distinct across two calls.");
            ParityAssertions.Require(counter.SawDistinctBehaviorTwo, $"{label}: behavior 2 was not distinct across two calls.");
        }
    }

    private static void AssertSinglePass(BenchInvocationCounter counter, bool withBehaviors, bool expectPublish, string label)
    {
        ParityAssertions.Require(counter.HandlerCount == 1, $"{label}: expected HandlerCount=1, got {counter.HandlerCount}.");
        var expectedBehaviorCount = withBehaviors ? 1 : 0;
        ParityAssertions.Require(
            counter.BehaviorOneCount == expectedBehaviorCount && counter.BehaviorTwoCount == expectedBehaviorCount,
            $"{label}: expected behavior calls ({expectedBehaviorCount}, {expectedBehaviorCount}), got ({counter.BehaviorOneCount}, {counter.BehaviorTwoCount}).");

        var expectedNotifications = expectPublish ? 1 : 0;
        ParityAssertions.Require(
            counter.NotificationOneCount == expectedNotifications && counter.NotificationTwoCount == expectedNotifications,
            $"{label}: expected notification calls ({expectedNotifications}, {expectedNotifications}), got ({counter.NotificationOneCount}, {counter.NotificationTwoCount}).");
    }

    private static int ReadInternalIntProperty(AsterMediatorOptions options, string propertyName)
    {
        var prop = typeof(AsterMediatorOptions).GetProperty(propertyName, BindingFlags.Instance | BindingFlags.NonPublic);
        ParityAssertions.Require(prop is not null, $"Missing internal property AsterMediatorOptions.{propertyName}.");
        return (int)prop!.GetValue(options)!;
    }
}
