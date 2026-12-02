using BenchmarkDotNet.Attributes;
using MassTransit;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Aster.Benchmarks.Messaging;

/// <summary>
/// B1 (ADR-030 §2.4, R30-5, R30-6, R30-7): MassTransit 8.5.12 <c>UsingInMemory</c> publish -> consume benchmark
/// running in its own host/class separate from ASTER and Wolverine.
/// <c>UsingInMemory</c> always serializes envelopes via <c>SystemTextJsonMessageSerializer</c>
/// (<c>application/vnd.masstransit+json</c>); <see cref="PublishConsume_ForceSerialize"/> explicitly configures STJ options.
/// </summary>
[MemoryDiagnoser]
[GcServer(false)]
[GcConcurrent(false)]
[InvocationCount(128, unrollFactor: 1)]
[BenchmarkCategory("B1")]
public class B1MassTransitInProcessBenchmarks
{
    internal const string DefaultEndpointName = "bench-b1-mt-default";
    internal const string ForceSerializeEndpointName = "bench-b1-mt-forceser";

    private IHost? _host;
    private IServiceScope? _scope;
    private IPublishEndpoint _publishEndpoint = null!;
    private OpCompletionLatch _latch = null!;
    private B1MassTransitObservation _observation = null!;
    private string _activeLabel = string.Empty;
    private double _lastIdleAllocBytesPerMs;

    [GlobalSetup(Targets = [nameof(NoiseFloor), nameof(PublishConsume_Default_Serialized)])]
    public void SetupDefault() =>
        SetupActiveHost(
            DefaultEndpointName,
            explicitStjOptions: false,
            $"{nameof(B1MassTransitInProcessBenchmarks)}/Default_Serialized");

    [GlobalSetup(Target = nameof(PublishConsume_ForceSerialize))]
    public void SetupForceSerialize() =>
        SetupActiveHost(
            ForceSerializeEndpointName,
            explicitStjOptions: true,
            $"{nameof(B1MassTransitInProcessBenchmarks)}/ForceSerialize");

    private void SetupActiveHost(string endpointName, bool explicitStjOptions, string label)
    {
        MessagingParityAssertions.Require(_host is null, $"{label}: only one host may be alive per benchmark process.");

        var latch = new OpCompletionLatch();
        var observation = new B1MassTransitObservation();

        var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings
        {
            DisableDefaults = true,
        });

        builder.Services.AddSingleton(latch);
        builder.Services.AddSingleton(observation);
        builder.Services.AddMassTransit(x =>
        {
            x.AddConsumer<B1MassTransitConsumer>();
            x.UsingInMemory((ctx, cfg) =>
            {
                cfg.ConcurrentMessageLimit = 1;
                if (explicitStjOptions)
                {
                    cfg.ConfigureJsonSerializerOptions(o => o);
                }

                cfg.ReceiveEndpoint(endpointName, e =>
                {
                    e.ConcurrentMessageLimit = 1;
                    e.ConfigureConsumer<B1MassTransitConsumer>(ctx);
                });
            });
        });

        MessagingParityAssertions.RemoveHealthCheckRegistrations(builder.Services);
        MessagingParityAssertions.ConfigureEmptyHostLogging(builder.Services);

        var host = builder.Build();
        host.StartAsync().GetAwaiter().GetResult();

        MessagingParityAssertions.AssertNullLogging(host.Services, $"{nameof(B1MassTransitInProcessBenchmarks)}({endpointName})");
        MessagingParityAssertions.AssertNoHealthCheckHostedServices(host.Services, $"{nameof(B1MassTransitInProcessBenchmarks)}({endpointName})");

        var scope = host.Services.CreateScope();
        var publishEndpoint = scope.ServiceProvider.GetRequiredService<IPublishEndpoint>();

        _host = host;
        _scope = scope;
        _publishEndpoint = publishEndpoint;
        _latch = latch;
        _observation = observation;
        _activeLabel = label;

        _lastIdleAllocBytesPerMs = WarmupAndVerify(publishEndpoint, latch, observation, label);
    }

    private static double WarmupAndVerify(
        IPublishEndpoint publishEndpoint,
        OpCompletionLatch latch,
        B1MassTransitObservation observation,
        string label)
    {
        for (var i = 0; i < 4; i++)
        {
            var done = latch.BeginOp(out var seq);
            publishEndpoint.Publish(new B1MassTransitMessage(seq, B1PayloadConstants.ExpectedValue, B1PayloadConstants.ExpectedTag))
                .GetAwaiter().GetResult();
            done.WaitAsync(TimeSpan.FromSeconds(5)).GetAwaiter().GetResult();
        }

        MessagingParityAssertions.Require(
            string.Equals(observation.ContentType, "application/vnd.masstransit+json", StringComparison.OrdinalIgnoreCase)
            && observation.BodyLength > 0,
            $"{label}: expected MassTransit serialized STJ envelope, got contentType='{observation.ContentType}', length={observation.BodyLength}.");

        Console.WriteLine($"[{label}] serializer=SystemTextJsonMessageSerializer(MassTransit) contentType={observation.ContentType} bodyBytes={observation.BodyLength}");

        observation.ShouldInspectEnvelope = false;
        latch.AssertAndResetIteration($"{label}/Warmup");
        latch.ResetAfterVerification();
        return MessagingParityAssertions.MeasureAndLogHostIdleAlloc(label);
    }

    [IterationCleanup]
    public void IterationCleanup() => _latch.AssertAndResetIteration(_activeLabel);

    [GlobalCleanup(Targets = [nameof(NoiseFloor), nameof(PublishConsume_Default_Serialized)])]
    public void CleanupDefault() => CleanupActiveHost();

    [GlobalCleanup(Target = nameof(PublishConsume_ForceSerialize))]
    public void CleanupForceSerialize() => CleanupActiveHost();

    private void CleanupActiveHost()
    {
        if (_scope is not null)
        {
            MessagingParityAssertions.DisposeScope(_scope);
            _scope = null;
        }

        if (_host is not null)
        {
            MessagingParityAssertions.StopAndDisposeHost(_host);
            _host = null;
        }

        _publishEndpoint = null!;
        _latch = null!;
        _observation = null!;
        _activeLabel = string.Empty;
    }

    internal bool HasLiveHost => _host is not null;

    internal B1MassTransitObservation ObservationProbe => _observation;

    internal double LastIdleAllocBytesPerMs => _lastIdleAllocBytesPerMs;

    [Benchmark]
    public Task NoiseFloor() => Task.CompletedTask;

    [Benchmark(Baseline = true)]
    public async Task PublishConsume_Default_Serialized()
    {
        var done = _latch.BeginOp(out var seq);
        await _publishEndpoint.Publish(new B1MassTransitMessage(seq, B1PayloadConstants.ExpectedValue, B1PayloadConstants.ExpectedTag));
        await done;
    }

    [Benchmark]
    public async Task PublishConsume_ForceSerialize()
    {
        var done = _latch.BeginOp(out var seq);
        await _publishEndpoint.Publish(new B1MassTransitMessage(seq, B1PayloadConstants.ExpectedValue, B1PayloadConstants.ExpectedTag));
        await done;
    }
}
