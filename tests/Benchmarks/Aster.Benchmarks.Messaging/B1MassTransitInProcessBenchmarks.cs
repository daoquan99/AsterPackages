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
public class B1MassTransitInProcessBenchmarks
{
    internal const string DefaultEndpointName = "bench-b1-mt-default";
    internal const string ForceSerializeEndpointName = "bench-b1-mt-forceser";

    private IHost _defaultHost = null!;
    private IServiceScope _defaultScope = null!;
    private IPublishEndpoint _defaultPublishEndpoint = null!;
    private OpCompletionLatch _defaultLatch = null!;
    private B1MassTransitObservation _defaultObservation = null!;

    private IHost _forceHost = null!;
    private IServiceScope _forceScope = null!;
    private IPublishEndpoint _forcePublishEndpoint = null!;
    private OpCompletionLatch _forceLatch = null!;
    private B1MassTransitObservation _forceObservation = null!;

    [GlobalSetup]
    public void Setup()
    {
        (_defaultHost, _defaultScope, _defaultPublishEndpoint, _defaultLatch, _defaultObservation) =
            BuildAndStartHost(DefaultEndpointName, explicitStjOptions: false);
        (_forceHost, _forceScope, _forcePublishEndpoint, _forceLatch, _forceObservation) =
            BuildAndStartHost(ForceSerializeEndpointName, explicitStjOptions: true);

        WarmupAndVerify(_defaultPublishEndpoint, _defaultLatch, _defaultObservation, $"{nameof(B1MassTransitInProcessBenchmarks)}/Default");
        WarmupAndVerify(_forcePublishEndpoint, _forceLatch, _forceObservation, $"{nameof(B1MassTransitInProcessBenchmarks)}/ForceSerialize");
    }

    private static (
        IHost Host,
        IServiceScope Scope,
        IPublishEndpoint PublishEndpoint,
        OpCompletionLatch Latch,
        B1MassTransitObservation Observation) BuildAndStartHost(string endpointName, bool explicitStjOptions)
    {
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
        return (host, scope, publishEndpoint, latch, observation);
    }

    private static void WarmupAndVerify(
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

        latch.AssertAndResetIteration($"{label}/Warmup");
        latch.ResetAfterVerification();
    }

    [IterationCleanup]
    public void IterationCleanup()
    {
        _defaultLatch.AssertAndResetIteration($"{nameof(B1MassTransitInProcessBenchmarks)}/Default");
        _forceLatch.AssertAndResetIteration($"{nameof(B1MassTransitInProcessBenchmarks)}/ForceSerialize");
    }

    [GlobalCleanup]
    public void Cleanup()
    {
        if (_defaultScope is not null)
        {
            MessagingParityAssertions.DisposeScope(_defaultScope);
        }

        if (_defaultHost is not null)
        {
            MessagingParityAssertions.StopAndDisposeHost(_defaultHost);
        }

        if (_forceScope is not null)
        {
            MessagingParityAssertions.DisposeScope(_forceScope);
        }

        if (_forceHost is not null)
        {
            MessagingParityAssertions.StopAndDisposeHost(_forceHost);
        }
    }

    internal B1MassTransitObservation DefaultObservationProbe => _defaultObservation;

    internal B1MassTransitObservation ForceObservationProbe => _forceObservation;

    [Benchmark]
    public Task NoiseFloor() => Task.CompletedTask;

    [Benchmark(Baseline = true)]
    public async Task PublishConsume_Default()
    {
        var done = _defaultLatch.BeginOp(out var seq);
        await _defaultPublishEndpoint.Publish(new B1MassTransitMessage(seq, B1PayloadConstants.ExpectedValue, B1PayloadConstants.ExpectedTag));
        await done;
    }

    [Benchmark]
    public async Task PublishConsume_ForceSerialize()
    {
        var done = _forceLatch.BeginOp(out var seq);
        await _forcePublishEndpoint.Publish(new B1MassTransitMessage(seq, B1PayloadConstants.ExpectedValue, B1PayloadConstants.ExpectedTag));
        await done;
    }
}
