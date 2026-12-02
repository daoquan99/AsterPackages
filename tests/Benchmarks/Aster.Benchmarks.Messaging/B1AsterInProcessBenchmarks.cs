using Aster.Messaging;
using Aster.Messaging.Transport.InMemory;
using BenchmarkDotNet.Attributes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Aster.Benchmarks.Messaging;

/// <summary>
/// B1 (ADR-030 §2.4, R30-5, R30-6, R30-7): ASTER in-process publish -> consume benchmark
/// running in its own host/class separate from competitor frameworks.
/// Measures both default registration and explicit <see cref="SystemTextJsonMessageSerializer"/> configuration;
/// <see cref="InMemoryTransport"/> always serializes JSON envelopes on publish and deserializes on consume.
/// </summary>
[MemoryDiagnoser]
[GcServer(false)]
[GcConcurrent(false)]
[InvocationCount(128, unrollFactor: 1)]
public class B1AsterInProcessBenchmarks
{
    internal const string DefaultEndpointName = "bench-b1-aster-default";
    internal const string ForceSerializeEndpointName = "bench-b1-aster-forceser";

    private IHost _defaultHost = null!;
    private IServiceScope _defaultScope = null!;
    private IPublishEndpoint _defaultPublishEndpoint = null!;
    private OpCompletionLatch _defaultLatch = null!;
    private EnvelopePayloadObservation _defaultObservation = null!;

    private IHost _forceHost = null!;
    private IServiceScope _forceScope = null!;
    private IPublishEndpoint _forcePublishEndpoint = null!;
    private OpCompletionLatch _forceLatch = null!;
    private EnvelopePayloadObservation _forceObservation = null!;

    [GlobalSetup]
    public void Setup()
    {
        (_defaultHost, _defaultScope, _defaultPublishEndpoint, _defaultLatch, _defaultObservation) =
            BuildAndStartHost(DefaultEndpointName, explicitSerializer: false);
        (_forceHost, _forceScope, _forcePublishEndpoint, _forceLatch, _forceObservation) =
            BuildAndStartHost(ForceSerializeEndpointName, explicitSerializer: true);

        WarmupAndVerify(_defaultPublishEndpoint, _defaultLatch, _defaultObservation, $"{nameof(B1AsterInProcessBenchmarks)}/Default");
        WarmupAndVerify(_forcePublishEndpoint, _forceLatch, _forceObservation, $"{nameof(B1AsterInProcessBenchmarks)}/ForceSerialize");
    }

    private static (
        IHost Host,
        IServiceScope Scope,
        IPublishEndpoint PublishEndpoint,
        OpCompletionLatch Latch,
        EnvelopePayloadObservation Observation) BuildAndStartHost(string endpointName, bool explicitSerializer)
    {
        var latch = new OpCompletionLatch();
        var observation = new EnvelopePayloadObservation();

        var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings
        {
            DisableDefaults = true,
        });

        builder.Services.AddSingleton(latch);
        builder.Services.AddSingleton(observation);
        builder.Services.AddAsterMessaging(m =>
        {
            m.Telemetry.Enabled = false;
            m.DefaultRetry.MaxAttempts = 1;
            m.DefaultRedelivery.Intervals.Clear();
            if (explicitSerializer)
            {
                m.UseSerializer(new SystemTextJsonMessageSerializer());
            }

            m.AddTransport<InMemoryTransport>("inmemory");
            m.AddConsumer<B1AsterConsumer>();
            m.ConfigureEndpoint<B1AsterConsumer>(e =>
            {
                e.Name = endpointName;
                e.Transport = "inmemory";
                e.ConcurrentMessageLimit = 1;
            });
        });
        MessagingParityAssertions.ConfigureEmptyHostLogging(builder.Services);

        var host = builder.Build();
        host.StartAsync().GetAwaiter().GetResult();

        MessagingParityAssertions.AssertNullLogging(host.Services, $"{nameof(B1AsterInProcessBenchmarks)}({endpointName})");
        MessagingParityAssertions.AssertNoHealthCheckHostedServices(host.Services, $"{nameof(B1AsterInProcessBenchmarks)}({endpointName})");
        MessagingParityAssertions.AssertAsterInMemoryEndpoint(host.Services, endpointName, $"{nameof(B1AsterInProcessBenchmarks)}({endpointName})");

        var scope = host.Services.CreateScope();
        var publishEndpoint = scope.ServiceProvider.GetRequiredService<IPublishEndpoint>();
        return (host, scope, publishEndpoint, latch, observation);
    }

    private static void WarmupAndVerify(
        IPublishEndpoint publishEndpoint,
        OpCompletionLatch latch,
        EnvelopePayloadObservation observation,
        string label)
    {
        for (var i = 0; i < 4; i++)
        {
            var done = latch.BeginOp(out var seq);
            publishEndpoint.Publish(new B1AsterMessage(seq, B1PayloadConstants.ExpectedValue, B1PayloadConstants.ExpectedTag))
                .GetAwaiter().GetResult();
            done.WaitAsync(TimeSpan.FromSeconds(5)).GetAwaiter().GetResult();
        }

        MessagingParityAssertions.Require(
            string.Equals(observation.ContentType, "application/json", StringComparison.Ordinal)
            && observation.BodyLength > 0,
            $"{label}: expected serialized JSON envelope, got contentType='{observation.ContentType}', length={observation.BodyLength}.");

        Console.WriteLine($"[{label}] serializer=SystemTextJsonMessageSerializer contentType={observation.ContentType} bodyBytes={observation.BodyLength}");

        latch.AssertAndResetIteration($"{label}/Warmup");
        latch.ResetAfterVerification();
    }

    [IterationCleanup]
    public void IterationCleanup()
    {
        _defaultLatch.AssertAndResetIteration($"{nameof(B1AsterInProcessBenchmarks)}/Default");
        _forceLatch.AssertAndResetIteration($"{nameof(B1AsterInProcessBenchmarks)}/ForceSerialize");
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

    internal EnvelopePayloadObservation DefaultObservationProbe => _defaultObservation;

    internal EnvelopePayloadObservation ForceObservationProbe => _forceObservation;

    [Benchmark]
    public Task NoiseFloor() => Task.CompletedTask;

    [Benchmark(Baseline = true)]
    public async Task PublishConsume_Default()
    {
        var done = _defaultLatch.BeginOp(out var seq);
        await _defaultPublishEndpoint.Publish(new B1AsterMessage(seq, B1PayloadConstants.ExpectedValue, B1PayloadConstants.ExpectedTag));
        await done;
    }

    [Benchmark]
    public async Task PublishConsume_ForceSerialize()
    {
        var done = _forceLatch.BeginOp(out var seq);
        await _forcePublishEndpoint.Publish(new B1AsterMessage(seq, B1PayloadConstants.ExpectedValue, B1PayloadConstants.ExpectedTag));
        await done;
    }
}
