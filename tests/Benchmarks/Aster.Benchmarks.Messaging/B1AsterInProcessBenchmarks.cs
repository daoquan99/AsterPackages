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
[BenchmarkCategory("B1")]
public class B1AsterInProcessBenchmarks
{
    internal const string DefaultEndpointName = "bench-b1-aster-default";
    internal const string ForceSerializeEndpointName = "bench-b1-aster-forceser";

    private IHost? _host;
    private IServiceScope? _scope;
    private IPublishEndpoint _publishEndpoint = null!;
    private OpCompletionLatch _latch = null!;
    private EnvelopePayloadObservation _observation = null!;
    private string _activeLabel = string.Empty;
    private double _lastIdleAllocBytesPerMs;

    [GlobalSetup(Targets = [nameof(NoiseFloor), nameof(PublishConsume_Default_Serialized)])]
    public void SetupDefault() =>
        SetupActiveHost(
            DefaultEndpointName,
            explicitSerializer: false,
            $"{nameof(B1AsterInProcessBenchmarks)}/Default_Serialized");

    [GlobalSetup(Target = nameof(PublishConsume_ForceSerialize))]
    public void SetupForceSerialize() =>
        SetupActiveHost(
            ForceSerializeEndpointName,
            explicitSerializer: true,
            $"{nameof(B1AsterInProcessBenchmarks)}/ForceSerialize");

    private void SetupActiveHost(string endpointName, bool explicitSerializer, string label)
    {
        MessagingParityAssertions.Require(_host is null, $"{label}: only one host may be alive per benchmark process.");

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

    internal EnvelopePayloadObservation ObservationProbe => _observation;

    internal double LastIdleAllocBytesPerMs => _lastIdleAllocBytesPerMs;

    [Benchmark]
    public Task NoiseFloor() => Task.CompletedTask;

    [Benchmark(Baseline = true)]
    public async Task PublishConsume_Default_Serialized()
    {
        var done = _latch.BeginOp(out var seq);
        await _publishEndpoint.Publish(new B1AsterMessage(seq, B1PayloadConstants.ExpectedValue, B1PayloadConstants.ExpectedTag));
        await done;
    }

    [Benchmark]
    public async Task PublishConsume_ForceSerialize()
    {
        var done = _latch.BeginOp(out var seq);
        await _publishEndpoint.Publish(new B1AsterMessage(seq, B1PayloadConstants.ExpectedValue, B1PayloadConstants.ExpectedTag));
        await done;
    }
}
