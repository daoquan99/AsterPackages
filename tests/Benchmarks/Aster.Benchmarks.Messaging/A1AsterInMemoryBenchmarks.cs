using Aster.Messaging;
using Aster.Messaging.Transport.InMemory;
using BenchmarkDotNet.Attributes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Aster.Benchmarks.Messaging;

/// <summary>
/// A1 (ADR-030 §2.3, R30-5, R30-6, R30-12): ASTER-only <see cref="InMemoryTransport"/> publish -> consume
/// single-message latency and process-wide iteration allocation (with host noise floor).
/// </summary>
[MemoryDiagnoser]
[GcServer(false)]
[GcConcurrent(false)]
[InvocationCount(128, unrollFactor: 1)]
public class A1AsterInMemoryBenchmarks
{
    internal const string EndpointName = "bench-a1-ping";

    private IHost _host = null!;
    private IServiceScope _scope = null!;
    private IPublishEndpoint _publishEndpoint = null!;
    private OpCompletionLatch _latch = null!;
    private EnvelopePayloadObservation _observation = null!;
    private double _lastIdleAllocBytesPerMs;

    [GlobalSetup]
    public void Setup()
    {
        _latch = new OpCompletionLatch();
        _observation = new EnvelopePayloadObservation();

        var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings
        {
            DisableDefaults = true,
        });

        builder.Services.AddSingleton(_latch);
        builder.Services.AddSingleton(_observation);
        builder.Services.AddAsterMessaging(m =>
        {
            m.Telemetry.Enabled = false;
            m.DefaultRetry.MaxAttempts = 1;
            m.DefaultRedelivery.Intervals.Clear();
            m.AddTransport<InMemoryTransport>("inmemory");
            m.AddConsumer<A1PingConsumer>();
            m.ConfigureEndpoint<A1PingConsumer>(e =>
            {
                e.Name = EndpointName;
                e.Transport = "inmemory";
                e.ConcurrentMessageLimit = 1;
            });
        });
        MessagingParityAssertions.ConfigureEmptyHostLogging(builder.Services);

        _host = builder.Build();
        _host.StartAsync().GetAwaiter().GetResult();

        MessagingParityAssertions.AssertNullLogging(_host.Services, nameof(A1AsterInMemoryBenchmarks));
        MessagingParityAssertions.AssertNoHealthCheckHostedServices(_host.Services, nameof(A1AsterInMemoryBenchmarks));
        MessagingParityAssertions.AssertAsterInMemoryEndpoint(_host.Services, EndpointName, nameof(A1AsterInMemoryBenchmarks));

        _scope = _host.Services.CreateScope();
        _publishEndpoint = _scope.ServiceProvider.GetRequiredService<IPublishEndpoint>();

        // Warmup and round-trip parity verification before measurement.
        for (var i = 0; i < 4; i++)
        {
            var done = _latch.BeginOp(out var seq);
            _publishEndpoint.Publish(new A1PingMessage(seq, A1PingConsumer.ExpectedValue, A1PingConsumer.ExpectedTag))
                .GetAwaiter().GetResult();
            done.WaitAsync(TimeSpan.FromSeconds(5)).GetAwaiter().GetResult();
        }

        // Verify serializer observation recorded across consumer scopes.
        MessagingParityAssertions.Require(
            string.Equals(_observation.ContentType, "application/json", StringComparison.Ordinal)
            && _observation.BodyLength > 0,
            $"{nameof(A1AsterInMemoryBenchmarks)}: expected serialized JSON envelope, got contentType='{_observation.ContentType}', length={_observation.BodyLength}.");

        _observation.ShouldInspectEnvelope = false;
        _latch.AssertAndResetIteration($"{nameof(A1AsterInMemoryBenchmarks)}/Warmup");
        _latch.ResetAfterVerification();
        _lastIdleAllocBytesPerMs = MessagingParityAssertions.MeasureAndLogHostIdleAlloc(nameof(A1AsterInMemoryBenchmarks));
    }

    [IterationCleanup]
    public void IterationCleanup() => _latch.AssertAndResetIteration(nameof(A1AsterInMemoryBenchmarks));

    [GlobalCleanup]
    public void Cleanup()
    {
        if (_scope is not null)
        {
            MessagingParityAssertions.DisposeScope(_scope);
        }

        if (_host is not null)
        {
            MessagingParityAssertions.StopAndDisposeHost(_host);
        }
    }

    internal EnvelopePayloadObservation ObservationProbe => _observation;

    internal OpCompletionLatch Latch => _latch;

    internal double LastIdleAllocBytesPerMs => _lastIdleAllocBytesPerMs;

    [Benchmark]
    public Task NoiseFloor() => Task.CompletedTask;

    [Benchmark(Baseline = true)]
    public async Task PublishConsume_Single()
    {
        var done = _latch.BeginOp(out var seq);
        await _publishEndpoint.Publish(new A1PingMessage(seq, A1PingConsumer.ExpectedValue, A1PingConsumer.ExpectedTag));
        await done;
    }
}
