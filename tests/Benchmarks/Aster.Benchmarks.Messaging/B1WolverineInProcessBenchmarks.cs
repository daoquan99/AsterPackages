using BenchmarkDotNet.Attributes;
using JasperFx.CodeGeneration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Wolverine;
using Wolverine.ErrorHandling;

namespace Aster.Benchmarks.Messaging;

/// <summary>
/// B1 (ADR-030 §2.4, R30-5, R30-6, R30-7): WolverineFx 6.67.0 <c>LocalQueue</c> (<c>BufferedInMemory</c>)
/// publish -> handle benchmark running in its own host/class separate from ASTER and MassTransit.
/// Wolverine passes CLR instances directly through local queues (<c>Envelope.SerializedDataIfAny</c> null/empty without
/// triggering lazy <see cref="Envelope.Data"/> serialization) and has no built-in configuration to force in-process
/// serialization on local queues, so the ForceSerialize case is N/A.
/// </summary>
[MemoryDiagnoser]
[GcServer(false)]
[GcConcurrent(false)]
[InvocationCount(128, unrollFactor: 1)]
[BenchmarkCategory("B1")]
public class B1WolverineInProcessBenchmarks
{
    internal const string LocalQueueName = "bench-b1-wolv";

    private IHost _host = null!;
    private IServiceScope _scope = null!;
    private IMessageBus _messageBus = null!;
    private OpCompletionLatch _latch = null!;
    private B1WolverineObservation _observation = null!;
    private double _lastIdleAllocBytesPerMs;

    [GlobalSetup]
    public void Setup()
    {
        _latch = new OpCompletionLatch();
        _observation = new B1WolverineObservation();

        var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings
        {
            DisableDefaults = true,
        });

        builder.Services.AddSingleton(_latch);
        builder.Services.AddSingleton(_observation);
        builder.Services.DisableAllWolverineMessagePersistence();

        builder.UseWolverine(opts =>
        {
            opts.CodeGeneration.TypeLoadMode = TypeLoadMode.Dynamic;
            opts.Discovery.DisableConventionalDiscovery();
            opts.Discovery.IncludeType<B1WolverineHandler>();
            opts.Policies.DisableConventionalLocalRouting();

            opts.LocalQueue(LocalQueueName)
                .BufferedInMemory()
                .MaximumParallelMessages(1)
                .TelemetryEnabled(false);

            opts.PublishMessage<B1WolverineMessage>().ToLocalQueue(LocalQueueName);

            opts.Policies.AllLocalQueues(q => q
                .BufferedInMemory()
                .MaximumParallelMessages(1)
                .TelemetryEnabled(false));

            opts.Policies.OnAnyException().Discard();
            opts.Policies.LogMessageStarting(LogLevel.None);
            opts.Policies.MessageSuccessLogLevel(LogLevel.None);
            opts.Policies.MessageExecutionLogLevel(LogLevel.None);
            opts.Policies.MessageFailureLogLevel(LogLevel.None);
            opts.Durability.DurabilityAgentEnabled = false;
            opts.Heartbeat.Enabled = false;
        });

        MessagingParityAssertions.ConfigureEmptyHostLogging(builder.Services);

        _host = builder.Build();
        _host.StartAsync().GetAwaiter().GetResult();

        MessagingParityAssertions.AssertNullLogging(_host.Services, nameof(B1WolverineInProcessBenchmarks));
        MessagingParityAssertions.AssertNoHealthCheckHostedServices(_host.Services, nameof(B1WolverineInProcessBenchmarks));
        MessagingParityAssertions.AssertWolverineFairness(_host, LocalQueueName, typeof(B1WolverineMessage), nameof(B1WolverineInProcessBenchmarks));

        _scope = _host.Services.CreateScope();
        _messageBus = _scope.ServiceProvider.GetRequiredService<IMessageBus>();

        // Trigger TypeLoadMode.Dynamic code generation and verify local-queue CLR pass-through semantics.
        for (var i = 0; i < 8; i++)
        {
            var done = _latch.BeginOp(out var seq);
            _messageBus.PublishAsync(new B1WolverineMessage(seq, B1PayloadConstants.ExpectedValue, B1PayloadConstants.ExpectedTag))
                .AsTask().GetAwaiter().GetResult();
            done.WaitAsync(TimeSpan.FromSeconds(10)).GetAwaiter().GetResult();
        }

        MessagingParityAssertions.Require(
            B1WolverineHandler.HasSerializedDataIfAnyProperty,
            $"{nameof(B1WolverineInProcessBenchmarks)}: Envelope.SerializedDataIfAny property missing.");
        MessagingParityAssertions.Require(
            _observation.SerializedDataLength == 0,
            $"{nameof(B1WolverineInProcessBenchmarks)}: expected Wolverine LocalQueue to bypass serialization (SerializedDataIfAny length == 0), got {_observation.SerializedDataLength}.");
        MessagingParityAssertions.Require(
            !string.IsNullOrWhiteSpace(_observation.Destination),
            $"{nameof(B1WolverineInProcessBenchmarks)}: expected non-empty envelope Destination URI.");

        Console.WriteLine($"[{nameof(B1WolverineInProcessBenchmarks)}/Default_ClrPassThrough] serializer=none(in-memory CLR pass-through) dataBytes={_observation.SerializedDataLength} contentType={_observation.ContentType ?? "null"} destination={_observation.Destination} forceSerialize=N/A");

        _observation.ShouldInspectEnvelope = false;
        _latch.AssertAndResetIteration($"{nameof(B1WolverineInProcessBenchmarks)}/Warmup");
        _latch.ResetAfterVerification();
        _lastIdleAllocBytesPerMs = MessagingParityAssertions.MeasureAndLogHostIdleAlloc($"{nameof(B1WolverineInProcessBenchmarks)}/Default_ClrPassThrough");
    }

    [IterationCleanup]
    public void IterationCleanup() => _latch.AssertAndResetIteration(nameof(B1WolverineInProcessBenchmarks));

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

    internal B1WolverineObservation ObservationProbe => _observation;

    internal double LastIdleAllocBytesPerMs => _lastIdleAllocBytesPerMs;

    [Benchmark]
    public Task NoiseFloor() => Task.CompletedTask;

    [Benchmark(Baseline = true)]
    public async Task PublishConsume_Default_ClrPassThrough()
    {
        var done = _latch.BeginOp(out var seq);
        await _messageBus.PublishAsync(new B1WolverineMessage(seq, B1PayloadConstants.ExpectedValue, B1PayloadConstants.ExpectedTag));
        await done;
    }
}
