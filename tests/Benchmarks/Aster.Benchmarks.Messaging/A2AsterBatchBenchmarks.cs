using Aster.Messaging;
using Aster.Messaging.Transport.InMemory;
using BenchmarkDotNet.Attributes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Aster.Benchmarks.Messaging;

/// <summary>
/// A2 (ADR-030 §2.3, R30-5, R30-6, R30-12): <c>IBatchPublishEndpoint.PublishBatch</c> (100 messages) vs
/// 100 x <c>IPublishEndpoint.Publish</c> through <see cref="InMemoryTransport"/>.
/// <see cref="BenchmarkAttribute.OperationsPerInvoke"/> = 100 so BenchmarkDotNet reports ns/msg and B/msg directly.
/// </summary>
[MemoryDiagnoser]
[GcServer(false)]
[GcConcurrent(false)]
[InvocationCount(16, unrollFactor: 1)]
public class A2AsterBatchBenchmarks
{
    public const int BatchSize = 100;
    internal const string EndpointName = "bench-a2-batch";

    private IHost _host = null!;
    private IServiceScope _scope = null!;
    private IPublishEndpoint _publishEndpoint = null!;
    private IBatchPublishEndpoint _batchEndpoint = null!;
    private BatchCompletionLatch _latch = null!;
    private A2BatchMessage[] _batchBuffer = null!;
    private double _lastIdleAllocBytesPerMs;

    [GlobalSetup]
    public void Setup()
    {
        _latch = new BatchCompletionLatch();
        _batchBuffer = new A2BatchMessage[BatchSize];

        var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings
        {
            DisableDefaults = true,
        });

        builder.Services.AddSingleton(_latch);
        builder.Services.AddAsterMessaging(m =>
        {
            m.Telemetry.Enabled = false;
            m.DefaultRetry.MaxAttempts = 1;
            m.DefaultRedelivery.Intervals.Clear();
            m.AddTransport<InMemoryTransport>("inmemory");
            m.AddConsumer<A2BatchConsumer>();
            m.ConfigureEndpoint<A2BatchConsumer>(e =>
            {
                e.Name = EndpointName;
                e.Transport = "inmemory";
                e.ConcurrentMessageLimit = 1;
            });
        });
        MessagingParityAssertions.ConfigureEmptyHostLogging(builder.Services);

        _host = builder.Build();
        _host.StartAsync().GetAwaiter().GetResult();

        MessagingParityAssertions.AssertNullLogging(_host.Services, nameof(A2AsterBatchBenchmarks));
        MessagingParityAssertions.AssertNoHealthCheckHostedServices(_host.Services, nameof(A2AsterBatchBenchmarks));
        MessagingParityAssertions.AssertAsterInMemoryEndpoint(_host.Services, EndpointName, nameof(A2AsterBatchBenchmarks));

        _scope = _host.Services.CreateScope();
        _publishEndpoint = _scope.ServiceProvider.GetRequiredService<IPublishEndpoint>();
        _batchEndpoint = _scope.ServiceProvider.GetRequiredService<IBatchPublishEndpoint>();

        // Warmup and verify both 100 x Publish and PublishBatch(100).
        SinglePublish_100().WaitAsync(TimeSpan.FromSeconds(5)).GetAwaiter().GetResult();
        _latch.AssertAndResetIteration($"{nameof(A2AsterBatchBenchmarks)}/WarmupSingle");

        PublishBatch_100().WaitAsync(TimeSpan.FromSeconds(5)).GetAwaiter().GetResult();
        _latch.AssertAndResetIteration($"{nameof(A2AsterBatchBenchmarks)}/WarmupBatch");
        _latch.ResetAfterVerification();
        _lastIdleAllocBytesPerMs = MessagingParityAssertions.MeasureAndLogHostIdleAlloc(nameof(A2AsterBatchBenchmarks));
    }

    [IterationCleanup]
    public void IterationCleanup() => _latch.AssertAndResetIteration(nameof(A2AsterBatchBenchmarks));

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

    internal double LastIdleAllocBytesPerMs => _lastIdleAllocBytesPerMs;

    [Benchmark(OperationsPerInvoke = BatchSize)]
    public Task NoiseFloor() => Task.CompletedTask;

    [Benchmark(Baseline = true, OperationsPerInvoke = BatchSize)]
    public async Task SinglePublish_100()
    {
        var done = _latch.BeginBatch(BatchSize, out var batchId);
        for (var i = 0; i < BatchSize; i++)
        {
            var msg = new A2BatchMessage(batchId, i, A2BatchConsumer.ExpectedValue);
            _batchBuffer[i] = msg;
            await _publishEndpoint.Publish(msg);
        }

        await done;
    }

    [Benchmark(OperationsPerInvoke = BatchSize)]
    public async Task PublishBatch_100()
    {
        var done = _latch.BeginBatch(BatchSize, out var batchId);
        for (var i = 0; i < BatchSize; i++)
        {
            _batchBuffer[i] = new A2BatchMessage(batchId, i, A2BatchConsumer.ExpectedValue);
        }

        await _batchEndpoint.PublishBatch(_batchBuffer);
        await done;
    }
}
