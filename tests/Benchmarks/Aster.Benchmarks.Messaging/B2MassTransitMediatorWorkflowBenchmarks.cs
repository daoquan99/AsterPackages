using BenchmarkDotNet.Attributes;
using MassTransit;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Aster.Benchmarks.Messaging;

/// <summary>
/// B2 (ADR-030 §2.4, R30-5, R30-6, R30-8): MassTransit 8.5.12 3-step Messaging + Mediator workflow
/// running in its own host/class separate from ASTER and Wolverine ("2 stack MassTransit":
/// InMemory bus + MassTransit Mediator <see cref="MassTransit.Mediator.IScopedMediator"/>):
/// (1) consume <see cref="B2MassTransitOrderPlaced"/> -> (2) <see cref="MassTransit.Mediator.IScopedMediator"/>
/// request/response (<see cref="B2MassTransitReserveStock"/> -> <see cref="B2MassTransitStockReservation"/>) ->
/// (3) <c>context.Publish</c> <see cref="B2MassTransitStockReserved"/> -> final consumer.
/// </summary>
[MemoryDiagnoser]
[GcServer(false)]
[GcConcurrent(false)]
[InvocationCount(128, unrollFactor: 1)]
[BenchmarkCategory("B2")]
public class B2MassTransitMediatorWorkflowBenchmarks
{
    internal const string OrderPlacedEndpointName = "bench-b2-mt-order-placed";
    internal const string StockReservedEndpointName = "bench-b2-mt-stock-reserved";

    private IHost _host = null!;
    private IServiceScope _scope = null!;
    private IPublishEndpoint _publishEndpoint = null!;
    private WorkflowCompletionTracker _tracker = null!;
    private double _lastIdleAllocBytesPerMs;

    [GlobalSetup]
    public void Setup()
    {
        _tracker = new WorkflowCompletionTracker();

        var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings
        {
            DisableDefaults = true,
        });

        builder.Services.AddSingleton(_tracker);

        // Stack 1: MassTransit Mediator (IScopedMediator) for step 2 ReserveStock.
        builder.Services.AddMediator(m =>
        {
            m.AddConsumer<B2MassTransitReserveStockConsumer>();
        });

        // Stack 2: MassTransit InMemory Bus for steps 1 and 3.
        builder.Services.AddMassTransit(x =>
        {
            x.AddConsumer<B2MassTransitOrderPlacedConsumer>();
            x.AddConsumer<B2MassTransitStockReservedConsumer>();
            x.UsingInMemory((ctx, cfg) =>
            {
                cfg.ConcurrentMessageLimit = 1;
                cfg.ReceiveEndpoint(OrderPlacedEndpointName, e =>
                {
                    e.ConcurrentMessageLimit = 1;
                    e.ConfigureConsumer<B2MassTransitOrderPlacedConsumer>(ctx);
                });
                cfg.ReceiveEndpoint(StockReservedEndpointName, e =>
                {
                    e.ConcurrentMessageLimit = 1;
                    e.ConfigureConsumer<B2MassTransitStockReservedConsumer>(ctx);
                });
            });
        });

        MessagingParityAssertions.RemoveHealthCheckRegistrations(builder.Services);
        MessagingParityAssertions.ConfigureEmptyHostLogging(builder.Services);

        _host = builder.Build();
        _host.StartAsync().GetAwaiter().GetResult();

        MessagingParityAssertions.AssertNullLogging(_host.Services, nameof(B2MassTransitMediatorWorkflowBenchmarks));
        MessagingParityAssertions.AssertNoHealthCheckHostedServices(_host.Services, nameof(B2MassTransitMediatorWorkflowBenchmarks));

        _scope = _host.Services.CreateScope();
        _publishEndpoint = _scope.ServiceProvider.GetRequiredService<IPublishEndpoint>();

        // Warmup and verify strict 3-step ordering and payload round-trip.
        for (var i = 0; i < 4; i++)
        {
            var done = _tracker.BeginOp(out var seq);
            _publishEndpoint.Publish(
                    new B2MassTransitOrderPlaced(seq, B2WorkflowConstants.ExpectedOrderId, B2WorkflowConstants.ExpectedQuantity))
                .GetAwaiter().GetResult();
            done.WaitAsync(TimeSpan.FromSeconds(5)).GetAwaiter().GetResult();
        }

        _tracker.AssertAndResetIteration($"{nameof(B2MassTransitMediatorWorkflowBenchmarks)}/Warmup");
        _tracker.ResetAfterVerification();
        _lastIdleAllocBytesPerMs = MessagingParityAssertions.MeasureAndLogHostIdleAlloc(nameof(B2MassTransitMediatorWorkflowBenchmarks));
    }

    [IterationCleanup]
    public void IterationCleanup() => _tracker.AssertAndResetIteration(nameof(B2MassTransitMediatorWorkflowBenchmarks));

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

    [Benchmark]
    public Task NoiseFloor() => Task.CompletedTask;

    [Benchmark(Baseline = true)]
    public async Task Workflow_ThreeStep()
    {
        var done = _tracker.BeginOp(out var seq);
        await _publishEndpoint.Publish(
            new B2MassTransitOrderPlaced(seq, B2WorkflowConstants.ExpectedOrderId, B2WorkflowConstants.ExpectedQuantity));
        await done;
    }
}
