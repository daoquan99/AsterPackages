using System.Reflection;
using Aster.Mediator;
using Aster.Messaging;
using Aster.Messaging.Transport.InMemory;
using BenchmarkDotNet.Attributes;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Aster.Benchmarks.Messaging;

/// <summary>
/// B2 (ADR-030 §2.4, R30-5, R30-6, R30-8): ASTER 3-step Messaging + Mediator workflow
/// running in its own host/class separate from competitor frameworks:
/// (1) consume <see cref="B2AsterOrderPlaced"/> -> (2) <see cref="Aster.Mediator.IMediator.Send{TResponse}"/>
/// (<see cref="B2AsterReserveStock"/> -> <see cref="B2AsterStockReservation"/>) ->
/// (3) <see cref="IPublishEndpoint.Publish{TMessage}"/> <see cref="B2AsterStockReserved"/> -> final consumer.
/// </summary>
[MemoryDiagnoser]
[GcServer(false)]
[GcConcurrent(false)]
[InvocationCount(128, unrollFactor: 1)]
[BenchmarkCategory("B2")]
public class B2AsterMediatorWorkflowBenchmarks
{
    internal const string OrderPlacedEndpointName = "bench-b2-aster-order-placed";
    internal const string StockReservedEndpointName = "bench-b2-aster-stock-reserved";

    private IHost _host = null!;
    private IServiceScope _scope = null!;
    private IPublishEndpoint _publishEndpoint = null!;
    private WorkflowCompletionTracker _tracker = null!;
    private double _lastIdleAllocBytesPerMs;

    [GlobalSetup]
    public void Setup()
    {
        MessagingParityAssertions.Require(
            typeof(B2AsterMediatorWorkflowBenchmarks).Assembly.GetCustomAttribute<AsterGeneratedMediatorModuleAttribute>() is not null,
            "Aster.Mediator.SourceGenerator did not emit AsterGeneratedMediatorModuleAttribute on Aster.Benchmarks.Messaging.");

        _tracker = new WorkflowCompletionTracker();

        var builder = Host.CreateEmptyApplicationBuilder(new HostApplicationBuilderSettings
        {
            DisableDefaults = true,
        });

        builder.Services.AddSingleton(_tracker);

        AsterMediatorOptions? capturedMediatorOptions = null;
        builder.Services.AddAsterMediator(o =>
        {
            capturedMediatorOptions = o;
            o.UseGeneratedRegistrations = true;
            o.MediatorLifetime = ServiceLifetime.Scoped;
            o.HandlerLifetime = ServiceLifetime.Transient;
            o.RegisterServicesFromAssemblyContaining<B2AsterReserveStockHandler>();
        });

        MessagingParityAssertions.Require(
            capturedMediatorOptions is not null,
            $"{nameof(B2AsterMediatorWorkflowBenchmarks)}: AddAsterMediator options delegate was not invoked.");

        var generatedModuleUseCount = ReadInternalIntProperty(capturedMediatorOptions!, "GeneratedModuleUseCount");
        var reflectionScanCount = ReadInternalIntProperty(capturedMediatorOptions!, "ReflectionScanCount");
        MessagingParityAssertions.Require(
            generatedModuleUseCount == 1 && reflectionScanCount == 0,
            $"{nameof(B2AsterMediatorWorkflowBenchmarks)}: expected generated mediator module registration (generated={generatedModuleUseCount}, reflection={reflectionScanCount}).");

        builder.Services.AddAsterMessaging(m =>
        {
            m.Telemetry.Enabled = false;
            m.DefaultRetry.MaxAttempts = 1;
            m.DefaultRedelivery.Intervals.Clear();
            m.AddTransport<InMemoryTransport>("inmemory");
            m.AddConsumer<B2AsterOrderPlacedConsumer>();
            m.AddConsumer<B2AsterStockReservedConsumer>();
            m.ConfigureEndpoint<B2AsterOrderPlacedConsumer>(e =>
            {
                e.Name = OrderPlacedEndpointName;
                e.Transport = "inmemory";
                e.ConcurrentMessageLimit = 1;
            });
            m.ConfigureEndpoint<B2AsterStockReservedConsumer>(e =>
            {
                e.Name = StockReservedEndpointName;
                e.Transport = "inmemory";
                e.ConcurrentMessageLimit = 1;
            });
        });
        MessagingParityAssertions.ConfigureEmptyHostLogging(builder.Services);

        _host = builder.Build();
        _host.StartAsync().GetAwaiter().GetResult();

        MessagingParityAssertions.AssertNullLogging(_host.Services, nameof(B2AsterMediatorWorkflowBenchmarks));
        MessagingParityAssertions.AssertNoHealthCheckHostedServices(_host.Services, nameof(B2AsterMediatorWorkflowBenchmarks));
        MessagingParityAssertions.AssertAsterInMemoryEndpoint(_host.Services, OrderPlacedEndpointName, nameof(B2AsterMediatorWorkflowBenchmarks));
        MessagingParityAssertions.AssertAsterInMemoryEndpoint(_host.Services, StockReservedEndpointName, nameof(B2AsterMediatorWorkflowBenchmarks));

        _scope = _host.Services.CreateScope();
        _publishEndpoint = _scope.ServiceProvider.GetRequiredService<IPublishEndpoint>();

        // Warmup and verify strict 3-step ordering and payload round-trip.
        for (var i = 0; i < 4; i++)
        {
            var done = _tracker.BeginOp(out var seq);
            _publishEndpoint.Publish(
                    new B2AsterOrderPlaced(seq, B2WorkflowConstants.ExpectedOrderId, B2WorkflowConstants.ExpectedQuantity))
                .GetAwaiter().GetResult();
            done.WaitAsync(TimeSpan.FromSeconds(5)).GetAwaiter().GetResult();
        }

        _tracker.AssertAndResetIteration($"{nameof(B2AsterMediatorWorkflowBenchmarks)}/Warmup");
        _tracker.ResetAfterVerification();
        _lastIdleAllocBytesPerMs = MessagingParityAssertions.MeasureAndLogHostIdleAlloc(nameof(B2AsterMediatorWorkflowBenchmarks));
    }

    [IterationCleanup]
    public void IterationCleanup() => _tracker.AssertAndResetIteration(nameof(B2AsterMediatorWorkflowBenchmarks));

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
            new B2AsterOrderPlaced(seq, B2WorkflowConstants.ExpectedOrderId, B2WorkflowConstants.ExpectedQuantity));
        await done;
    }

    private static int ReadInternalIntProperty(AsterMediatorOptions options, string propertyName)
    {
        var prop = typeof(AsterMediatorOptions).GetProperty(propertyName, BindingFlags.Instance | BindingFlags.NonPublic);
        MessagingParityAssertions.Require(prop is not null, $"Missing internal property AsterMediatorOptions.{propertyName}.");
        return (int)prop!.GetValue(options)!;
    }
}
