using BenchmarkDotNet.Attributes;
using JasperFx.CodeGeneration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Wolverine;
using Wolverine.ErrorHandling;

namespace Aster.Benchmarks.Messaging;

/// <summary>
/// B2 (ADR-030 §2.4, R30-4, R30-5, R30-6, R30-8): WolverineFx 6.67.0 3-step Messaging + Mediator workflow
/// running in its own host/class separate from ASTER and MassTransit:
/// (1) local-queue handle <see cref="B2WolverineOrderPlaced"/> -> (2) <see cref="IMessageBus.InvokeAsync{T}"/>
/// (<see cref="B2WolverineReserveStock"/> -> <see cref="B2WolverineStockReservation"/>) ->
/// (3) <see cref="IMessageBus.PublishAsync{T}"/> <see cref="B2WolverineStockReserved"/> -> final local-queue handler.
/// </summary>
[MemoryDiagnoser]
[GcServer(false)]
[GcConcurrent(false)]
[InvocationCount(128, unrollFactor: 1)]
[BenchmarkCategory("B2")]
public class B2WolverineMediatorWorkflowBenchmarks
{
    internal const string OrderPlacedQueueName = "bench-b2-wolv-order-placed";
    internal const string StockReservedQueueName = "bench-b2-wolv-stock-reserved";

    private IHost _host = null!;
    private IServiceScope _scope = null!;
    private IMessageBus _messageBus = null!;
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
        builder.Services.DisableAllWolverineMessagePersistence();

        builder.UseWolverine(opts =>
        {
            opts.CodeGeneration.TypeLoadMode = TypeLoadMode.Dynamic;
            opts.Discovery.DisableConventionalDiscovery();
            opts.Discovery
                .IncludeType<B2WolverineOrderPlacedHandler>()
                .IncludeType<B2WolverineReserveStockHandler>()
                .IncludeType<B2WolverineStockReservedHandler>();
            opts.Policies.DisableConventionalLocalRouting();

            opts.LocalQueue(OrderPlacedQueueName)
                .BufferedInMemory()
                .MaximumParallelMessages(1)
                .TelemetryEnabled(false);

            opts.LocalQueue(StockReservedQueueName)
                .BufferedInMemory()
                .MaximumParallelMessages(1)
                .TelemetryEnabled(false);

            opts.PublishMessage<B2WolverineOrderPlaced>().ToLocalQueue(OrderPlacedQueueName);
            opts.PublishMessage<B2WolverineStockReserved>().ToLocalQueue(StockReservedQueueName);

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

        MessagingParityAssertions.AssertNullLogging(_host.Services, nameof(B2WolverineMediatorWorkflowBenchmarks));
        MessagingParityAssertions.AssertNoHealthCheckHostedServices(_host.Services, nameof(B2WolverineMediatorWorkflowBenchmarks));
        MessagingParityAssertions.AssertWolverineFairness(
            _host,
            OrderPlacedQueueName,
            typeof(B2WolverineOrderPlaced),
            nameof(B2WolverineMediatorWorkflowBenchmarks));
        MessagingParityAssertions.AssertWolverineFairness(
            _host,
            StockReservedQueueName,
            typeof(B2WolverineStockReserved),
            nameof(B2WolverineMediatorWorkflowBenchmarks));

        _scope = _host.Services.CreateScope();
        _messageBus = _scope.ServiceProvider.GetRequiredService<IMessageBus>();

        // Trigger TypeLoadMode.Dynamic code generation for all 3 workflow handlers and verify strict 3-step ordering.
        for (var i = 0; i < 8; i++)
        {
            var done = _tracker.BeginOp(out var seq);
            _messageBus.PublishAsync(
                    new B2WolverineOrderPlaced(seq, B2WorkflowConstants.ExpectedOrderId, B2WorkflowConstants.ExpectedQuantity))
                .AsTask().GetAwaiter().GetResult();
            done.WaitAsync(TimeSpan.FromSeconds(10)).GetAwaiter().GetResult();
        }

        _tracker.AssertAndResetIteration($"{nameof(B2WolverineMediatorWorkflowBenchmarks)}/Warmup");
        _tracker.ResetAfterVerification();
        _lastIdleAllocBytesPerMs = MessagingParityAssertions.MeasureAndLogHostIdleAlloc(nameof(B2WolverineMediatorWorkflowBenchmarks));
    }

    [IterationCleanup]
    public void IterationCleanup() => _tracker.AssertAndResetIteration(nameof(B2WolverineMediatorWorkflowBenchmarks));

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
        await _messageBus.PublishAsync(
            new B2WolverineOrderPlaced(seq, B2WorkflowConstants.ExpectedOrderId, B2WorkflowConstants.ExpectedQuantity));
        await done;
    }
}
