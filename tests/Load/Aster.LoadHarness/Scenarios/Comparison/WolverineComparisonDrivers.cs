using System.Diagnostics;
using JasperFx.CodeGeneration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using Wolverine;
using Wolverine.Configuration;
using Wolverine.ErrorHandling;
using Wolverine.Persistence.Durability;
using Wolverine.RabbitMQ;
using Wolverine.Tracking;
using ExchangeType = Wolverine.RabbitMQ.ExchangeType;

namespace Aster.LoadHarness.Scenarios.Comparison;

// =============================================================================
// Wolverine C1 & C2 Handlers (explicitly registered via DisableConventionalDiscovery)
// =============================================================================

public sealed class ComparisonWolverineC1Handler(
    ComparisonTrackerRegistry registry,
    ConcurrencyProbe concurrencyProbe)
{
    public Task HandleAsync(ComparisonMessage message)
    {
        concurrencyProbe.Enter();
        try
        {
            registry.RecordC1Delivery(message.RunId, message.Seq, message.SentTimestamp);
            return Task.CompletedTask;
        }
        finally
        {
            concurrencyProbe.Exit();
        }
    }
}

public sealed class ComparisonWolverineOrderPlacedHandler(
    ComparisonTrackerRegistry registry,
    ConcurrencyProbe concurrencyProbe)
{
    public async Task HandleAsync(ComparisonOrderPlaced message, IMessageBus bus, CancellationToken ct)
    {
        concurrencyProbe.Enter();
        try
        {
            registry.RecordC2Step1(message.RunId, message.Seq, message.OrderId, message.Quantity);

            var reservation = await bus.InvokeAsync<ComparisonStockReservation>(
                new ComparisonWolverineReserveStock(message.Seq, message.OrderId, message.Quantity),
                ct).ConfigureAwait(false);

            registry.RecordC2Step2(message.RunId, message.Seq, message.OrderId, message.Quantity);

            if (!reservation.Ok || reservation.Qty != message.Quantity)
            {
                registry.RecordC2Step3(message.RunId, message.Seq, message.SentTimestamp, message.OrderId, reservation.Qty, reservationOk: false);
                return;
            }

            await bus.PublishAsync(new ComparisonStockReserved(
                message.RunId,
                message.Seq,
                message.SentTimestamp,
                message.OrderId,
                reservation.Qty,
                message.Padding)).ConfigureAwait(false);
        }
        finally
        {
            concurrencyProbe.Exit();
        }
    }
}

public sealed class ComparisonWolverineReserveStockHandler
{
    public Task<ComparisonStockReservation> HandleAsync(ComparisonWolverineReserveStock request, CancellationToken ct)
    {
        _ = ct;
        return Task.FromResult(new ComparisonStockReservation(Ok: true, Qty: request.Quantity));
    }
}

public sealed class ComparisonWolverineStockReservedHandler(
    ComparisonTrackerRegistry registry,
    ConcurrencyProbe concurrencyProbe)
{
    public Task HandleAsync(ComparisonStockReserved message)
    {
        concurrencyProbe.EnterSecondary();
        try
        {
            registry.RecordC2Step3(message.RunId, message.Seq, message.SentTimestamp, message.OrderId, message.Qty, reservationOk: true);
            return Task.CompletedTask;
        }
        finally
        {
            concurrencyProbe.ExitSecondary();
        }
    }
}

// =============================================================================
// Wolverine C1 & C2 Drivers
// =============================================================================

internal static class WolverineFairnessAssertions
{
    public static void AssertRabbitMqFairness(IHost host, string[] listenerQueueNames, int expectedConcurrency, string label)
    {
        if (host.Services.GetServices<IMessageStore>().Any())
        {
            throw new InvalidOperationException($"{label}: Wolverine must not register any IMessageStore.");
        }

        var runtime = host.GetRuntime();
        if (runtime.Storage is not NullMessageStore)
        {
            throw new InvalidOperationException(
                $"{label}: expected NullMessageStore, got {runtime.Storage?.GetType().FullName ?? "null"}.");
        }

        if (runtime.Options.Durability.DurabilityAgentEnabled)
        {
            throw new InvalidOperationException($"{label}: Wolverine DurabilityAgentEnabled must be false.");
        }

        if (runtime.Options.Heartbeat.Enabled)
        {
            throw new InvalidOperationException($"{label}: Wolverine Heartbeat must be disabled.");
        }

        foreach (var queueName in listenerQueueNames)
        {
            var endpoint = runtime.Endpoints.EndpointByName(queueName)
                ?? throw new InvalidOperationException($"{label}: missing Wolverine endpoint '{queueName}'.");

            if (endpoint.Mode != EndpointMode.BufferedInMemory)
            {
                throw new InvalidOperationException(
                    $"{label}: endpoint '{queueName}' must be BufferedInMemory, got {endpoint.Mode}.");
            }

            if (endpoint.MaxDegreeOfParallelism != expectedConcurrency)
            {
                throw new InvalidOperationException(
                    $"{label}: endpoint '{queueName}' MaxDegreeOfParallelism={endpoint.MaxDegreeOfParallelism}, expected {expectedConcurrency}.");
            }

            if (endpoint.TelemetryEnabled)
            {
                throw new InvalidOperationException($"{label}: endpoint '{queueName}' TelemetryEnabled must be false.");
            }
        }
    }
}

public sealed class WolverineC1Driver : IComparisonDriver
{
    private IHost? _host;
    private IMessageBus _bus = null!;
    private int _serializedBodyBytes;

    public string FrameworkName => "Wolverine";
    public string ScenarioLabel => "WolverineFx.RabbitMQ 6.67.0 (TypeLoadMode.Dynamic)";
    public bool IsWolverine => true;
    public bool IsMassTransit => false;
    public int SerializedBodyBytes => _serializedBodyBytes;

    public async Task StartAsync(
        LoadOptions options,
        string rabbitMqUri,
        ComparisonTopologySpec topology,
        ComparisonTrackerRegistry registry,
        ConcurrencyProbe concurrencyProbe,
        CancellationToken cancellationToken)
    {
        var builder = ComparisonDriverSupport.CreateEmptyHostBuilder();
        builder.Services.AddSingleton(registry);
        builder.Services.AddSingleton(concurrencyProbe);
        builder.Services.DisableAllWolverineMessagePersistence();

        builder.UseWolverine(opts =>
        {
            opts.CodeGeneration.TypeLoadMode = TypeLoadMode.Dynamic;
            opts.Discovery.DisableConventionalDiscovery();
            opts.Discovery.IncludeType<ComparisonWolverineC1Handler>();
            opts.Policies.DisableConventionalLocalRouting();

            opts.UseRabbitMq(new Uri(rabbitMqUri))
                .DisableDeadLetterQueueing()
                .DisableSystemRequestReplyQueueDeclaration()
                .ConfigureChannelCreation(ch =>
                {
                    ch.PublisherConfirmationsEnabled = true;
                    ch.PublisherConfirmationTrackingEnabled = true;
                    ch.ConsumerDispatchConcurrency = (ushort)Math.Clamp(options.ConsumerConcurrency, 1, ushort.MaxValue);
                });

            opts.ListenToRabbitQueue(topology.Queue1Name)
                .ExternallyOwned()
                .DisableDeadLetterQueueing()
                .BufferedInMemory()
                .PreFetchCount((ushort)Math.Clamp(options.Prefetch, 1, ushort.MaxValue))
                .ConsumerDispatchConcurrency((ushort)Math.Clamp(options.ConsumerConcurrency, 1, ushort.MaxValue))
                .MaximumParallelMessages(options.ConsumerConcurrency)
                .TelemetryEnabled(false);

            opts.PublishMessage<ComparisonMessage>()
                .ToRabbitExchange(topology.Exchange1Name, ex =>
                {
                    ex.ExchangeType = ExchangeType.Fanout;
                    ex.IsDurable = true;
                    ex.AutoDelete = false;
                })
                .ExternallyOwned()
                .UseInterop((_, mapper) => mapper.MapOutgoingProperty(
                    e => e.WasPersistedInOutbox,
                    (_, props) => props.DeliveryMode = DeliveryModes.Persistent))
                .SendInline()
                .TelemetryEnabled(false);

            opts.Policies.OnAnyException().Discard();
            opts.Policies.LogMessageStarting(LogLevel.None);
            opts.Policies.MessageSuccessLogLevel(LogLevel.None);
            opts.Policies.MessageExecutionLogLevel(LogLevel.None);
            opts.Policies.MessageFailureLogLevel(LogLevel.None);
            opts.Durability.DurabilityAgentEnabled = false;
            opts.Heartbeat.Enabled = false;
        });

        ComparisonDriverSupport.ConfigureNullLoggingAndNoHealthChecks(builder.Services);

        _host = builder.Build();
        await _host.StartAsync(cancellationToken).ConfigureAwait(false);
        ComparisonDriverSupport.AssertNullLoggingAndNoHealthChecks(_host.Services, nameof(WolverineC1Driver));
        WolverineFairnessAssertions.AssertRabbitMqFairness(
            _host,
            [topology.Queue1Name],
            options.ConsumerConcurrency,
            nameof(WolverineC1Driver));

        _bus = _host.Services.GetRequiredService<IMessageBus>();

        var sampleRunId = $"m-{Guid.NewGuid():N}";
        var pad = ComparisonPayloadHelper.CreateC1Padding(options.PayloadBytes, sampleRunId);
        _serializedBodyBytes = ComparisonPayloadHelper.MeasureC1SerializedBytes(sampleRunId, pad);
    }

    public Task PublishAsync(string runId, long seq, string padding, CancellationToken cancellationToken)
    {
        _ = cancellationToken;
        return _bus.PublishAsync(new ComparisonMessage(runId, seq, Stopwatch.GetTimestamp(), padding)).AsTask();
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        _ = cancellationToken;
        await ComparisonDriverSupport.StopAndDisposeHostQuietlyAsync(_host).ConfigureAwait(false);
        _host = null;
    }

    public ValueTask DisposeAsync() => new(StopAsync(CancellationToken.None));
}

public sealed class WolverineC2Driver : IComparisonDriver
{
    private IHost? _host;
    private IMessageBus _bus = null!;
    private int _serializedBodyBytes;

    public string FrameworkName => "Wolverine";
    public string ScenarioLabel => "WolverineFx.RabbitMQ 6.67.0 + IMessageBus.InvokeAsync (TypeLoadMode.Dynamic)";
    public bool IsWolverine => true;
    public bool IsMassTransit => false;
    public int SerializedBodyBytes => _serializedBodyBytes;

    public async Task StartAsync(
        LoadOptions options,
        string rabbitMqUri,
        ComparisonTopologySpec topology,
        ComparisonTrackerRegistry registry,
        ConcurrencyProbe concurrencyProbe,
        CancellationToken cancellationToken)
    {
        var builder = ComparisonDriverSupport.CreateEmptyHostBuilder();
        builder.Services.AddSingleton(registry);
        builder.Services.AddSingleton(concurrencyProbe);
        builder.Services.DisableAllWolverineMessagePersistence();

        builder.UseWolverine(opts =>
        {
            opts.CodeGeneration.TypeLoadMode = TypeLoadMode.Dynamic;
            opts.Discovery.DisableConventionalDiscovery();
            opts.Discovery
                .IncludeType<ComparisonWolverineOrderPlacedHandler>()
                .IncludeType<ComparisonWolverineReserveStockHandler>()
                .IncludeType<ComparisonWolverineStockReservedHandler>();
            opts.Policies.DisableConventionalLocalRouting();

            opts.UseRabbitMq(new Uri(rabbitMqUri))
                .DisableDeadLetterQueueing()
                .DisableSystemRequestReplyQueueDeclaration()
                .ConfigureChannelCreation(ch =>
                {
                    ch.PublisherConfirmationsEnabled = true;
                    ch.PublisherConfirmationTrackingEnabled = true;
                    ch.ConsumerDispatchConcurrency = (ushort)Math.Clamp(options.ConsumerConcurrency, 1, ushort.MaxValue);
                });

            opts.ListenToRabbitQueue(topology.Queue1Name)
                .ExternallyOwned()
                .DisableDeadLetterQueueing()
                .BufferedInMemory()
                .PreFetchCount((ushort)Math.Clamp(options.Prefetch, 1, ushort.MaxValue))
                .ConsumerDispatchConcurrency((ushort)Math.Clamp(options.ConsumerConcurrency, 1, ushort.MaxValue))
                .MaximumParallelMessages(options.ConsumerConcurrency)
                .TelemetryEnabled(false);

            opts.ListenToRabbitQueue(topology.Queue2Name!)
                .ExternallyOwned()
                .DisableDeadLetterQueueing()
                .BufferedInMemory()
                .PreFetchCount((ushort)Math.Clamp(options.Prefetch, 1, ushort.MaxValue))
                .ConsumerDispatchConcurrency((ushort)Math.Clamp(options.ConsumerConcurrency, 1, ushort.MaxValue))
                .MaximumParallelMessages(options.ConsumerConcurrency)
                .TelemetryEnabled(false);

            opts.PublishMessage<ComparisonOrderPlaced>()
                .ToRabbitExchange(topology.Exchange1Name, ex =>
                {
                    ex.ExchangeType = ExchangeType.Fanout;
                    ex.IsDurable = true;
                    ex.AutoDelete = false;
                })
                .ExternallyOwned()
                .UseInterop((_, mapper) => mapper.MapOutgoingProperty(
                    e => e.WasPersistedInOutbox,
                    (_, props) => props.DeliveryMode = DeliveryModes.Persistent))
                .SendInline()
                .TelemetryEnabled(false);

            opts.PublishMessage<ComparisonStockReserved>()
                .ToRabbitExchange(topology.Exchange2Name!, ex =>
                {
                    ex.ExchangeType = ExchangeType.Fanout;
                    ex.IsDurable = true;
                    ex.AutoDelete = false;
                })
                .ExternallyOwned()
                .UseInterop((_, mapper) => mapper.MapOutgoingProperty(
                    e => e.WasPersistedInOutbox,
                    (_, props) => props.DeliveryMode = DeliveryModes.Persistent))
                .SendInline()
                .TelemetryEnabled(false);

            opts.Policies.OnAnyException().Discard();
            opts.Policies.LogMessageStarting(LogLevel.None);
            opts.Policies.MessageSuccessLogLevel(LogLevel.None);
            opts.Policies.MessageExecutionLogLevel(LogLevel.None);
            opts.Policies.MessageFailureLogLevel(LogLevel.None);
            opts.Durability.DurabilityAgentEnabled = false;
            opts.Heartbeat.Enabled = false;
        });

        ComparisonDriverSupport.ConfigureNullLoggingAndNoHealthChecks(builder.Services);

        _host = builder.Build();
        await _host.StartAsync(cancellationToken).ConfigureAwait(false);
        ComparisonDriverSupport.AssertNullLoggingAndNoHealthChecks(_host.Services, nameof(WolverineC2Driver));
        WolverineFairnessAssertions.AssertRabbitMqFairness(
            _host,
            [topology.Queue1Name, topology.Queue2Name!],
            options.ConsumerConcurrency,
            nameof(WolverineC2Driver));

        _bus = _host.Services.GetRequiredService<IMessageBus>();

        var sampleRunId = $"m-{Guid.NewGuid():N}";
        var pad = ComparisonPayloadHelper.CreateC2Padding(options.PayloadBytes, sampleRunId);
        _serializedBodyBytes = ComparisonPayloadHelper.MeasureC2SerializedBytes(sampleRunId, pad);
    }

    public Task PublishAsync(string runId, long seq, string padding, CancellationToken cancellationToken)
    {
        _ = cancellationToken;
        return _bus.PublishAsync(new ComparisonOrderPlaced(
            runId,
            seq,
            Stopwatch.GetTimestamp(),
            ComparisonWorkflowConstants.ExpectedOrderId,
            ComparisonWorkflowConstants.ExpectedQuantity,
            padding)).AsTask();
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        _ = cancellationToken;
        await ComparisonDriverSupport.StopAndDisposeHostQuietlyAsync(_host).ConfigureAwait(false);
        _host = null;
    }

    public ValueTask DisposeAsync() => new(StopAsync(CancellationToken.None));
}
