using System.Diagnostics;
using MassTransit;
using MassTransit.Mediator;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Wolverine.Attributes;

namespace Aster.LoadHarness.Scenarios.Comparison;

// =============================================================================
// MassTransit C1 & C2 Consumers ([WolverineIgnore] per R30-4)
// =============================================================================

[WolverineIgnore]
public sealed class ComparisonMassTransitC1Consumer(
    ComparisonTrackerRegistry registry,
    ConcurrencyProbe concurrencyProbe)
    : IConsumer<ComparisonMessage>
{
    public Task Consume(ConsumeContext<ComparisonMessage> context)
    {
        concurrencyProbe.Enter();
        try
        {
            var msg = context.Message;
            registry.RecordC1Delivery(msg.RunId, msg.Seq, msg.SentTimestamp);
            return Task.CompletedTask;
        }
        finally
        {
            concurrencyProbe.Exit();
        }
    }
}

[WolverineIgnore]
public sealed class ComparisonMassTransitOrderPlacedConsumer(
    IScopedMediator scopedMediator,
    ComparisonTrackerRegistry registry,
    ConcurrencyProbe concurrencyProbe)
    : IConsumer<ComparisonOrderPlaced>
{
    public async Task Consume(ConsumeContext<ComparisonOrderPlaced> context)
    {
        concurrencyProbe.Enter();
        try
        {
            var msg = context.Message;
            registry.RecordC2Step1(msg.RunId, msg.Seq, msg.OrderId, msg.Quantity);

            var client = scopedMediator.CreateRequestClient<ComparisonMassTransitReserveStock>();
            var response = await client.GetResponse<ComparisonStockReservation>(
                new ComparisonMassTransitReserveStock(msg.Seq, msg.OrderId, msg.Quantity),
                context.CancellationToken).ConfigureAwait(false);

            registry.RecordC2Step2(msg.RunId, msg.Seq, msg.OrderId, msg.Quantity);

            if (!response.Message.Ok || response.Message.Qty != msg.Quantity)
            {
                registry.RecordC2Step3(msg.RunId, msg.Seq, msg.SentTimestamp, msg.OrderId, response.Message.Qty, reservationOk: false);
                return;
            }

            await context.Publish(
                new ComparisonStockReserved(
                    msg.RunId,
                    msg.Seq,
                    msg.SentTimestamp,
                    msg.OrderId,
                    response.Message.Qty,
                    msg.Padding),
                context.CancellationToken).ConfigureAwait(false);
        }
        finally
        {
            concurrencyProbe.Exit();
        }
    }
}

[WolverineIgnore]
public sealed class ComparisonMassTransitReserveStockConsumer
    : IConsumer<ComparisonMassTransitReserveStock>
{
    public Task Consume(ConsumeContext<ComparisonMassTransitReserveStock> context)
    {
        var msg = context.Message;
        return context.RespondAsync(new ComparisonStockReservation(Ok: true, Qty: msg.Quantity));
    }
}

[WolverineIgnore]
public sealed class ComparisonMassTransitStockReservedConsumer(
    ComparisonTrackerRegistry registry,
    ConcurrencyProbe concurrencyProbe)
    : IConsumer<ComparisonStockReserved>
{
    public Task Consume(ConsumeContext<ComparisonStockReserved> context)
    {
        concurrencyProbe.EnterSecondary();
        try
        {
            var msg = context.Message;
            registry.RecordC2Step3(msg.RunId, msg.Seq, msg.SentTimestamp, msg.OrderId, msg.Qty, reservationOk: true);
            return Task.CompletedTask;
        }
        finally
        {
            concurrencyProbe.ExitSecondary();
        }
    }
}

// =============================================================================
// MassTransit C1 & C2 Drivers
// =============================================================================

public sealed class MassTransitC1Driver : IComparisonDriver
{
    private IHost? _host;
    private IBus _bus = null!;
    private int _serializedBodyBytes;

    public string FrameworkName => "MassTransit";
    public string ScenarioLabel => "MassTransit.RabbitMQ 8.5.12";
    public bool IsWolverine => false;
    public bool IsMassTransit => true;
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
        builder.Services.AddMassTransit(x =>
        {
            x.AddConsumer<ComparisonMassTransitC1Consumer>();
            x.UsingRabbitMq((ctx, cfg) =>
            {
                cfg.Host(new Uri(rabbitMqUri), h =>
                {
                    h.PublisherConfirmation = true;
                    h.ConnectionName("mt-compare-c1");
                });

                cfg.Message<ComparisonMessage>(m => m.SetEntityName(topology.Exchange1Name));
                cfg.Publish<ComparisonMessage>(p =>
                {
                    p.ExchangeType = RabbitMQ.Client.ExchangeType.Fanout;
                    p.Durable = true;
                    p.AutoDelete = false;
                });

                cfg.ReceiveEndpoint(topology.Queue1Name, e =>
                {
                    e.ConfigureConsumeTopology = false;
                    e.DiscardSkippedMessages();
                    e.UseMessageRetry(r => r.None());
                    e.PrefetchCount = options.Prefetch;
                    e.ConcurrentMessageLimit = options.ConsumerConcurrency;
                    e.SetQuorumQueue();
                    foreach (var kvp in ComparisonRabbitMqTopology.BuildQuorumQueueArguments(topology.Queue1Name))
                    {
                        if (!string.Equals(kvp.Key, "x-queue-type", StringComparison.Ordinal) && kvp.Value is not null)
                        {
                            e.SetQueueArgument(kvp.Key, kvp.Value);
                        }
                    }

                    e.ConfigureConsumer<ComparisonMassTransitC1Consumer>(ctx);
                });
            });
        });

        ComparisonDriverSupport.ConfigureNullLoggingAndNoHealthChecks(builder.Services);

        _host = builder.Build();
        await _host.StartAsync(cancellationToken).ConfigureAwait(false);
        ComparisonDriverSupport.AssertNullLoggingAndNoHealthChecks(_host.Services, nameof(MassTransitC1Driver));

        _bus = _host.Services.GetRequiredService<IBus>();

        var sampleRunId = $"m-{Guid.NewGuid():N}";
        var pad = ComparisonPayloadHelper.CreateC1Padding(options.PayloadBytes, sampleRunId);
        _serializedBodyBytes = ComparisonPayloadHelper.MeasureC1SerializedBytes(sampleRunId, pad);
    }

    public Task PublishAsync(string runId, long seq, string padding, CancellationToken cancellationToken) =>
        _bus.Publish(
            new ComparisonMessage(runId, seq, Stopwatch.GetTimestamp(), padding),
            cancellationToken);

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        _ = cancellationToken;
        await ComparisonDriverSupport.StopAndDisposeHostQuietlyAsync(_host).ConfigureAwait(false);
        _host = null;
    }

    public ValueTask DisposeAsync() => new(StopAsync(CancellationToken.None));
}

public sealed class MassTransitC2Driver : IComparisonDriver
{
    private IHost? _host;
    private IBus _bus = null!;
    private int _serializedBodyBytes;

    public string FrameworkName => "MassTransit";
    public string ScenarioLabel => "2 stack MassTransit (MassTransit.RabbitMQ + IScopedMediator)";
    public bool IsWolverine => false;
    public bool IsMassTransit => true;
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

        // Stack 1: MassTransit Mediator (IScopedMediator) for step 2 ReserveStock (ADR-030 R30-8).
        builder.Services.AddMediator(m =>
        {
            m.AddConsumer<ComparisonMassTransitReserveStockConsumer>();
        });

        // Stack 2: MassTransit RabbitMQ bus for steps 1 and 3 ("2 stack MassTransit").
        builder.Services.AddMassTransit(x =>
        {
            x.AddConsumer<ComparisonMassTransitOrderPlacedConsumer>();
            x.AddConsumer<ComparisonMassTransitStockReservedConsumer>();
            x.UsingRabbitMq((ctx, cfg) =>
            {
                cfg.Host(new Uri(rabbitMqUri), h =>
                {
                    h.PublisherConfirmation = true;
                    h.ConnectionName("mt-compare-c2");
                });

                cfg.Message<ComparisonOrderPlaced>(m => m.SetEntityName(topology.Exchange1Name));
                cfg.Publish<ComparisonOrderPlaced>(p =>
                {
                    p.ExchangeType = RabbitMQ.Client.ExchangeType.Fanout;
                    p.Durable = true;
                    p.AutoDelete = false;
                });

                cfg.Message<ComparisonStockReserved>(m => m.SetEntityName(topology.Exchange2Name!));
                cfg.Publish<ComparisonStockReserved>(p =>
                {
                    p.ExchangeType = RabbitMQ.Client.ExchangeType.Fanout;
                    p.Durable = true;
                    p.AutoDelete = false;
                });

                cfg.ReceiveEndpoint(topology.Queue1Name, e =>
                {
                    e.ConfigureConsumeTopology = false;
                    e.DiscardSkippedMessages();
                    e.UseMessageRetry(r => r.None());
                    e.PrefetchCount = options.Prefetch;
                    e.ConcurrentMessageLimit = options.ConsumerConcurrency;
                    e.SetQuorumQueue();
                    foreach (var kvp in ComparisonRabbitMqTopology.BuildQuorumQueueArguments(topology.Queue1Name))
                    {
                        if (!string.Equals(kvp.Key, "x-queue-type", StringComparison.Ordinal) && kvp.Value is not null)
                        {
                            e.SetQueueArgument(kvp.Key, kvp.Value);
                        }
                    }

                    e.ConfigureConsumer<ComparisonMassTransitOrderPlacedConsumer>(ctx);
                });

                cfg.ReceiveEndpoint(topology.Queue2Name!, e =>
                {
                    e.ConfigureConsumeTopology = false;
                    e.DiscardSkippedMessages();
                    e.UseMessageRetry(r => r.None());
                    e.PrefetchCount = options.Prefetch;
                    e.ConcurrentMessageLimit = options.ConsumerConcurrency;
                    e.SetQuorumQueue();
                    foreach (var kvp in ComparisonRabbitMqTopology.BuildQuorumQueueArguments(topology.Queue2Name!))
                    {
                        if (!string.Equals(kvp.Key, "x-queue-type", StringComparison.Ordinal) && kvp.Value is not null)
                        {
                            e.SetQueueArgument(kvp.Key, kvp.Value);
                        }
                    }

                    e.ConfigureConsumer<ComparisonMassTransitStockReservedConsumer>(ctx);
                });
            });
        });

        ComparisonDriverSupport.ConfigureNullLoggingAndNoHealthChecks(builder.Services);

        _host = builder.Build();
        await _host.StartAsync(cancellationToken).ConfigureAwait(false);
        ComparisonDriverSupport.AssertNullLoggingAndNoHealthChecks(_host.Services, nameof(MassTransitC2Driver));

        _bus = _host.Services.GetRequiredService<IBus>();

        var sampleRunId = $"m-{Guid.NewGuid():N}";
        var pad = ComparisonPayloadHelper.CreateC2Padding(options.PayloadBytes, sampleRunId);
        _serializedBodyBytes = ComparisonPayloadHelper.MeasureC2SerializedBytes(sampleRunId, pad);
    }

    public Task PublishAsync(string runId, long seq, string padding, CancellationToken cancellationToken) =>
        _bus.Publish(
            new ComparisonOrderPlaced(
                runId,
                seq,
                Stopwatch.GetTimestamp(),
                ComparisonWorkflowConstants.ExpectedOrderId,
                ComparisonWorkflowConstants.ExpectedQuantity,
                padding),
            cancellationToken);

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        _ = cancellationToken;
        await ComparisonDriverSupport.StopAndDisposeHostQuietlyAsync(_host).ConfigureAwait(false);
        _host = null;
    }

    public ValueTask DisposeAsync() => new(StopAsync(CancellationToken.None));
}
