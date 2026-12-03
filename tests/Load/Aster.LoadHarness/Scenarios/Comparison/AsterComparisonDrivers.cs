using System.Diagnostics;
using System.Reflection;
using Aster.Mediator;
using Aster.Messaging;
using Aster.Messaging.Transport.RabbitMQ;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Wolverine.Attributes;

namespace Aster.LoadHarness.Scenarios.Comparison;

// =============================================================================
// ASTER C1 & C2 Consumers & Mediator Handler ([WolverineIgnore] per R30-4)
// =============================================================================

[WolverineIgnore]
public sealed class ComparisonAsterC1Consumer(
    ComparisonTrackerRegistry registry,
    ConcurrencyProbe concurrencyProbe)
    : IConsumer<ComparisonAsterMessage>
{
    public Task Consume(ConsumeContext<ComparisonAsterMessage> context)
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
public sealed class ComparisonAsterOrderPlacedConsumer(
    IMediator mediator,
    ComparisonTrackerRegistry registry,
    ConcurrencyProbe concurrencyProbe)
    : IConsumer<ComparisonAsterOrderPlaced>
{
    public async Task Consume(ConsumeContext<ComparisonAsterOrderPlaced> context)
    {
        concurrencyProbe.Enter();
        try
        {
            var msg = context.Message;
            registry.RecordC2Step1(msg.RunId, msg.Seq, msg.OrderId, msg.Quantity);

            var reservation = await mediator.Send(
                new ComparisonAsterReserveStock(msg.Seq, msg.OrderId, msg.Quantity),
                context.CancellationToken).ConfigureAwait(false);

            registry.RecordC2Step2(msg.RunId, msg.Seq, msg.OrderId, msg.Quantity);

            if (!reservation.Ok || reservation.Qty != msg.Quantity)
            {
                registry.RecordC2Step3(msg.RunId, msg.Seq, msg.SentTimestamp, msg.OrderId, reservation.Qty, reservationOk: false);
                return;
            }

            await context.PublishEndpoint.Publish(
                new ComparisonAsterStockReserved(
                    msg.RunId,
                    msg.Seq,
                    msg.SentTimestamp,
                    msg.OrderId,
                    reservation.Qty,
                    msg.Padding),
                options: null,
                context.CancellationToken).ConfigureAwait(false);
        }
        finally
        {
            concurrencyProbe.Exit();
        }
    }
}

[WolverineIgnore]
public sealed class ComparisonAsterReserveStockHandler
    : IRequestHandler<ComparisonAsterReserveStock, ComparisonStockReservation>
{
    public Task<ComparisonStockReservation> Handle(ComparisonAsterReserveStock request, CancellationToken ct)
    {
        _ = ct;
        return Task.FromResult(new ComparisonStockReservation(Ok: true, Qty: request.Quantity));
    }
}

[WolverineIgnore]
public sealed class ComparisonAsterStockReservedConsumer(
    ComparisonTrackerRegistry registry,
    ConcurrencyProbe concurrencyProbe)
    : IConsumer<ComparisonAsterStockReserved>
{
    public Task Consume(ConsumeContext<ComparisonAsterStockReserved> context)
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
// ASTER C1 & C2 Drivers
// =============================================================================

public sealed class AsterC1Driver : IComparisonDriver
{
    private IHost? _host;
    private IServiceScope? _scope;
    private IPublishEndpoint _publishEndpoint = null!;
    private int _serializedBodyBytes;

    public string FrameworkName => "ASTER";
    public string ScenarioLabel => "ASTER RabbitMqTransport";
    public bool IsWolverine => false;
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
        builder.Services.AddAsterMessaging(m =>
        {
            m.Telemetry.Enabled = false;
            m.DefaultRetry.MaxAttempts = 1;
            m.DefaultRedelivery.Intervals.Clear();
            m.AddTransport<RabbitMqTransport>("rmq", t =>
            {
                t.ConnectionString(rabbitMqUri);
                t.PublisherConfirms = true;
                t.SeparateConsumerConnection = options.RabbitSeparateConnections ?? true;
                if (options.RabbitPublisherChannels is { } pubChannels)
                {
                    t.PublisherChannelCount = pubChannels;
                }
            });
            m.AddConsumer<ComparisonAsterC1Consumer>();
            m.ConfigureEndpoint<ComparisonAsterC1Consumer>(e =>
            {
                e.Name = topology.Queue1Name;
                e.Transport = "rmq";
                e.PrefetchCount = options.Prefetch;
                e.ConcurrentMessageLimit = options.ConsumerConcurrency;
            });
        });

        ComparisonDriverSupport.ConfigureNullLoggingAndNoHealthChecks(builder.Services);

        _host = builder.Build();
        await _host.StartAsync(cancellationToken).ConfigureAwait(false);
        ComparisonDriverSupport.AssertNullLoggingAndNoHealthChecks(_host.Services, nameof(AsterC1Driver));

        _scope = _host.Services.CreateScope();
        _publishEndpoint = _scope.ServiceProvider.GetRequiredService<IPublishEndpoint>();

        var sampleRunId = $"m-{Guid.NewGuid():N}";
        var pad = ComparisonPayloadHelper.CreateC1Padding(options.PayloadBytes, sampleRunId);
        var serializer = _host.Services.GetRequiredService<IMessageSerializer>();
        _serializedBodyBytes = serializer.Serialize(
            new ComparisonAsterMessage(sampleRunId, 0L, 1_000_000_000_000L, pad),
            typeof(ComparisonAsterMessage)).Length;
    }

    public Task PublishAsync(string runId, long seq, string padding, CancellationToken cancellationToken) =>
        _publishEndpoint.Publish(
            new ComparisonAsterMessage(runId, seq, Stopwatch.GetTimestamp(), padding),
            options: null,
            cancellationToken);

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        _ = cancellationToken;
        if (_scope is IAsyncDisposable asyncScope)
        {
            await asyncScope.DisposeAsync().ConfigureAwait(false);
        }
        else
        {
            _scope?.Dispose();
        }

        _scope = null;
        await ComparisonDriverSupport.StopAndDisposeHostQuietlyAsync(_host).ConfigureAwait(false);
        _host = null;
    }

    public ValueTask DisposeAsync() => new(StopAsync(CancellationToken.None));
}

public sealed class AsterC2Driver : IComparisonDriver
{
    private IHost? _host;
    private IServiceScope? _scope;
    private IPublishEndpoint _publishEndpoint = null!;
    private int _serializedBodyBytes;

    public string FrameworkName => "ASTER";
    public string ScenarioLabel => "ASTER RabbitMqTransport + Aster.Mediator";
    public bool IsWolverine => false;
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
        if (typeof(AsterC2Driver).Assembly.GetCustomAttribute<AsterGeneratedMediatorModuleAttribute>() is null)
        {
            throw new InvalidOperationException(
                "Aster.Mediator.SourceGenerator did not emit AsterGeneratedMediatorModuleAttribute on Aster.LoadHarness.");
        }

        var builder = ComparisonDriverSupport.CreateEmptyHostBuilder();
        builder.Services.AddSingleton(registry);
        builder.Services.AddSingleton(concurrencyProbe);

        AsterMediatorOptions? capturedOptions = null;
        builder.Services.AddAsterMediator(o =>
        {
            capturedOptions = o;
            o.UseGeneratedRegistrations = true;
            o.MediatorLifetime = ServiceLifetime.Scoped;
            o.HandlerLifetime = ServiceLifetime.Transient;
            o.RegisterServicesFromAssemblyContaining<ComparisonAsterReserveStockHandler>();
        });

        var genCount = (int)(typeof(AsterMediatorOptions)
            .GetProperty("GeneratedModuleUseCount", BindingFlags.Instance | BindingFlags.NonPublic)?
            .GetValue(capturedOptions) ?? 0);
        var scanCount = (int)(typeof(AsterMediatorOptions)
            .GetProperty("ReflectionScanCount", BindingFlags.Instance | BindingFlags.NonPublic)?
            .GetValue(capturedOptions) ?? -1);
        if (genCount != 1 || scanCount != 0)
        {
            throw new InvalidOperationException(
                $"{nameof(AsterC2Driver)}: expected generated mediator module registration (generated={genCount}, reflection={scanCount}).");
        }

        builder.Services.AddAsterMessaging(m =>
        {
            m.Telemetry.Enabled = false;
            m.DefaultRetry.MaxAttempts = 1;
            m.DefaultRedelivery.Intervals.Clear();
            m.AddTransport<RabbitMqTransport>("rmq", t =>
            {
                t.ConnectionString(rabbitMqUri);
                t.PublisherConfirms = true;
                t.SeparateConsumerConnection = options.RabbitSeparateConnections ?? true;
                if (options.RabbitPublisherChannels is { } pubChannels)
                {
                    t.PublisherChannelCount = pubChannels;
                }
            });
            m.AddConsumer<ComparisonAsterOrderPlacedConsumer>();
            m.AddConsumer<ComparisonAsterStockReservedConsumer>();
            m.ConfigureEndpoint<ComparisonAsterOrderPlacedConsumer>(e =>
            {
                e.Name = topology.Queue1Name;
                e.Transport = "rmq";
                e.PrefetchCount = options.Prefetch;
                e.ConcurrentMessageLimit = options.ConsumerConcurrency;
            });
            m.ConfigureEndpoint<ComparisonAsterStockReservedConsumer>(e =>
            {
                e.Name = topology.Queue2Name!;
                e.Transport = "rmq";
                e.PrefetchCount = options.Prefetch;
                e.ConcurrentMessageLimit = options.ConsumerConcurrency;
            });
        });

        ComparisonDriverSupport.ConfigureNullLoggingAndNoHealthChecks(builder.Services);

        _host = builder.Build();
        await _host.StartAsync(cancellationToken).ConfigureAwait(false);
        ComparisonDriverSupport.AssertNullLoggingAndNoHealthChecks(_host.Services, nameof(AsterC2Driver));

        _scope = _host.Services.CreateScope();
        _publishEndpoint = _scope.ServiceProvider.GetRequiredService<IPublishEndpoint>();

        var sampleRunId = $"m-{Guid.NewGuid():N}";
        var pad = ComparisonPayloadHelper.CreateC2Padding(options.PayloadBytes, sampleRunId);
        var serializer = _host.Services.GetRequiredService<IMessageSerializer>();
        _serializedBodyBytes = serializer.Serialize(
            new ComparisonAsterOrderPlaced(
                sampleRunId,
                0L,
                1_000_000_000_000L,
                ComparisonWorkflowConstants.ExpectedOrderId,
                ComparisonWorkflowConstants.ExpectedQuantity,
                pad),
            typeof(ComparisonAsterOrderPlaced)).Length;
    }

    public Task PublishAsync(string runId, long seq, string padding, CancellationToken cancellationToken) =>
        _publishEndpoint.Publish(
            new ComparisonAsterOrderPlaced(
                runId,
                seq,
                Stopwatch.GetTimestamp(),
                ComparisonWorkflowConstants.ExpectedOrderId,
                ComparisonWorkflowConstants.ExpectedQuantity,
                padding),
            options: null,
            cancellationToken);

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        _ = cancellationToken;
        if (_scope is IAsyncDisposable asyncScope)
        {
            await asyncScope.DisposeAsync().ConfigureAwait(false);
        }
        else
        {
            _scope?.Dispose();
        }

        _scope = null;
        await ComparisonDriverSupport.StopAndDisposeHostQuietlyAsync(_host).ConfigureAwait(false);
        _host = null;
    }

    public ValueTask DisposeAsync() => new(StopAsync(CancellationToken.None));
}
