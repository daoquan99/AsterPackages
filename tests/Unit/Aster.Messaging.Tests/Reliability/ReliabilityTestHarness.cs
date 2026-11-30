using System.Collections.Concurrent;
using Aster.Messaging.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;

namespace Aster.Messaging.Tests.Reliability;

[AsterMessage("tests.mutable-order", 1)]
public sealed class MutableOrder
{
    public string? Value { get; set; }
}

internal enum DeliveryDisposition
{
    Acked,
    DeadLettered,
    Abandoned,
    Crashed,
}

internal sealed record DeliveryOutcome(DeliveryDisposition Disposition, string? Reason, Exception? Exception);

/// <summary>
/// Deterministic in-test transport (tech-design-p6-p9 W1: runtime tests use a fake transport, InMemory is owned by W2).
/// Deliveries are invoked directly on the caller's flow; the outcome mirrors the Phase 3 ack contract
/// (return = ack, <see cref="MessageRejectedException"/> = dead-letter "rejected", OCE on stop = abandon, other = dead-letter "consumer-faulted").
/// </summary>
internal class PlainScriptedTransport : IMessageTransport
{
    private readonly ConcurrentDictionary<string, TransportMessageHandler> _handlers = new(StringComparer.Ordinal);
    private readonly CancellationTokenSource _stopCts = new();

    public PlainScriptedTransport()
    {
        Publisher = new ScriptedPublisher(this);
        Provisioner = new ScriptedProvisioner(this);
    }

    public TransportCapabilities MutableCapabilities { get; set; } = new()
    {
        PublisherConfirms = true,
        NativeDeadLettering = true,
        ConcurrentConsumers = true,
        DelayedRedelivery = true,
        MessagingSystem = "aster_test",
    };

    public ITransportCapabilities Capabilities => MutableCapabilities;

    public ITransportPublisher Publisher { get; }

    public IEndpointProvisioner Provisioner { get; }

    public string TransportName { get; private set; } = string.Empty;

    public ConcurrentQueue<EndpointDefinition> Provisioned { get; } = new();

    public ConcurrentQueue<MessageEnvelope> Published { get; } = new();

    public ConcurrentQueue<(string Destination, MessageEnvelope Envelope)> Sent { get; } = new();

    public CancellationToken StopToken => _stopCts.Token;

    public Task Start(string transportName, CancellationToken cancellationToken = default)
    {
        TransportName = transportName;
        return Task.CompletedTask;
    }

    public Task Stop(CancellationToken cancellationToken = default)
    {
        CancelInFlight();
        return Task.CompletedTask;
    }

    public void CancelInFlight()
    {
        try
        {
            _stopCts.Cancel();
        }
        catch (ObjectDisposedException)
        {
        }
    }

    public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler)
    {
        _handlers[endpoint.Name] = handler;
        return new ScriptedConsumer(endpoint);
    }

    public ValueTask DisposeAsync()
    {
        _stopCts.Dispose();
        return ValueTask.CompletedTask;
    }

    public Task<DeliveryOutcome> Deliver(string endpoint, MessageEnvelope envelope, int deliveryCount = 1, int redeliveryCount = 0) =>
        Deliver(new TransportMessage(envelope, TransportName, endpoint, deliveryCount, redeliveryCount));

    public Task<DeliveryOutcome> Deliver(TransportMessage message) =>
        DeliverCore(message).WaitAsync(TestAsync.SafetyTimeout);

    private async Task<DeliveryOutcome> DeliverCore(TransportMessage message)
    {
        var handler = _handlers[message.EndpointName];
        var token = _stopCts.Token;
        try
        {
            await handler(message, token).ConfigureAwait(false);
            return new DeliveryOutcome(DeliveryDisposition.Acked, null, null);
        }
        catch (OperationCanceledException ex) when (token.IsCancellationRequested)
        {
            return new DeliveryOutcome(DeliveryDisposition.Abandoned, null, ex);
        }
        catch (SimulatedCrashException ex)
        {
            return new DeliveryOutcome(DeliveryDisposition.Crashed, null, ex);
        }
        catch (MessageRejectedException ex)
        {
            return new DeliveryOutcome(DeliveryDisposition.DeadLettered, "rejected", ex);
        }
        catch (Exception ex)
        {
            return new DeliveryOutcome(DeliveryDisposition.DeadLettered, "consumer-faulted", ex);
        }
    }

    private sealed class ScriptedPublisher(PlainScriptedTransport owner) : ITransportPublisher
    {
        public Task<TransportPublishResult> Publish(MessageEnvelope envelope, CancellationToken cancellationToken = default)
        {
            owner.Published.Enqueue(envelope);
            return Task.FromResult(new TransportPublishResult(true, true));
        }

        public Task<TransportPublishResult> Send(MessageEnvelope envelope, string destination, CancellationToken cancellationToken = default)
        {
            owner.Sent.Enqueue((destination, envelope));
            return Task.FromResult(new TransportPublishResult(true, true));
        }
    }

    private sealed class ScriptedProvisioner(PlainScriptedTransport owner) : IEndpointProvisioner
    {
        public Task Provision(EndpointDefinition endpoint, CancellationToken cancellationToken = default)
        {
            owner.Provisioned.Enqueue(endpoint);
            return Task.CompletedTask;
        }
    }

    private sealed class ScriptedConsumer(EndpointDefinition endpoint) : ITransportConsumer
    {
        public EndpointDefinition Endpoint => endpoint;

        public Task Start(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task Stop(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }
}

/// <summary>
/// Scripted transport implementing redelivery scheduling, dead-letter administration, and a health probe.
/// </summary>
internal sealed class ScriptedTransport : PlainScriptedTransport, ITransportRedeliveryScheduler, IDeadLetterQueueAdmin, ITransportHealthProbe
{
    public ConcurrentQueue<(TransportMessage Message, TimeSpan Delay, int RedeliveryCount)> Scheduled { get; } = new();

    public Func<TransportMessage, TimeSpan, int, CancellationToken, Task>? ScheduleBehavior { get; set; }

    public Func<string, int, CancellationToken, Task<IReadOnlyList<DeadLetterMessageInfo>>>? InspectBehavior { get; set; }

    public Func<string, int, CancellationToken, Task<int>>? RequeueBehavior { get; set; }

    public ConcurrentQueue<(string Operation, string Endpoint, int Max)> AdminCalls { get; } = new();

    public Func<TransportHealth> HealthBehavior { get; set; } = static () => new TransportHealth(TransportHealthStatus.Healthy, "connected");

    public async Task ScheduleRedelivery(TransportMessage message, TimeSpan delay, int redeliveryCount, CancellationToken cancellationToken = default)
    {
        if (ScheduleBehavior is { } behavior)
        {
            await behavior(message, delay, redeliveryCount, cancellationToken).ConfigureAwait(false);
        }

        Scheduled.Enqueue((message, delay, redeliveryCount));
    }

    public Task<IReadOnlyList<DeadLetterMessageInfo>> Inspect(string endpointName, int maxMessages, CancellationToken cancellationToken = default)
    {
        AdminCalls.Enqueue(("inspect", endpointName, maxMessages));
        return InspectBehavior?.Invoke(endpointName, maxMessages, cancellationToken)
            ?? Task.FromResult<IReadOnlyList<DeadLetterMessageInfo>>([]);
    }

    public Task<int> Requeue(string endpointName, int maxMessages, CancellationToken cancellationToken = default)
    {
        AdminCalls.Enqueue(("requeue", endpointName, maxMessages));
        return RequeueBehavior?.Invoke(endpointName, maxMessages, cancellationToken) ?? Task.FromResult(0);
    }

    public TransportHealth GetHealth() => HealthBehavior();
}

/// <summary>
/// Records every immediate-retry timer arming reported through <c>MessagingRuntimeTestHooks.OnRetryDelayArmed</c>.
/// </summary>
internal sealed class ArmedSignal : IDisposable
{
    private readonly SemaphoreSlim _signal = new(0);

    public ConcurrentQueue<TimeSpan> Delays { get; } = new();

    public void Dispose() => _signal.Dispose();

    public void OnArmed(TimeSpan delay)
    {
        Delays.Enqueue(delay);
        _signal.Release();
    }

    public async Task WaitAsync()
    {
        if (!await _signal.WaitAsync(TestAsync.SafetyTimeout))
        {
            throw new TimeoutException("Retry delay was not armed within the safety timeout.");
        }
    }
}

internal sealed class RecordingDeadLetterObserver : IDeadLetterObserver
{
    public ConcurrentQueue<DeadLetterContext> Contexts { get; } = new();

    public Task OnDeadLettering(DeadLetterContext context, CancellationToken cancellationToken)
    {
        Contexts.Enqueue(context);
        return Task.CompletedTask;
    }
}

/// <summary>
/// Shared state for scripted consumers: per-attempt behavior and recorded observations.
/// </summary>
internal sealed class AttemptScript
{
    public Func<ConsumeContext, int, Task>? Behavior { get; set; }

    public ConcurrentQueue<(DeliveryInfo Delivery, string MessageId, object Message, Guid ScopeId)> Calls { get; } = new();

    public int CallCount => Calls.Count;
}

internal sealed class ScopedMarker
{
    public Guid Id { get; } = Guid.NewGuid();
}

internal sealed class ScriptedOrderConsumer(AttemptScript script, ScopedMarker marker) : IConsumer<OrderCreated>, IConsumer<MutableOrder>
{
    public Task Consume(ConsumeContext<OrderCreated> context) => Run(context, context.Message);

    public Task Consume(ConsumeContext<MutableOrder> context) => Run(context, context.Message);

    private Task Run(ConsumeContext context, object message)
    {
        script.Calls.Enqueue((context.Delivery, context.Envelope.MessageId, message, marker.Id));
        return script.Behavior?.Invoke(context, script.CallCount) ?? Task.CompletedTask;
    }
}

internal sealed class ReliabilityFixture : IAsyncDisposable
{
    public const string Endpoint = "orders";

    private ReliabilityFixture(IHost host, Func<PlainScriptedTransport> transport, FakeTimeProvider time, AttemptScript script, ArmedSignal armed, CapturingLoggerProvider logs)
    {
        Host = host;
        _transport = transport;
        Time = time;
        Script = script;
        Armed = armed;
        Logs = logs;
    }

    public IHost Host { get; }

    private readonly Func<PlainScriptedTransport> _transport;

    public PlainScriptedTransport Transport => _transport();

    public ScriptedTransport Scripted => (ScriptedTransport)Transport;

    public FakeTimeProvider Time { get; }

    public AttemptScript Script { get; }

    public ArmedSignal Armed { get; }

    public CapturingLoggerProvider Logs { get; }

    public MessagingRuntime Runtime => Host.Services.GetRequiredService<MessagingRuntime>();

    public RecordingDeadLetterObserver Observer => Host.Services.GetRequiredService<RecordingDeadLetterObserver>();

    public static Task<ReliabilityFixture> StartAsync(
        Action<AsterMessagingBuilder>? configure = null,
        Action<EndpointConfigurator>? endpoint = null,
        bool plainTransport = false,
        Action<IServiceCollection>? services = null,
        bool start = true,
        Action<PlainScriptedTransport>? configureTransport = null,
        Func<FakeTimeProvider, TimeProvider>? wrapTime = null) =>
        StartCoreAsync(configure, endpoint, plainTransport, services, start, configureTransport, wrapTime);

    public MessageEnvelope Envelope(object message, MessageOptions? options = null) =>
        Host.Services.GetRequiredService<IMessageEnvelopeFactory>().Create(message, options);

    public Task<DeliveryOutcome> Deliver(object message, int deliveryCount = 1, int redeliveryCount = 0) =>
        Transport.Deliver(Endpoint, Envelope(message), deliveryCount, redeliveryCount);

    public IReadOnlyList<(LogLevel Level, EventId EventId, string Message)> LogsWithId(int eventId) =>
        Logs.Records.Where(r => r.EventId.Id == eventId).ToArray();

    public async ValueTask DisposeAsync()
    {
        try
        {
            await Host.StopAsync();
        }
        catch
        {
            // Best-effort test cleanup.
        }

        Host.Dispose();
        Armed.Dispose();
    }

    private static async Task<ReliabilityFixture> StartCoreAsync(
        Action<AsterMessagingBuilder>? configure,
        Action<EndpointConfigurator>? endpoint,
        bool plainTransport,
        Action<IServiceCollection>? services,
        bool start,
        Action<PlainScriptedTransport>? configureTransport,
        Func<FakeTimeProvider, TimeProvider>? wrapTime)
    {
        var time = new FakeTimeProvider(new DateTimeOffset(2026, 11, 30, 0, 0, 0, TimeSpan.Zero));
        var script = new AttemptScript();
        var armed = new ArmedSignal();
        var logs = new CapturingLoggerProvider();
        PlainScriptedTransport? transport = null;

        var host = HostFactory.CreateHost(
            messaging =>
            {
                if (plainTransport)
                {
                    messaging.AddTransport<PlainScriptedTransport>("scripted", t => { transport = t; configureTransport?.Invoke(t); });
                }
                else
                {
                    messaging.AddTransport<ScriptedTransport>("scripted", t => { transport = t; configureTransport?.Invoke(t); });
                }

                messaging.AddConsumer<ScriptedOrderConsumer>();
                messaging.ConfigureEndpoint<ScriptedOrderConsumer>(e =>
                {
                    e.Name = Endpoint;
                    endpoint?.Invoke(e);
                });
                messaging.AddDeadLetterObserver<RecordingDeadLetterObserver>();
                configure?.Invoke(messaging);
            },
            s =>
            {
                s.AddSingleton<TimeProvider>(wrapTime?.Invoke(time) ?? time);
                s.AddSingleton(script);
                s.AddScoped<ScopedMarker>();
                s.AddSingleton<ILoggerProvider>(logs);
                services?.Invoke(s);
            });

        host.Services.GetRequiredService<MessagingRuntime>().TestHooks = new MessagingRuntimeTestHooks
        {
            OnRetryDelayArmed = armed.OnArmed,
        };

        if (start)
        {
            await host.StartAsync();
        }

        return new ReliabilityFixture(host, () => transport!, time, script, armed, logs);
    }
}

/// <summary>
/// Decorates a <see cref="FakeTimeProvider"/> and records, synchronously, when timers with a given due time fire.
/// FakeTimeProvider runs due timer callbacks inline inside <see cref="FakeTimeProvider.Advance"/>, so the fired signal is a
/// deterministic oracle that needs no waiting.
/// </summary>
internal sealed class TimerRecordingTimeProvider(FakeTimeProvider inner, TimeSpan trackedDueTime) : TimeProvider
{
    private int _created;

    public TaskCompletionSource Created { get; } = TestAsync.NewTcs();

    public TaskCompletionSource Fired { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public int CreatedCount => Volatile.Read(ref _created);

    public override DateTimeOffset GetUtcNow() => inner.GetUtcNow();

    public override long GetTimestamp() => inner.GetTimestamp();

    public override long TimestampFrequency => inner.TimestampFrequency;

    public override TimeZoneInfo LocalTimeZone => inner.LocalTimeZone;

    public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
    {
        if (dueTime != trackedDueTime)
        {
            return inner.CreateTimer(callback, state, dueTime, period);
        }

        Interlocked.Increment(ref _created);
        var timer = inner.CreateTimer(
            s =>
            {
                Fired.TrySetResult();
                callback(s);
            },
            state,
            dueTime,
            period);
        Created.TrySetResult();
        return timer;
    }
}
