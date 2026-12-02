using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Diagnostics;
using System.Reflection;
using System.Runtime.CompilerServices;
using System.Runtime.ExceptionServices;
using Aster.Messaging.RequestReply;
using Aster.Messaging.Sagas;
using Aster.Messaging.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Aster.Messaging;

internal interface IConsumerInvoker
{
    ConsumeContext CreateContext(
        object message,
        MessageEnvelope envelope,
        IPublishEndpoint? publishEndpoint,
        ISendEndpointProvider? sendEndpointProvider,
        DeliveryInfo delivery,
        CancellationToken cancellationToken);

    Task InvokeAsync(object consumer, ConsumeContext context);
}

internal sealed class ConsumerInvoker<TConsumer, TMessage> : IConsumerInvoker
    where TConsumer : IConsumer<TMessage>
{
    public ConsumeContext CreateContext(
        object message,
        MessageEnvelope envelope,
        IPublishEndpoint? publishEndpoint,
        ISendEndpointProvider? sendEndpointProvider,
        DeliveryInfo delivery,
        CancellationToken cancellationToken) =>
        new DefaultConsumeContext<TMessage>(
            (TMessage)message,
            envelope,
            publishEndpoint,
            sendEndpointProvider,
            delivery,
            cancellationToken);

    public Task InvokeAsync(object consumer, ConsumeContext context) =>
        ((TConsumer)consumer).Consume((ConsumeContext<TMessage>)context);
}

internal sealed class DefaultConsumeContext<TMessage> : ConsumeContext<TMessage>, IRuntimeAttemptContext, IBufferedResponseContext
{
    private MessagingRuntime? _runtime;
    private TransportMessage? _transportMessage;
    private IServiceProvider? _services;
    private IPublishEndpoint? _publishEndpoint;
    private ISendEndpointProvider? _sendEndpointProvider;
    private AttemptResponseBuffer? _responseBuffer;

    public DefaultConsumeContext(
        TMessage message,
        MessageEnvelope envelope,
        IPublishEndpoint? publishEndpoint,
        ISendEndpointProvider? sendEndpointProvider,
        DeliveryInfo delivery,
        CancellationToken cancellationToken)
    {
        Message = message;
        Envelope = envelope;
        _publishEndpoint = publishEndpoint;
        _sendEndpointProvider = sendEndpointProvider;
        Delivery = delivery;
        CancellationToken = cancellationToken;
    }

    public override TMessage Message { get; }

    public override MessageEnvelope Envelope { get; }

    public override CancellationToken CancellationToken { get; }

    public override IPublishEndpoint PublishEndpoint =>
        _publishEndpoint ??= _runtime is not null && _transportMessage is not null
            ? _runtime.CreateContextualPublishEndpoint(_transportMessage.TransportName, Envelope, CancellationToken)
            : throw new InvalidOperationException("PublishEndpoint is not available outside an active runtime consume attempt.");

    public override ISendEndpointProvider SendEndpointProvider =>
        _sendEndpointProvider ??= _runtime is not null && _transportMessage is not null
            ? _runtime.CreateContextualSendEndpointProvider(_transportMessage.TransportName, Envelope, CancellationToken)
            : throw new InvalidOperationException("SendEndpointProvider is not available outside an active runtime consume attempt.");

    public override DeliveryInfo Delivery { get; }

    IServiceProvider IRuntimeAttemptContext.Services => _services!;

    string IRuntimeAttemptContext.TransportName => _transportMessage!.TransportName;

    string IRuntimeAttemptContext.EndpointName => _transportMessage!.EndpointName;

    MessagingRuntime IRuntimeAttemptContext.Runtime => _runtime!;

    AttemptResponseBuffer? IBufferedResponseContext.ResponseBuffer => Volatile.Read(ref _responseBuffer);

    void IRuntimeAttemptContext.InitializeAttempt(MessagingRuntime runtime, TransportMessage transportMessage, IServiceProvider services)
    {
        _runtime = runtime;
        _transportMessage = transportMessage;
        _services = services;
    }

    public override Task Respond<TResponse>(TResponse response, CancellationToken cancellationToken = default)
    {
        if (_runtime is null || _transportMessage is null)
        {
            return base.Respond(response, cancellationToken);
        }

        var prepared = _runtime.PrepareBufferedResponse(
            _transportMessage,
            Volatile.Read(ref _responseBuffer),
            response,
            cancellationToken);
        if (Interlocked.CompareExchange(ref _responseBuffer, prepared, null) is not null)
        {
            throw new InvalidOperationException("A response has already been prepared for this consume attempt.");
        }

        return Task.CompletedTask;
    }
}

internal readonly record struct BoundMessageContract(MessageContractId Id, Type ClrType, IConsumerInvoker Invoker);

internal sealed record EndpointBinding(
    EndpointDefinition Endpoint,
    Type ConsumerType,
    FrozenSet<MessageContractId> AllowedContracts,
    FrozenDictionary<MessageContractId, IConsumerInvoker> Invokers)
{
    private FrozenDictionary<MessageContractId, BoundMessageContract>? _boundContracts;
    private BoundMessageContract _singleContract;
    private bool _hasSingleContract;

    /// <summary>Effective immediate retry policy (defaults to a single attempt, i.e. retries disabled).</summary>
    public IRetryPolicy RetryPolicy { get; init; } = ReliabilityDefaults.NoRetry;

    /// <summary>Per-attempt timeout from the effective <see cref="RetryPolicyOptions"/>, or <see langword="null"/>.</summary>
    public TimeSpan? AttemptTimeout { get; init; }

    /// <summary>Effective delayed redelivery policy, or <see langword="null"/> when the endpoint has no redelivery intervals.</summary>
    public IRedeliveryPolicy? RedeliveryPolicy { get; init; }

    /// <summary>Indicates a saga endpoint was explicitly configured with a single retry attempt.</summary>
    public bool ExplicitSingleAttemptWarning { get; init; }

    internal bool HasImmediateRetries { get; private set; }

    internal void InitializeDispatchTable(MessageContractRegistry registry)
    {
        HasImmediateRetries = RetryPolicy is not ExponentialBackoffRetryPolicy { Options.MaxAttempts: 1 };
        var map = new Dictionary<MessageContractId, BoundMessageContract>(Invokers.Count);
        foreach (var kvp in Invokers)
        {
            if (AllowedContracts.Contains(kvp.Key) && registry.TryGetByName(kvp.Key.Name, kvp.Key.Version, out var contract))
            {
                map[kvp.Key] = new BoundMessageContract(kvp.Key, contract.ClrType, kvp.Value);
            }
        }

        _boundContracts = map.ToFrozenDictionary();
        if (map.Count == 1)
        {
            foreach (var single in map.Values)
            {
                _singleContract = single;
                _hasSingleContract = true;
            }
        }
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    internal bool TryResolveContract(string messageType, int schemaVersion, out BoundMessageContract resolved)
    {
        if (_hasSingleContract)
        {
            if (_singleContract.Id.Version == schemaVersion
                && string.Equals(_singleContract.Id.Name, messageType, StringComparison.Ordinal))
            {
                resolved = _singleContract;
                return true;
            }

            resolved = default;
            return false;
        }

        return _boundContracts!.TryGetValue(new MessageContractId(messageType, schemaVersion), out resolved);
    }
}

internal static class ReliabilityDefaults
{
    public static readonly IRetryPolicy NoRetry = new ExponentialBackoffRetryPolicy(new RetryPolicyOptions());
}

internal sealed record ConsumeMiddlewareRegistration(Type MiddlewareType, ConsumeMiddlewarePosition Position);

internal sealed class MessagingRuntimeConfiguration
{
    public MessagingRuntimeConfiguration(
        IReadOnlyList<TransportRegistration> transportRegistrations,
        MessagingTopology topology,
        MessageContractRegistry registry,
        IMessageSerializer serializer,
        int maxMessageBodyBytes,
        IReadOnlyList<EndpointBinding> endpointBindings,
        IReadOnlyList<Type> outerMiddlewareTypes,
        IReadOnlyList<Type> innermostMiddlewareTypes)
    {
        TransportRegistrations = transportRegistrations;
        Topology = topology;
        Registry = registry;
        Serializer = serializer;
        MaxMessageBodyBytes = maxMessageBodyBytes;
        EndpointBindings = endpointBindings;
        OuterMiddlewareTypes = outerMiddlewareTypes;
        InnermostMiddlewareTypes = innermostMiddlewareTypes;
    }

    public IReadOnlyList<TransportRegistration> TransportRegistrations { get; }

    public MessagingTopology Topology { get; }

    public MessageContractRegistry Registry { get; }

    public IMessageSerializer Serializer { get; }

    public int MaxMessageBodyBytes { get; }

    public IReadOnlyList<EndpointBinding> EndpointBindings { get; }

    public IReadOnlyList<Type> OuterMiddlewareTypes { get; }

    public IReadOnlyList<Type> InnermostMiddlewareTypes { get; }

    public IErrorClassifier ErrorClassifier { get; init; } = DefaultErrorClassifier.Instance;

    public IReadOnlyList<Type> DeadLetterObserverTypes { get; init; } = [];

    public bool RecordExceptionType { get; init; } = true;

    public TimeSpan MaxRetryBudget { get; init; } = TimeSpan.FromMinutes(15);

    public bool TelemetryEnabled { get; init; } = true;

    public IReadOnlyList<RequestClientRegistration> RequestClients { get; init; } = [];

    public IReadOnlyList<SagaRegistration> Sagas { get; init; } = [];
}

internal sealed partial class MessagingRuntime
    : IMessageBusProvider, ITransportEnvelopePublisher, ITransportEnvelopeBatchPublisher, IMessageEnvelopeFactory, IMessageBusState, IAsyncDisposable, IDisposable
{
    private enum RuntimeState
    {
        Created = 0,
        Starting = 1,
        Started = 2,
        Stopping = 3,
        Stopped = 4,
        Disposed = 5,
    }

    private readonly MessagingRuntimeConfiguration _config;
    private readonly IServiceProvider _serviceProvider;
    private readonly IServiceScopeFactory _scopeFactory;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger<MessagingRuntime> _logger;
    private readonly FrozenDictionary<string, string> _canonicalTransportNames;
    private readonly ConcurrentDictionary<Type, MessageContractId?> _attributeCache = new();
    private readonly TaskCompletionSource _startedGate = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly object _gate = new();

    private readonly Dictionary<string, IMessageTransport> _transports = new(StringComparer.OrdinalIgnoreCase);
    private readonly List<ITransportConsumer> _consumers = [];
    private readonly HashSet<ITransportConsumer> _stoppedConsumers = [];
    private readonly HashSet<IMessageTransport> _stoppedTransports = [];
    private readonly HashSet<IMessageTransport> _transportStoppingOrStopped = [];

    private static readonly IReadOnlyDictionary<string, string> EmptyHeaders = FrozenDictionary<string, string>.Empty;

    private RuntimeState _state = RuntimeState.Created;
    private int _stateInt;
    private string? _validatedContentType;
    private bool _hasValidatedContentType;
    private CancellationTokenSource? _startCts;
    private TaskCompletionSource? _startCompletedTcs;
    private Type[] _effectiveMiddlewareTypes = [];
    private IDeadLetterObserver[] _observers = [];
    private FrozenDictionary<string, IMessageTransport> _transportSnapshot = FrozenDictionary<string, IMessageTransport>.Empty;
    private FrozenDictionary<string, string?> _messagingSystems = FrozenDictionary<string, string?>.Empty;
    private readonly MessagingTelemetry _telemetry;
    private readonly RequestReplyCoordinator _requestReply;
    private readonly SagaMetrics _sagaMetrics;

    private const int MaxTransportRedeliveryCount = 1_000;
    private const string SimulatedCrashTypeName = "Aster.Messaging.Transport.SimulatedCrashException";
    private static readonly TimeSpan DeadLetterObserverTimeout = TimeSpan.FromSeconds(5);
    private static readonly Assembly TransportAbstractionsAssembly = typeof(ITransportCapabilities).Assembly;

    public MessagingRuntime(
        MessagingRuntimeConfiguration config,
        IServiceProvider serviceProvider,
        IServiceScopeFactory scopeFactory,
        ILogger<MessagingRuntime>? logger = null,
        TimeProvider? timeProvider = null)
    {
        _config = config;
        _serviceProvider = serviceProvider;
        _scopeFactory = scopeFactory;
        _logger = logger ?? NullLogger<MessagingRuntime>.Instance;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _canonicalTransportNames = config.TransportsMap();
        _telemetry = new MessagingTelemetry(config);
        _requestReply = new RequestReplyCoordinator(this, config, _timeProvider, _logger, _telemetry);
        _sagaMetrics = new SagaMetrics(_telemetry);
        foreach (var binding in config.EndpointBindings)
        {
            binding.InitializeDispatchTable(config.Registry);
        }
    }

    private void SetStateLocked(RuntimeState state)
    {
        _state = state;
        Volatile.Write(ref _stateInt, (int)state);
    }

    public bool IsStarted
    {
        get
        {
            lock (_gate)
            {
                return _state == RuntimeState.Started;
            }
        }
    }

    public Task WhenStarted(CancellationToken cancellationToken = default)
    {
        lock (_gate)
        {
            if (_state == RuntimeState.Started)
            {
                return Task.CompletedTask;
            }

            if (_state is RuntimeState.Stopping or RuntimeState.Stopped or RuntimeState.Disposed)
            {
                return Task.FromCanceled(
                    cancellationToken.IsCancellationRequested
                        ? cancellationToken
                        : new CancellationToken(canceled: true));
            }
        }

        return _startedGate.Task.WaitAsync(cancellationToken);
    }

    public ITransportCapabilities GetTransportCapabilities(string transportName)
    {
        var canonical = ResolveTransportName(transportName);

        lock (_gate)
        {
            if (_state != RuntimeState.Started || !_transports.TryGetValue(canonical, out var transport))
            {
                throw new InvalidOperationException($"Messaging bus is in state '{_state}' and transport capabilities are only available while started.");
            }

            return transport.Capabilities;
        }
    }

    public TransportHealth GetTransportHealth(string transportName)
    {
        var canonical = ResolveTransportName(transportName);

        IMessageTransport? transport;
        RuntimeState state;
        bool transportStopping;
        lock (_gate)
        {
            state = _state;
            _transports.TryGetValue(canonical, out transport);
            transportStopping = transport is not null && _transportStoppingOrStopped.Contains(transport);
        }

        if (state is RuntimeState.Stopping or RuntimeState.Stopped or RuntimeState.Disposed || transportStopping)
        {
            return new TransportHealth(TransportHealthStatus.Unhealthy, "transport-stopped");
        }

        if (state != RuntimeState.Started || transport is null)
        {
            return new TransportHealth(TransportHealthStatus.Unhealthy, "transport-not-started");
        }

        if (transport is not ITransportHealthProbe probe)
        {
            return new TransportHealth(TransportHealthStatus.Healthy, "healthy");
        }

        try
        {
            var health = probe.GetHealth();
            return Enum.IsDefined(health.Status) && !string.IsNullOrEmpty(health.Description)
                ? health
                : new TransportHealth(TransportHealthStatus.Unhealthy, "health-probe-invalid");
        }
        catch
        {
            return new TransportHealth(TransportHealthStatus.Unhealthy, "health-probe-failed");
        }
    }

    internal IMessagingTopology Topology => _config.Topology;

    internal MessagingTelemetry Telemetry => _telemetry;

    /// <summary>
    /// Resolves a started transport for <see cref="DeadLetterAdmin"/>.
    /// </summary>
    /// <exception cref="ArgumentException">The transport is not registered.</exception>
    /// <exception cref="InvalidOperationException">The bus is not started.</exception>
    internal (string CanonicalName, IMessageTransport Transport) GetStartedTransportForAdmin(string transportName)
    {
        var canonical = ResolveTransportName(transportName);
        lock (_gate)
        {
            if (_state != RuntimeState.Started || !_transports.TryGetValue(canonical, out var transport))
            {
                throw new InvalidOperationException($"Messaging bus is in state '{_state}'; dead-letter administration is only available while started.");
            }

            return (canonical, transport);
        }
    }

    internal MessagingRuntimeTestHooks? TestHooks { get; set; }

    internal SagaTestHooks? SagaTestHooks { get; set; }

    internal MessagingRuntimeConfiguration Configuration => _config;

    internal TimeProvider TimeProvider => _timeProvider;

    internal ILogger Logger => _logger;

    internal SagaMetrics SagaMetrics => _sagaMetrics;

    internal SagaTestHooks? GetEffectiveSagaTestHooks() =>
        SagaTestHooks ?? _serviceProvider.GetService<SagaTestHooks>();

    internal object CreateRequestClient(RequestClientRegistration registration) =>
        typeof(RequestReplyCoordinator)
            .GetMethod(nameof(RequestReplyCoordinator.CreateClient))!
            .MakeGenericMethod(registration.RequestType, registration.ResponseType)
            .Invoke(_requestReply, [registration])!;

    internal Task WaitUntilStartedAsync(CancellationToken cancellationToken) =>
        _startedGate.Task.IsCompletedSuccessfully
            ? Task.CompletedTask
            : _startedGate.Task.WaitAsync(cancellationToken);

    internal IMessageTransport GetStartedTransportForRequest(string transportName)
    {
        lock (_gate)
        {
            if (_state != RuntimeState.Started || !_transports.TryGetValue(transportName, out var transport))
            {
                throw new InvalidOperationException(
                    $"Messaging bus is in state '{_state}' and request client operations are only available while started.");
            }

            return transport;
        }
    }

    internal int? GetTransportMaxHeaderCount(string transportName) =>
        _transportSnapshot.TryGetValue(transportName, out var transport)
            ? transport.Capabilities.MaxHeaderCount
            : null;

    internal bool SupportsTemporaryEndpoints(string transportName) =>
        _transportSnapshot.TryGetValue(transportName, out var transport)
        && transport.Capabilities.TemporaryEndpoints;

    internal MessageEnvelope BuildInternalEnvelope(
        object message,
        MessageOptions? options,
        int? transportMaxHeaders,
        string internalHeaderKey,
        string internalHeaderValue,
        bool forceGeneratedMessageId = false)
    {
        var envelope = BuildOutgoingEnvelope(message, options, transportMaxHeaders, forceGeneratedMessageId);
        var effectiveMaxHeaders = transportMaxHeaders.HasValue
            ? Math.Min(EnvelopeValidation.MaxHeaderCount, transportMaxHeaders.Value)
            : EnvelopeValidation.MaxHeaderCount;

        if (envelope.Headers.Count + 1 > effectiveMaxHeaders)
        {
            throw new ArgumentException(
                $"Header count ({envelope.Headers.Count + 1}) exceeds maximum allowed ({effectiveMaxHeaders}).",
                nameof(options));
        }

        var headers = new Dictionary<string, string>(envelope.Headers, StringComparer.Ordinal)
        {
            [internalHeaderKey] = internalHeaderValue,
        };
        return envelope with { Headers = headers };
    }

    internal async Task<TransportPublishResult> SendInternalEnvelopeAsync(
        string transportName,
        string destination,
        string spanTarget,
        string destinationTag,
        MessageEnvelope envelope,
        bool allowWhileStopping,
        CancellationToken cancellationToken)
    {
        var transport = GetTransportForPublish(transportName, allowWhileStopping);
        var telemetry = _telemetry;
        var contractTag = telemetry.Enabled
            ? telemetry.ContractTag(envelope.MessageType, envelope.SchemaVersion)
            : MessagingTelemetry.UnknownContract;
        var system = transport.Capabilities.MessagingSystem;
        var start = Stopwatch.GetTimestamp();
        using var activity = telemetry.StartProducer("send", spanTarget, transportName, destinationTag, contractTag, system);
        MessagingTelemetry.EnrichProducer(activity, envelope);
        try
        {
            TransportPublishResult result;
            try
            {
                result = await transport.Publisher.Send(envelope, destination, cancellationToken).ConfigureAwait(false);
            }
            catch (InvalidOperationException ex)
            {
                throw new TransportUnavailableException(
                    $"Transport '{transportName}' is not currently ready to accept send operations.",
                    ex);
            }

            RecordEnvelopeResult(telemetry, activity, "send", transportName, destinationTag, contractTag, system, start, result, requireRouted: true);
            return result;
        }
        catch (Exception ex)
        {
            MessagingTelemetry.SetError(activity, ex, MessagingTelemetry.PublishErrorStatusDescription);
            telemetry.RecordSent("send", transportName, destinationTag, contractTag, system, Stopwatch.GetElapsedTime(start).TotalSeconds, ex);
            throw;
        }
    }

    internal AttemptResponseBuffer PrepareBufferedResponse<TResponse>(
        TransportMessage requestMessage,
        AttemptResponseBuffer? existing,
        TResponse response,
        CancellationToken cancellationToken)
        where TResponse : notnull =>
        _requestReply.PrepareBufferedResponse(requestMessage, existing, response, cancellationToken);

    public MessageEnvelope Create(object message, MessageOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(message);
        return BuildOutgoingEnvelope(message, options, transportMaxHeaders: null);
    }

    public Task<TransportPublishResult> Publish(
        string transportName,
        MessageEnvelope envelope,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(envelope);

        var canonical = ResolveTransportName(transportName);
        var transport = GetTransportForPublish(canonical, allowWhileStopping: false);
        EnvelopeValidation.ValidateOutgoing(envelope, _config.MaxMessageBodyBytes, transport.Capabilities.MaxHeaderCount);
        return ExecuteEnvelopePublishAsync(canonical, transport, envelope, cancellationToken);
    }

    public Task<TransportPublishResult> Send(
        string transportName,
        string destination,
        MessageEnvelope envelope,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        ArgumentNullException.ThrowIfNull(destination);

        var canonical = ResolveTransportName(transportName);
        var validatedAddress = new EndpointAddress(destination);
        var transport = GetTransportForPublish(canonical, allowWhileStopping: false);
        EnvelopeValidation.ValidateOutgoing(envelope, _config.MaxMessageBodyBytes, transport.Capabilities.MaxHeaderCount);
        return ExecuteEnvelopeSendAsync(canonical, transport, validatedAddress.Name, envelope, cancellationToken);
    }

    private async Task<TransportPublishResult> ExecuteEnvelopePublishAsync(
        string transportName,
        IMessageTransport transport,
        MessageEnvelope envelope,
        CancellationToken cancellationToken)
    {
        var telemetry = _telemetry;
        var contractTag = telemetry.Enabled ? telemetry.ContractTag(envelope.MessageType, envelope.SchemaVersion) : MessagingTelemetry.UnknownContract;
        var system = transport.Capabilities.MessagingSystem;
        var start = Stopwatch.GetTimestamp();
        using var activity = telemetry.StartProducer(
            "publish",
            $"{envelope.MessageType}/v{envelope.SchemaVersion}",
            transportName,
            contractTag,
            contractTag,
            system);
        MessagingTelemetry.EnrichProducer(activity, envelope);
        try
        {
            TransportPublishResult result;
            try
            {
                result = await transport.Publisher.Publish(envelope, cancellationToken).ConfigureAwait(false);
            }
            catch (InvalidOperationException ex)
            {
                throw new TransportUnavailableException(
                    $"Transport '{transportName}' is not currently ready to accept publish operations.",
                    ex);
            }

            RecordEnvelopeResult(telemetry, activity, "publish", transportName, contractTag, contractTag, system, start, result, requireRouted: false);
            return result;
        }
        catch (Exception ex)
        {
            MessagingTelemetry.SetError(activity, ex, MessagingTelemetry.PublishErrorStatusDescription);
            telemetry.RecordSent("publish", transportName, contractTag, contractTag, system, Stopwatch.GetElapsedTime(start).TotalSeconds, ex);
            throw;
        }
    }

    private async Task<TransportPublishResult> ExecuteEnvelopeSendAsync(
        string transportName,
        IMessageTransport transport,
        string destination,
        MessageEnvelope envelope,
        CancellationToken cancellationToken)
    {
        var telemetry = _telemetry;
        var contractTag = telemetry.Enabled ? telemetry.ContractTag(envelope.MessageType, envelope.SchemaVersion) : MessagingTelemetry.UnknownContract;
        var destinationTag = telemetry.Enabled ? telemetry.DestinationTag(destination) : MessagingTelemetry.OtherDestination;
        var system = transport.Capabilities.MessagingSystem;
        var start = Stopwatch.GetTimestamp();
        using var activity = telemetry.StartProducer("send", destination, transportName, destinationTag, contractTag, system);
        MessagingTelemetry.EnrichProducer(activity, envelope);
        try
        {
            TransportPublishResult result;
            try
            {
                result = await transport.Publisher.Send(envelope, destination, cancellationToken).ConfigureAwait(false);
            }
            catch (InvalidOperationException ex)
            {
                throw new TransportUnavailableException(
                    $"Transport '{transportName}' is not currently ready to accept send operations.",
                    ex);
            }

            RecordEnvelopeResult(telemetry, activity, "send", transportName, destinationTag, contractTag, system, start, result, requireRouted: true);
            return result;
        }
        catch (Exception ex)
        {
            MessagingTelemetry.SetError(activity, ex, MessagingTelemetry.PublishErrorStatusDescription);
            telemetry.RecordSent("send", transportName, destinationTag, contractTag, system, Stopwatch.GetElapsedTime(start).TotalSeconds, ex);
            throw;
        }
    }

    private static void RecordEnvelopeResult(
        MessagingTelemetry telemetry,
        Activity? activity,
        string operation,
        string transportName,
        string destinationTag,
        string contractTag,
        string? system,
        long start,
        TransportPublishResult result,
        bool requireRouted)
    {
        if (!telemetry.Enabled)
        {
            return;
        }

        var elapsed = Stopwatch.GetElapsedTime(start).TotalSeconds;
        if (result.Confirmed && (result.Routed || !requireRouted))
        {
            telemetry.RecordSent(operation, transportName, destinationTag, contractTag, system, elapsed, error: null);
            return;
        }

        // Unconfirmed or unrouted results are returned to the caller (not thrown); record a fixed-description error status only.
        activity?.SetStatus(ActivityStatusCode.Error, MessagingTelemetry.PublishErrorStatusDescription);
        telemetry.RecordUnconfirmed(operation, transportName, destinationTag, contractTag, system, elapsed);
    }

    public IPublishEndpoint GetPublishEndpoint(string transportName) =>
        CreateDefaultPublishEndpoint(transportName);

    internal RuntimePublishEndpoint CreateDefaultPublishEndpoint(string transportName)
    {
        var canonical = ResolveTransportName(transportName);
        return new RuntimePublishEndpoint(this, canonical);
    }

    public ISendEndpointProvider GetSendEndpointProvider(string transportName)
    {
        var canonical = ResolveTransportName(transportName);
        return new RuntimeSendEndpointProvider(this, canonical);
    }

    public async Task StartAsync(CancellationToken cancellationToken)
    {
        CancellationTokenSource startCts;
        TaskCompletionSource startCompletedTcs;

        lock (_gate)
        {
            if (_state != RuntimeState.Created)
            {
                throw new InvalidOperationException("ASTER Messaging runtime has already been started, stopped, or disposed and cannot be restarted.");
            }

            SetStateLocked(RuntimeState.Starting);
            startCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            startCompletedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _startCts = startCts;
            _startCompletedTcs = startCompletedTcs;
        }

        var startToken = startCts.Token;
        var startedTransports = new List<IMessageTransport>(_config.TransportRegistrations.Count);
        // Every consumer is tracked BEFORE consumer.Start() is invoked: a transport may dispatch deliveries from inside
        // Start() and then throw, and rollback must still Stop(abortToken) that consumer so those deliveries are abandoned.
        var createdConsumers = new List<ITransportConsumer>(_config.EndpointBindings.Count);

        try
        {
            // Merge builder + DI consume middleware registrations: Outer (builder -> DI), then Innermost (builder -> DI), deduplicated keeping first.
            _effectiveMiddlewareTypes = BuildEffectiveMiddlewarePipeline();

            // Resolve dead-letter observers (singletons) in registration order before any delivery can be dispatched.
            var observers = new IDeadLetterObserver[_config.DeadLetterObserverTypes.Count];
            for (var i = 0; i < observers.Length; i++)
            {
                observers[i] = (IDeadLetterObserver)_serviceProvider.GetRequiredService(_config.DeadLetterObserverTypes[i]);
            }

            _observers = observers;

            SagaValidator.ValidateSagaStoresAtStart(_config.Sagas, _scopeFactory, _config.EndpointBindings, _logger);

            // 1. Instantiate transports and take ownership immediately before invoking Configure callbacks.
            foreach (var reg in _config.TransportRegistrations)
            {
                ThrowIfStopRequestedDuringStart();
                var transport = (IMessageTransport)ActivatorUtilities.CreateInstance(_serviceProvider, reg.TransportType);
                lock (_gate)
                {
                    _transports[reg.Name] = transport;
                }

                reg.Configure?.Invoke(transport);
            }

            // 2. Start transports and validate capabilities before provisioning or starting any consumer.
            foreach (var reg in _config.TransportRegistrations)
            {
                ThrowIfStopRequestedDuringStart();
                var transport = _transports[reg.Name];
                await transport.Start(reg.Name, startToken).ConfigureAwait(false);
                startedTransports.Add(transport);

                ThrowIfStopRequestedDuringStart();
                ValidateCapabilities(reg.Name, transport);
                _requestReply.ValidateTransportCapability(reg.Name, transport);
            }

            // Immutable per-start snapshot used by the consume pipeline (redelivery scheduler, messaging.system attribute).
            lock (_gate)
            {
                _transportSnapshot = _transports.ToFrozenDictionary(StringComparer.OrdinalIgnoreCase);
            }

            _messagingSystems = _transportSnapshot.ToFrozenDictionary(
                kvp => kvp.Key,
                kvp => kvp.Value.Capabilities.MessagingSystem,
                StringComparer.OrdinalIgnoreCase);

            // 3. Provision all endpoints (plus per-transport temporary reply endpoints for request clients).
            foreach (var binding in _config.EndpointBindings)
            {
                ThrowIfStopRequestedDuringStart();
                var transport = _transports[binding.Endpoint.TransportName];
                await transport.Provisioner.Provision(binding.Endpoint, startToken).ConfigureAwait(false);
            }

            ThrowIfStopRequestedDuringStart();
            await _requestReply.ProvisionAndStartReplyConsumersAsync(_transports, _consumers, createdConsumers, _gate, startToken).ConfigureAwait(false);

            // 4. Create and start all regular endpoint consumers (dispatch waits on _startedGate until runtime reaches Started).
            foreach (var binding in _config.EndpointBindings)
            {
                ThrowIfStopRequestedDuringStart();
                var transport = _transports[binding.Endpoint.TransportName];
                var consumer = transport.CreateConsumer(
                    binding.Endpoint,
                    (msg, ct) => HandleIncomingAsync(binding, msg, ct));

                lock (_gate)
                {
                    _consumers.Add(consumer);
                }

                createdConsumers.Add(consumer);
                await consumer.Start(startToken).ConfigureAwait(false);
            }

            lock (_gate)
            {
                if (_state != RuntimeState.Starting)
                {
                    throw new OperationCanceledException("ASTER Messaging startup was interrupted by Stop or Dispose.");
                }

                SetStateLocked(RuntimeState.Started);
            }

            _startedGate.TrySetResult();
        }
        catch
        {
            // Best-effort rollback:
            // Phase 1: Initiate Stop on ALL created consumers (including one whose Start() threw after dispatching) with an
            // already-cancelled token FIRST so transports cancel their in-flight tokens and follow the abandon branch
            // (never ACK, never DLQ) before unblocking _startedGate. Stop on a consumer whose Start failed is tolerated.
            var abortToken = new CancellationToken(canceled: true);
            var consumerStopTasks = new List<Task>(createdConsumers.Count);
            for (var i = createdConsumers.Count - 1; i >= 0; i--)
            {
                var consumer = createdConsumers[i];
                bool shouldStop;
                lock (_gate)
                {
                    shouldStop = _stoppedConsumers.Add(consumer);
                }

                if (!shouldStop)
                {
                    continue;
                }

                try
                {
                    consumerStopTasks.Add(consumer.Stop(abortToken));
                }
                catch
                {
                    // Best-effort rollback cleanup.
                }
            }

            _startedGate.TrySetCanceled(CancellationToken.None);

            foreach (var task in consumerStopTasks)
            {
                try
                {
                    await task.ConfigureAwait(false);
                }
                catch
                {
                    // Best-effort rollback cleanup.
                }
            }

            foreach (var transport in startedTransports)
            {
                bool shouldStop;
                lock (_gate)
                {
                    shouldStop = _stoppedTransports.Add(transport);
                }

                if (!shouldStop)
                {
                    continue;
                }

                lock (_gate)
                {
                    _transportStoppingOrStopped.Add(transport);
                }

                try
                {
                    await transport.Stop(CancellationToken.None).ConfigureAwait(false);
                }
                catch
                {
                    // Best-effort rollback cleanup.
                }
            }

            lock (_gate)
            {
                if (_state != RuntimeState.Disposed)
                {
                    SetStateLocked(RuntimeState.Stopped);
                }
            }

            throw;
        }
        finally
        {
            lock (_gate)
            {
                if (ReferenceEquals(_startCts, startCts))
                {
                    _startCts = null;
                }
            }

            startCompletedTcs.TrySetResult();
            startCts.Dispose();
        }
    }

    public async Task StopAsync(CancellationToken cancellationToken)
    {
        ITransportConsumer[] consumersToStop;
        IMessageTransport[] transportsToStop;
        CancellationTokenSource? startCtsToCancel = null;
        Task? pendingStart = null;

        lock (_gate)
        {
            if (_state is RuntimeState.Stopped or RuntimeState.Disposed)
            {
                return;
            }

            if (_state == RuntimeState.Created)
            {
                SetStateLocked(RuntimeState.Stopped);
                _startedGate.TrySetCanceled(CancellationToken.None);
                return;
            }

            if (_state == RuntimeState.Starting)
            {
                // Do not mark transports stopped before Start finishes; cancel the linked Start token and await Start rollback.
                SetStateLocked(RuntimeState.Stopping);
                startCtsToCancel = _startCts;
                pendingStart = _startCompletedTcs?.Task;
                consumersToStop = [];
                transportsToStop = [];
            }
            else if (_state == RuntimeState.Stopping && _startCompletedTcs is { Task.IsCompleted: false } inProgressStart)
            {
                pendingStart = inProgressStart.Task;
                consumersToStop = [];
                transportsToStop = [];
            }
            else
            {
                SetStateLocked(RuntimeState.Stopping);
                consumersToStop = _consumers.Where(c => _stoppedConsumers.Add(c)).Reverse().ToArray();
                transportsToStop = _transports.Values.Where(t => _stoppedTransports.Add(t)).ToArray();
            }
        }

        if (pendingStart is not null)
        {
            TryCancelStart(startCtsToCancel);
            await pendingStart.WaitAsync(cancellationToken).ConfigureAwait(false);
            return;
        }

        var stopErrors = new List<Exception>();

        _requestReply.OnStopping();

        // Phase 1: Initiate Stop across ALL consumers before awaiting any in-flight handler so cross-endpoint writers unblock immediately.
        var consumerStopTasks = new List<Task>(consumersToStop.Length);
        foreach (var consumer in consumersToStop)
        {
            try
            {
                consumerStopTasks.Add(consumer.Stop(cancellationToken));
            }
            catch (Exception ex)
            {
                stopErrors.Add(ex);
            }
        }

        _startedGate.TrySetCanceled(CancellationToken.None);

        // Phase 2: Await all consumer stop tasks without letting one failure skip remaining consumers or transports.
        foreach (var task in consumerStopTasks)
        {
            try
            {
                await task.ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                stopErrors.Add(ex);
            }
        }

        // Phase 3: Stop all transports, collecting errors so every transport gets a chance to stop.
        foreach (var transport in transportsToStop)
        {
            lock (_gate)
            {
                _transportStoppingOrStopped.Add(transport);
            }

            try
            {
                await transport.Stop(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                stopErrors.Add(ex);
            }
        }

        lock (_gate)
        {
            if (_state == RuntimeState.Stopping)
            {
                SetStateLocked(RuntimeState.Stopped);
            }
        }

        if (stopErrors.Count > 0)
        {
            throw new AggregateException("One or more errors occurred while stopping ASTER Messaging.", stopErrors);
        }
    }

    public void Dispose()
    {
        try
        {
            var task = DisposeAsync();
            if (!task.IsCompletedSuccessfully)
            {
                task.AsTask().GetAwaiter().GetResult();
            }
        }
        catch
        {
            // Dispose never throws per .NET disposal guidelines; failures are logged inside DisposeAsync.
        }
    }

    public async ValueTask DisposeAsync()
    {
        ITransportConsumer[] consumers;
        KeyValuePair<string, IMessageTransport>[] transports;
        CancellationTokenSource? startCtsToCancel;

        lock (_gate)
        {
            if (_state == RuntimeState.Disposed)
            {
                return;
            }

            SetStateLocked(RuntimeState.Disposed);
            startCtsToCancel = _startCts;
            consumers = _consumers.AsEnumerable().Reverse().ToArray();
            transports = _transports.ToArray();
        }

        TryCancelStart(startCtsToCancel);
        _requestReply.OnStopping();

        // Every cleanup step runs even when an earlier one fails; failures are logged as Warning EventId 2003
        // (component + exception type only, never exception message or payload) and swallowed per .NET disposal
        // guidelines. Shutdown cleanup errors are surfaced via StopAsync instead.

        // Phase 1: Initiate DisposeAsync across ALL consumers before awaiting any of them so mutually dependent cleanups unblock.
        var consumerDisposeTasks = new List<(ITransportConsumer Consumer, Task Task)>(consumers.Length);
        foreach (var consumer in consumers)
        {
            try
            {
                var vt = consumer.DisposeAsync();
                if (!vt.IsCompletedSuccessfully)
                {
                    consumerDisposeTasks.Add((consumer, vt.AsTask()));
                }
            }
            catch (Exception ex)
            {
                LogConsumerDisposeFailure(consumer, ex);
            }
        }

        _startedGate.TrySetCanceled(CancellationToken.None);

        // Phase 2: Await all consumer disposal tasks.
        foreach (var (consumer, task) in consumerDisposeTasks)
        {
            try
            {
                await task.ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                LogConsumerDisposeFailure(consumer, ex);
            }
        }

        // Phase 3: Initiate DisposeAsync across ALL transports, then await them.
        var transportDisposeTasks = new List<(string Name, Task Task)>(transports.Length);
        foreach (var (name, transport) in transports)
        {
            try
            {
                var vt = transport.DisposeAsync();
                if (!vt.IsCompletedSuccessfully)
                {
                    transportDisposeTasks.Add((name, vt.AsTask()));
                }
            }
            catch (Exception ex)
            {
                LogTransportDisposeFailure(name, ex);
            }
        }

        foreach (var (name, task) in transportDisposeTasks)
        {
            try
            {
                await task.ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                LogTransportDisposeFailure(name, ex);
            }
        }

        try
        {
            _requestReply.Dispose();
            _telemetry.Dispose();
        }
        catch
        {
            // Telemetry disposal is best-effort.
        }
    }

    private void LogConsumerDisposeFailure(ITransportConsumer consumer, Exception exception)
    {
        SafeLog(() => MessagingRuntimeLog.DisposeCleanupFailed(
            _logger,
            "consumer",
            consumer.Endpoint.TransportName + "/" + consumer.Endpoint.Name,
            exception.GetType().FullName));
    }

    private void LogTransportDisposeFailure(string transportName, Exception exception)
    {
        SafeLog(() => MessagingRuntimeLog.DisposeCleanupFailed(
            _logger,
            "transport",
            transportName,
            exception.GetType().FullName));
    }

    private static void TryCancelStart(CancellationTokenSource? cts)
    {
        if (cts is null)
        {
            return;
        }

        try
        {
            cts.Cancel();
        }
        catch (ObjectDisposedException)
        {
        }
    }

    private Type[] BuildEffectiveMiddlewarePipeline()
    {
        var diRegistrations = _serviceProvider.GetServices<ConsumeMiddlewareRegistration>();
        var seen = new HashSet<Type>(_config.OuterMiddlewareTypes.Count + _config.InnermostMiddlewareTypes.Count);

        var outer = new List<Type>(_config.OuterMiddlewareTypes.Count);
        foreach (var t in _config.OuterMiddlewareTypes)
        {
            if (seen.Add(t))
            {
                outer.Add(t);
            }
        }

        var innermost = new List<Type>(_config.InnermostMiddlewareTypes.Count);
        foreach (var t in _config.InnermostMiddlewareTypes)
        {
            if (seen.Add(t))
            {
                innermost.Add(t);
            }
        }

        foreach (var reg in diRegistrations)
        {
            if (!seen.Add(reg.MiddlewareType))
            {
                continue;
            }

            if (reg.Position == ConsumeMiddlewarePosition.Innermost)
            {
                innermost.Add(reg.MiddlewareType);
            }
            else
            {
                outer.Add(reg.MiddlewareType);
            }
        }

        if (outer.Count == 0 && innermost.Count == 0)
        {
            return Array.Empty<Type>();
        }

        var merged = new Type[outer.Count + innermost.Count];
        outer.CopyTo(merged, 0);
        innermost.CopyTo(merged, outer.Count);
        return merged;
    }

    internal Task PublishAsync<TMessage>(
        string transportName,
        TMessage message,
        PublishOptions? options,
        bool allowWhileStopping,
        CancellationToken cancellationToken)
        where TMessage : notnull
    {
        if (message is null)
        {
            return Task.FromException(new ArgumentNullException(nameof(message)));
        }

        if (_telemetry.Enabled)
        {
            return PublishWithTelemetryAsync(transportName, message, options, allowWhileStopping, cancellationToken);
        }

        IMessageTransport transport;
        MessageEnvelope envelope;
        Task<TransportPublishResult> pubTask;
        try
        {
            transport = GetTransportForPublish(transportName, allowWhileStopping);
            envelope = BuildOutgoingEnvelope(message, options, transport.Capabilities.MaxHeaderCount);
            pubTask = transport.Publisher.Publish(envelope, cancellationToken);
        }
        catch (Exception ex)
        {
            return Task.FromException(ex);
        }
        if (pubTask.IsCompletedSuccessfully)
        {
            var result = pubTask.Result;
            return result.Confirmed
                ? Task.CompletedTask
                : Task.FromException(new MessagingException(result.Reason ?? "Message publish was not confirmed by the transport."));
        }

        return AwaitPublishResultAsync(pubTask);
    }

    private static async Task AwaitPublishResultAsync(Task<TransportPublishResult> pubTask)
    {
        var result = await pubTask.ConfigureAwait(false);
        if (!result.Confirmed)
        {
            throw new MessagingException(result.Reason ?? "Message publish was not confirmed by the transport.");
        }
    }

    private async Task PublishWithTelemetryAsync<TMessage>(
        string transportName,
        TMessage message,
        PublishOptions? options,
        bool allowWhileStopping,
        CancellationToken cancellationToken)
        where TMessage : notnull
    {
        var transport = GetTransportForPublish(transportName, allowWhileStopping);
        var telemetry = _telemetry;
        var contractId = GetContractId(message.GetType());
        if (contractId is not { } id)
        {
            await PublishCoreAsync(transport, message, options, cancellationToken).ConfigureAwait(false);
            return;
        }

        var contractTag = telemetry.ContractTag(id);
        var system = transport.Capabilities.MessagingSystem;
        var start = Stopwatch.GetTimestamp();

        // The producer span becomes Activity.Current while the envelope is built, so the outgoing traceparent is the producer span.
        using var activity = telemetry.StartProducer("publish", id.ToString(), transportName, contractTag, contractTag, system);
        try
        {
            await PublishCoreAsync(transport, message, options, cancellationToken, activity).ConfigureAwait(false);
            telemetry.RecordSent("publish", transportName, contractTag, contractTag, system, Stopwatch.GetElapsedTime(start).TotalSeconds, error: null);
        }
        catch (Exception ex)
        {
            MessagingTelemetry.SetError(activity, ex, MessagingTelemetry.PublishErrorStatusDescription);
            telemetry.RecordSent("publish", transportName, contractTag, contractTag, system, Stopwatch.GetElapsedTime(start).TotalSeconds, ex);
            throw;
        }
    }

    private async Task PublishCoreAsync(
        IMessageTransport transport,
        object message,
        PublishOptions? options,
        CancellationToken cancellationToken,
        Activity? activity = null)
    {
        var envelope = BuildOutgoingEnvelope(message, options, transport.Capabilities.MaxHeaderCount);
        MessagingTelemetry.EnrichProducer(activity, envelope);

        var result = await transport.Publisher.Publish(envelope, cancellationToken).ConfigureAwait(false);
        if (!result.Confirmed)
        {
            throw new MessagingException(result.Reason ?? "Message publish was not confirmed by the transport.");
        }
    }

    internal Task SendAsync<TMessage>(
        string transportName,
        string destination,
        TMessage message,
        SendOptions? options,
        bool allowWhileStopping,
        CancellationToken cancellationToken)
        where TMessage : notnull
    {
        if (message is null)
        {
            return Task.FromException(new ArgumentNullException(nameof(message)));
        }

        if (_telemetry.Enabled)
        {
            return SendWithTelemetryAsync(transportName, destination, message, options, allowWhileStopping, cancellationToken);
        }

        IMessageTransport transport;
        MessageEnvelope envelope;
        Task<TransportPublishResult> sendTask;
        try
        {
            transport = GetTransportForPublish(transportName, allowWhileStopping);
            envelope = BuildOutgoingEnvelope(message, options, transport.Capabilities.MaxHeaderCount);
            sendTask = transport.Publisher.Send(envelope, destination, cancellationToken);
        }
        catch (Exception ex)
        {
            return Task.FromException(ex);
        }
        if (sendTask.IsCompletedSuccessfully)
        {
            var result = sendTask.Result;
            if (!result.Routed)
            {
                return Task.FromException(new UnroutableMessageException(result.Reason ?? $"Message could not be routed to endpoint '{destination}'."));
            }

            return result.Confirmed
                ? Task.CompletedTask
                : Task.FromException(new MessagingException(result.Reason ?? "Message send was not confirmed by the transport."));
        }

        return AwaitSendResultAsync(sendTask, destination);
    }

    private static async Task AwaitSendResultAsync(Task<TransportPublishResult> sendTask, string destination)
    {
        var result = await sendTask.ConfigureAwait(false);
        if (!result.Routed)
        {
            throw new UnroutableMessageException(result.Reason ?? $"Message could not be routed to endpoint '{destination}'.");
        }

        if (!result.Confirmed)
        {
            throw new MessagingException(result.Reason ?? "Message send was not confirmed by the transport.");
        }
    }

    private async Task SendWithTelemetryAsync<TMessage>(
        string transportName,
        string destination,
        TMessage message,
        SendOptions? options,
        bool allowWhileStopping,
        CancellationToken cancellationToken)
        where TMessage : notnull
    {
        var transport = GetTransportForPublish(transportName, allowWhileStopping);
        var telemetry = _telemetry;
        var contractId = GetContractId(message.GetType());
        if (contractId is not { } id)
        {
            await SendCoreAsync(transport, destination, message, options, cancellationToken).ConfigureAwait(false);
            return;
        }

        var contractTag = telemetry.ContractTag(id);
        var destinationTag = telemetry.DestinationTag(destination);
        var system = transport.Capabilities.MessagingSystem;
        var start = Stopwatch.GetTimestamp();

        using var activity = telemetry.StartProducer("send", destination, transportName, destinationTag, contractTag, system);
        try
        {
            await SendCoreAsync(transport, destination, message, options, cancellationToken, activity).ConfigureAwait(false);
            telemetry.RecordSent("send", transportName, destinationTag, contractTag, system, Stopwatch.GetElapsedTime(start).TotalSeconds, error: null);
        }
        catch (Exception ex)
        {
            MessagingTelemetry.SetError(activity, ex, MessagingTelemetry.PublishErrorStatusDescription);
            telemetry.RecordSent("send", transportName, destinationTag, contractTag, system, Stopwatch.GetElapsedTime(start).TotalSeconds, ex);
            throw;
        }
    }

    private async Task SendCoreAsync(
        IMessageTransport transport,
        string destination,
        object message,
        SendOptions? options,
        CancellationToken cancellationToken,
        Activity? activity = null)
    {
        var envelope = BuildOutgoingEnvelope(message, options, transport.Capabilities.MaxHeaderCount);
        MessagingTelemetry.EnrichProducer(activity, envelope);

        var result = await transport.Publisher.Send(envelope, destination, cancellationToken).ConfigureAwait(false);
        if (!result.Routed)
        {
            throw new UnroutableMessageException(result.Reason ?? $"Message could not be routed to endpoint '{destination}'.");
        }

        if (!result.Confirmed)
        {
            throw new MessagingException(result.Reason ?? "Message send was not confirmed by the transport.");
        }
    }

    private void ThrowIfStopRequestedDuringStart()
    {
        lock (_gate)
        {
            if (_state != RuntimeState.Starting)
            {
                throw new OperationCanceledException("ASTER Messaging startup was interrupted by Stop or Dispose.");
            }
        }
    }

    private IMessageTransport GetTransportForPublish(string transportName, bool allowWhileStopping)
    {
        if (Volatile.Read(ref _stateInt) == (int)RuntimeState.Started
            && _transportSnapshot.TryGetValue(transportName, out var snapshotTransport))
        {
            return snapshotTransport;
        }

        lock (_gate)
        {
            if (!_transports.TryGetValue(transportName, out var transport))
            {
                throw new InvalidOperationException($"Messaging bus is in state '{_state}' and is not accepting publish or send operations.");
            }

            if (_state == RuntimeState.Started)
            {
                return transport;
            }

            if (allowWhileStopping && _state == RuntimeState.Stopping && !_transportStoppingOrStopped.Contains(transport))
            {
                // Contextual publish/send from an in-flight handler is permitted during Stopping until the transport itself stops.
                return transport;
            }

            throw new InvalidOperationException($"Messaging bus is in state '{_state}' and is not accepting publish or send operations.");
        }
    }

    private string ResolveTransportName(string transportName)
    {
        if (string.IsNullOrWhiteSpace(transportName) || !_canonicalTransportNames.TryGetValue(transportName, out var canonical))
        {
            throw new ArgumentException($"Transport '{transportName}' is not registered.", nameof(transportName));
        }

        return canonical;
    }

    private void ValidateCapabilities(string transportName, IMessageTransport transport)
    {
        var caps = transport.Capabilities;

        if (caps.MaxPayloadBytes is int maxPayload && _config.MaxMessageBodyBytes > maxPayload)
        {
            throw new UnsupportedTransportCapabilityException(
                $"Configured MaxMessageBodyBytes ({_config.MaxMessageBodyBytes}) exceeds transport '{transportName}' MaxPayloadBytes ({maxPayload}).");
        }

        foreach (var binding in _config.EndpointBindings)
        {
            if (!string.Equals(binding.Endpoint.TransportName, transportName, StringComparison.OrdinalIgnoreCase))
            {
                continue;
            }

            var ep = binding.Endpoint;
            if (ep.Durable == true && !caps.Durable)
            {
                throw new UnsupportedTransportCapabilityException(
                    $"Endpoint '{ep.Name}' requires Durable=true, which transport '{transportName}' does not support.");
            }

            if (ep.PrefetchCount.HasValue && !caps.Prefetch)
            {
                throw new UnsupportedTransportCapabilityException(
                    $"Endpoint '{ep.Name}' configures PrefetchCount={ep.PrefetchCount.Value}, which transport '{transportName}' does not support.");
            }

            if (ep.ConcurrentMessageLimit is > 1 && !caps.ConcurrentConsumers)
            {
                throw new UnsupportedTransportCapabilityException(
                    $"Endpoint '{ep.Name}' configures ConcurrentMessageLimit={ep.ConcurrentMessageLimit.Value}, which transport '{transportName}' does not support.");
            }

            if (ep.RedeliveryIntervals.Count > 0 && (!caps.DelayedRedelivery || transport is not ITransportRedeliveryScheduler))
            {
                throw new UnsupportedTransportCapabilityException(
                    $"Endpoint '{ep.Name}' configures delayed redelivery, which transport '{transportName}' does not support.");
            }
        }
    }

    private MessageEnvelope BuildOutgoingEnvelope(
        object message,
        MessageOptions? options,
        int? transportMaxHeaders,
        bool forceGeneratedMessageId = false) =>
        BuildOutgoingEnvelope(message, options, transportMaxHeaders, out _, forceGeneratedMessageId);

    private MessageEnvelope BuildOutgoingEnvelope(
        object message,
        MessageOptions? options,
        int? transportMaxHeaders,
        out MessageContractId resolvedContractId,
        bool forceGeneratedMessageId = false)
    {
        var runtimeType = message.GetType();
        if (_config.Registry.TryGetByType(runtimeType, out var registeredContract))
        {
            resolvedContractId = registeredContract.Id;
        }
        else
        {
            var contractId = GetContractId(runtimeType);
            if (!contractId.HasValue)
            {
                throw new ArgumentException(
                    $"Message type '{runtimeType.FullName}' must be decorated with [{nameof(AsterMessageAttribute)}].",
                    nameof(message));
            }

            if (_config.Registry.TryGetByName(contractId.Value.Name, contractId.Value.Version, out var registered)
                && registered.ClrType != runtimeType)
            {
                throw new ArgumentException(
                    $"Message contract '{contractId.Value}' is registered for CLR type '{registered.ClrType.FullName}', not '{runtimeType.FullName}'.",
                    nameof(message));
            }

            resolvedContractId = contractId.Value;
        }

        var body = _config.Serializer.Serialize(message, runtimeType);
        var nowUtc = _timeProvider.GetUtcNow();
        var userMessageId = forceGeneratedMessageId ? null : options?.MessageId;
        var messageId = userMessageId ?? GenerateMessageId(nowUtc);

        var activity = Activity.Current;
        string? traceParent = null;
        string? traceState = null;
        if (activity is { IdFormat: ActivityIdFormat.W3C })
        {
            traceParent = activity.Id;
            // NIT9: tracestate longer than 512 characters is not propagated; baggage is never read or written.
            if (!string.IsNullOrEmpty(activity.TraceStateString) && activity.TraceStateString.Length <= MessagingTelemetry.MaxTraceStateLength)
            {
                traceState = activity.TraceStateString;
            }
        }

        var optionHeaderCount = options?.Headers.Count ?? 0;
        IReadOnlyDictionary<string, string> headersCopy;
        var hasHeaders = optionHeaderCount > 0 || traceState is not null;
        if (!hasHeaders)
        {
            headersCopy = EmptyHeaders;
        }
        else
        {
            var dict = new Dictionary<string, string>(optionHeaderCount + (traceState is not null ? 1 : 0), StringComparer.Ordinal);
            if (optionHeaderCount > 0)
            {
                foreach (var kvp in options!.Headers)
                {
                    if (kvp.Key is null)
                    {
                        throw new ArgumentException("Header key cannot be null.", nameof(options));
                    }

                    if (EnvelopeValidation.IsReservedUserHeader(kvp.Key))
                    {
                        throw new ArgumentException($"Header key '{kvp.Key}' is reserved and cannot be specified in MessageOptions.Headers.", nameof(options));
                    }

                    if (kvp.Value is null)
                    {
                        throw new ArgumentException("Header value cannot be null.", nameof(options));
                    }

                    dict[kvp.Key] = kvp.Value;
                }
            }

            if (traceState is not null)
            {
                dict["tracestate"] = traceState;
            }

            headersCopy = dict;
        }

        var contentType = _config.Serializer.ContentType;
        var contentTypeAlreadyValidated = _hasValidatedContentType && ReferenceEquals(contentType, _validatedContentType);

        var envelope = new MessageEnvelope(
            MessageId: messageId,
            MessageType: resolvedContractId.Name,
            SchemaVersion: resolvedContractId.Version,
            ContentType: contentType,
            CreatedAtUtc: nowUtc,
            CorrelationId: options?.CorrelationId,
            CausationId: options?.CausationId,
            TraceParent: traceParent,
            TenantId: options?.TenantId,
            PartitionKey: options?.PartitionKey,
            Headers: headersCopy,
            Body: body);

        EnvelopeValidation.ValidateBuiltOutgoing(
            envelope,
            _config.MaxMessageBodyBytes,
            transportMaxHeaders,
            validateMessageId: userMessageId is not null,
            validateContentType: !contentTypeAlreadyValidated,
            validateHeaders: hasHeaders);

        if (!contentTypeAlreadyValidated)
        {
            _validatedContentType = contentType;
            _hasValidatedContentType = true;
        }

        return envelope;
    }

    private MessageContractId? GetContractId(Type runtimeType) =>
        _attributeCache.GetOrAdd(runtimeType, static t =>
        {
            var attrs = t.GetCustomAttributes(typeof(AsterMessageAttribute), inherit: false);
            if (attrs.Length == 0)
            {
                return null;
            }

            var attr = (AsterMessageAttribute)attrs[0];
            return new MessageContractId(attr.Name, attr.Version);
        });

    private static string GenerateMessageId(DateTimeOffset utcNow)
    {
#if NET9_0_OR_GREATER
        return Guid.CreateVersion7(utcNow).ToString("N");
#else
        _ = utcNow;
        return Guid.NewGuid().ToString("N");
#endif
    }

    internal IPublishEndpoint CreateContextualPublishEndpoint(
        string transportName,
        MessageEnvelope parentEnvelope,
        CancellationToken consumeToken) =>
        new ContextualPublishEndpoint(this, transportName, parentEnvelope, consumeToken);

    internal ISendEndpointProvider CreateContextualSendEndpointProvider(
        string transportName,
        MessageEnvelope parentEnvelope,
        CancellationToken consumeToken) =>
        new ContextualSendEndpointProvider(this, transportName, parentEnvelope, consumeToken);

    private Task HandleIncomingAsync(EndpointBinding binding, TransportMessage transportMessage, CancellationToken cancellationToken)
    {
        if (_startedGate.Task.IsCompletedSuccessfully && !_telemetry.Enabled)
        {
            return ProcessDeliveryNoTelemetryAsync(binding, transportMessage, cancellationToken);
        }

        return HandleIncomingFullAsync(binding, transportMessage, cancellationToken);
    }

    private async Task HandleIncomingFullAsync(EndpointBinding binding, TransportMessage transportMessage, CancellationToken cancellationToken)
    {
        if (!_startedGate.Task.IsCompletedSuccessfully)
        {
            try
            {
                await _startedGate.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                // Startup rolled back/aborted or transport stop cancelled this delivery.
                // Propagate OperationCanceledException so transports abandon (requeue on durable brokers) instead of acknowledging.
                throw;
            }
        }

        var telemetry = _telemetry;
        var envelope = transportMessage.Envelope;
        var transportName = binding.Endpoint.TransportName;
        var messagingSystem = telemetry.Enabled ? GetMessagingSystem(transportName) : null;
        var contractTag = telemetry.Enabled ? telemetry.ContractTag(envelope.MessageType, envelope.SchemaVersion) : MessagingTelemetry.UnknownContract;
        var startTimestamp = telemetry.Enabled ? Stopwatch.GetTimestamp() : 0;
        var state = telemetry.Enabled ? new DeliveryState() : null;
        var outcome = "dead_lettered";
        Exception? failure = null;

        using var activity = telemetry.StartProcess(transportMessage, contractTag, messagingSystem);
        try
        {
            await ProcessDeliveryAsync(binding, transportMessage, activity, contractTag, messagingSystem, state, cancellationToken).ConfigureAwait(false);
            outcome = state is { Redelivered: true } ? "redelivered" : "success";
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            outcome = "abandoned";
            throw;
        }
        catch (Exception ex) when (IsSimulatedCrash(ex))
        {
            outcome = "abandoned";
            throw;
        }
        catch (Exception ex)
        {
            failure = ex;
            MessagingTelemetry.SetError(activity, ex, MessagingTelemetry.ErrorStatusDescription);
            throw;
        }
        finally
        {
            if (activity is { IsAllDataRequested: true } && state is not null)
            {
                activity.SetTag(MessagingTelemetry.DeliveryAttempt, state.Attempts);
            }

            if (telemetry.Enabled)
            {
                telemetry.RecordProcessed(
                    transportName,
                    binding.Endpoint.Name,
                    contractTag,
                    messagingSystem,
                    outcome,
                    Stopwatch.GetElapsedTime(startTimestamp).TotalSeconds,
                    failure);
            }
        }
    }

    private Task ProcessDeliveryNoTelemetryAsync(
        EndpointBinding binding,
        TransportMessage transportMessage,
        CancellationToken stopToken)
    {
        var envelope = transportMessage.Envelope;

        if (!EnvelopeValidation.IsValidIncoming(envelope, _config.MaxMessageBodyBytes))
        {
            return RejectAndThrowAsync(
                binding,
                transportMessage,
                "envelope-invalid",
                "Message envelope failed validation.",
                MessagingTelemetry.UnknownContract,
                messagingSystem: null,
                attempts: 0,
                stopToken);
        }

        if (!EnvelopeValidation.IsContentTypeMatch(envelope.ContentType, _config.Serializer.ContentType))
        {
            return RejectAndThrowAsync(
                binding,
                transportMessage,
                "content-type-mismatch",
                "Message content type is not supported.",
                MessagingTelemetry.UnknownContract,
                messagingSystem: null,
                attempts: 0,
                stopToken);
        }

        if (!binding.TryResolveContract(envelope.MessageType, envelope.SchemaVersion, out var contract))
        {
            return RejectAndThrowAsync(
                binding,
                transportMessage,
                "contract-not-allowed",
                "Message contract is not registered for this endpoint.",
                MessagingTelemetry.UnknownContract,
                messagingSystem: null,
                attempts: 0,
                stopToken);
        }

        var deserialized = TryDeserialize(envelope, contract.ClrType, out var nullResult);
        if (deserialized is null)
        {
            return RejectAndThrowAsync(
                binding,
                transportMessage,
                nullResult ? "deserialization-null" : "deserialization-failed",
                "Message payload could not be deserialized.",
                MessagingTelemetry.UnknownContract,
                messagingSystem: null,
                attempts: 0,
                stopToken);
        }

        if (binding.AttemptTimeout is null)
        {
            var retryStart = binding.HasImmediateRetries ? _timeProvider.GetTimestamp() : 0L;
            var attemptTask = InvokeAttemptAsync(
                binding,
                transportMessage,
                contract.Invoker,
                deserialized,
                new DeliveryInfo(transportMessage.DeliveryCount, transportMessage.RedeliveryCount, 1),
                stopToken,
                stopToken);
            if (attemptTask.IsCompletedSuccessfully)
            {
                return Task.CompletedTask;
            }

            return AwaitFirstAttemptAndRetryLoopAsync(
                binding,
                transportMessage,
                contract,
                deserialized,
                attemptTask,
                retryStart,
                activity: null,
                MessagingTelemetry.UnknownContract,
                messagingSystem: null,
                state: null,
                stopToken);
        }

        return ProcessDeliveryRetryLoopAsync(
            binding,
            transportMessage,
            contract,
            deserialized,
            activity: null,
            MessagingTelemetry.UnknownContract,
            messagingSystem: null,
            state: null,
            stopToken);
    }

    private async Task RejectAndThrowAsync(
        EndpointBinding binding,
        TransportMessage transportMessage,
        string reasonCode,
        string exceptionMessage,
        string contractTag,
        string? messagingSystem,
        int attempts,
        CancellationToken stopToken)
    {
        throw await RejectAsync(binding, transportMessage, reasonCode, exceptionMessage, contractTag, messagingSystem, attempts, stopToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Consume pipeline with immediate retry, delayed redelivery, and dead-letter observers (tech-design-p6-p9 §2.2, §R1.4).
    /// Completing normally acknowledges the delivery; throwing dead-letters it; <see cref="OperationCanceledException"/>
    /// on the stop token abandons it.
    /// </summary>
    private async Task ProcessDeliveryAsync(
        EndpointBinding binding,
        TransportMessage transportMessage,
        Activity? activity,
        string contractTag,
        string? messagingSystem,
        DeliveryState? state,
        CancellationToken stopToken)
    {
        var envelope = transportMessage.Envelope;

        // Step 0: envelope, content type, contract, and payload validation. Failures are never retried or redelivered.
        if (!EnvelopeValidation.IsValidIncoming(envelope, _config.MaxMessageBodyBytes))
        {
            throw await RejectAsync(binding, transportMessage, "envelope-invalid", "Message envelope failed validation.", contractTag, messagingSystem, state?.Attempts ?? 0, stopToken).ConfigureAwait(false);
        }

        if (!EnvelopeValidation.IsContentTypeMatch(envelope.ContentType, _config.Serializer.ContentType))
        {
            throw await RejectAsync(binding, transportMessage, "content-type-mismatch", "Message content type is not supported.", contractTag, messagingSystem, state?.Attempts ?? 0, stopToken).ConfigureAwait(false);
        }

        if (!binding.TryResolveContract(envelope.MessageType, envelope.SchemaVersion, out var contract))
        {
            throw await RejectAsync(binding, transportMessage, "contract-not-allowed", "Message contract is not registered for this endpoint.", contractTag, messagingSystem, state?.Attempts ?? 0, stopToken).ConfigureAwait(false);
        }

        var deserialized = TryDeserialize(envelope, contract.ClrType, out var nullResult);
        if (deserialized is null)
        {
            throw await RejectAsync(
                binding,
                transportMessage,
                nullResult ? "deserialization-null" : "deserialization-failed",
                "Message payload could not be deserialized.",
                contractTag,
                messagingSystem,
                state?.Attempts ?? 0,
                stopToken).ConfigureAwait(false);
        }

        await ProcessDeliveryRetryLoopAsync(
            binding,
            transportMessage,
            contract,
            deserialized,
            activity,
            contractTag,
            messagingSystem,
            state,
            stopToken).ConfigureAwait(false);
    }

    private async Task AwaitFirstAttemptAndRetryLoopAsync(
        EndpointBinding binding,
        TransportMessage transportMessage,
        BoundMessageContract contract,
        object deserialized,
        Task firstAttemptTask,
        long retryStart,
        Activity? activity,
        string contractTag,
        string? messagingSystem,
        DeliveryState? state,
        CancellationToken stopToken)
    {
        Exception attemptFailure;
        try
        {
            await firstAttemptTask.ConfigureAwait(false);
            return;
        }
        catch (OperationCanceledException) when (stopToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex) when (IsSimulatedCrash(ex))
        {
            LogConsumerFaulted(transportMessage, ex);
            throw;
        }
        catch (Exception ex)
        {
            attemptFailure = ex;
        }

        if (await HandleAttemptFailureAsync(
            binding,
            transportMessage,
            contract.Id,
            attempt: 1,
            attemptFailure,
            retryStart,
            activity,
            contractTag,
            messagingSystem,
            state,
            stopToken).ConfigureAwait(false))
        {
            return;
        }

        await ProcessDeliveryRetryLoopCoreAsync(
            binding,
            transportMessage,
            contract,
            deserialized,
            startAttempt: 2,
            retryStart,
            activity,
            contractTag,
            messagingSystem,
            state,
            stopToken).ConfigureAwait(false);
    }

    private Task ProcessDeliveryRetryLoopAsync(
        EndpointBinding binding,
        TransportMessage transportMessage,
        BoundMessageContract contract,
        object deserialized,
        Activity? activity,
        string contractTag,
        string? messagingSystem,
        DeliveryState? state,
        CancellationToken stopToken) =>
        ProcessDeliveryRetryLoopCoreAsync(
            binding,
            transportMessage,
            contract,
            deserialized,
            startAttempt: 1,
            retryStart: binding.HasImmediateRetries ? _timeProvider.GetTimestamp() : 0L,
            activity,
            contractTag,
            messagingSystem,
            state,
            stopToken);

    private async Task ProcessDeliveryRetryLoopCoreAsync(
        EndpointBinding binding,
        TransportMessage transportMessage,
        BoundMessageContract contract,
        object deserialized,
        int startAttempt,
        long retryStart,
        Activity? activity,
        string contractTag,
        string? messagingSystem,
        DeliveryState? state,
        CancellationToken stopToken)
    {
        var envelope = transportMessage.Envelope;
        for (var attempt = startAttempt; ; attempt++)
        {
            if (state is not null)
            {
                state.Attempts = attempt;
            }

            // NIT2: every attempt after the first consumes a freshly deserialized instance (the consumer may have mutated the previous one).
            if (attempt > 1)
            {
                if (TryDeserialize(envelope, contract.ClrType, out var nullResult) is not { } nextDeserialized)
                {
                    throw await RejectAsync(
                        binding,
                        transportMessage,
                        nullResult ? "deserialization-null" : "deserialization-failed",
                        "Message payload could not be deserialized.",
                        contractTag,
                        messagingSystem,
                        attempt,
                        stopToken).ConfigureAwait(false);
                }

                deserialized = nextDeserialized;
            }

            Exception attemptFailure;
            CancellationTokenSource? timeoutCts = null;
            CancellationTokenSource? linkedCts = null;
            var attemptToken = stopToken;
            if (binding.AttemptTimeout is { } attemptTimeout)
            {
                // NIT2: the timeout only cancels the consumer token; there is no Task.WhenAny race with the consumer task.
                timeoutCts = new CancellationTokenSource(attemptTimeout, _timeProvider);
                linkedCts = CancellationTokenSource.CreateLinkedTokenSource(stopToken, timeoutCts.Token);
                attemptToken = linkedCts.Token;
            }

            try
            {
                await InvokeAttemptAsync(
                    binding,
                    transportMessage,
                    contract.Invoker,
                    deserialized,
                    new DeliveryInfo(transportMessage.DeliveryCount, transportMessage.RedeliveryCount, attempt),
                    attemptToken,
                    stopToken).ConfigureAwait(false);
                return;
            }
            catch (OperationCanceledException) when (stopToken.IsCancellationRequested)
            {
                // Step 3: shutdown abandons the delivery regardless of retry configuration.
                throw;
            }
            catch (Exception ex) when (IsSimulatedCrash(ex))
            {
                // Step 3: the crash-before-ACK test seam is rethrown unchanged and never retried.
                LogConsumerFaulted(transportMessage, ex);
                throw;
            }
            catch (OperationCanceledException) when (timeoutCts is { IsCancellationRequested: true })
            {
                // Step 4: AttemptTimeout is a transient timeout.
                attemptFailure = new TimeoutException("The consume attempt exceeded the configured AttemptTimeout.");
            }
            catch (Exception ex)
            {
                attemptFailure = ex;
            }
            finally
            {
                linkedCts?.Dispose();
                timeoutCts?.Dispose();
            }

            if (await HandleAttemptFailureAsync(
                binding,
                transportMessage,
                contract.Id,
                attempt,
                attemptFailure,
                retryStart,
                activity,
                contractTag,
                messagingSystem,
                state,
                stopToken).ConfigureAwait(false))
            {
                return;
            }
        }
    }

    private async Task<bool> HandleAttemptFailureAsync(
        EndpointBinding binding,
        TransportMessage transportMessage,
        MessageContractId contractId,
        int attempt,
        Exception attemptFailure,
        long retryStart,
        Activity? activity,
        string contractTag,
        string? messagingSystem,
        DeliveryState? state,
        CancellationToken stopToken)
    {
        var envelope = transportMessage.Envelope;
        var transportName = binding.Endpoint.TransportName;
        var endpointName = binding.Endpoint.Name;

        // Step 5: permanent failures are dead-lettered immediately.
        if (Classify(attemptFailure, transportName, endpointName) == ErrorDisposition.Permanent)
        {
            LogConsumerFaulted(transportMessage, attemptFailure);
            await NotifyDeadLetterAsync(binding, transportMessage, contractId, DeadLetterReason.PermanentFailure, attemptFailure, attempt, contractTag, messagingSystem, stopToken).ConfigureAwait(false);
            ExceptionDispatchInfo.Throw(attemptFailure);
        }

        // Step 6: transient failures are retried immediately (bounded by MaxRetryBudget and the hard attempt limit).
        var retryDelay = GetRetryDelay(binding, attempt, attemptFailure, transportMessage);
        if (retryDelay is { } delay)
        {
            // Overflow-safe budget check (R1.4): the next delay plus the next attempt's AttemptTimeout must fit in the remaining budget.
            // GetRetryDelay caps delay at 30 s, so delay + AttemptTimeout (<= 10 min) cannot overflow.
            var elapsed = _timeProvider.GetElapsedTime(retryStart);
            var nextAttemptCost = delay + (binding.AttemptTimeout ?? TimeSpan.Zero);
            if (nextAttemptCost > _config.MaxRetryBudget - elapsed)
            {
                SafeLog(() => MessagingRuntimeLog.RetryBudgetExhausted(
                    _logger,
                    transportName,
                    endpointName,
                    envelope.MessageId,
                    attempt,
                    (long)_config.MaxRetryBudget.TotalSeconds));
            }
            else
            {
                SafeLog(() => MessagingRuntimeLog.RetryingMessage(
                    _logger,
                    transportName,
                    endpointName,
                    envelope.MessageId,
                    envelope.MessageType,
                    attempt,
                    attemptFailure.GetType().FullName,
                    (long)delay.TotalMilliseconds));
                _telemetry.RecordRetry(transportName, endpointName, contractTag, messagingSystem, attemptFailure);
                MessagingTelemetry.RecordRetryEvent(activity, attempt, attemptFailure);

                // Cancellation of the stop token throws OperationCanceledException here, which abandons the delivery.
                var delayTask = Task.Delay(delay, _timeProvider, stopToken);
                TestHooks?.OnRetryDelayArmed?.Invoke(delay);
                await delayTask.ConfigureAwait(false);
                return false;
            }
        }

        // Step 7: delayed redelivery when the endpoint provisions redelivery intervals.
        if (binding.RedeliveryPolicy is { } redeliveryPolicy
            && GetRedeliveryDelay(binding, redeliveryPolicy, transportMessage, attemptFailure) is { } redeliveryDelay)
        {
            if (_transportSnapshot.TryGetValue(transportName, out var transport) && transport is ITransportRedeliveryScheduler scheduler)
            {
                var nextCount = transportMessage.RedeliveryCount + 1;
                try
                {
                    await scheduler.ScheduleRedelivery(transportMessage, redeliveryDelay, nextCount, stopToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (stopToken.IsCancellationRequested)
                {
                    // NIT1: shutdown while scheduling abandons the delivery instead of dead-lettering it.
                    throw;
                }
                catch (Exception scheduleFailure)
                {
                    LogConsumerFaulted(transportMessage, attemptFailure);
                    SafeLog(() => MessagingRuntimeLog.RedeliveryScheduleFailed(
                        _logger,
                        transportName,
                        endpointName,
                        envelope.MessageId,
                        scheduleFailure.GetType().FullName));
                    await NotifyDeadLetterAsync(binding, transportMessage, contractId, DeadLetterReason.RedeliveryFailed, attemptFailure, attempt, contractTag, messagingSystem, stopToken).ConfigureAwait(false);
                    throw new MessagingException("Delayed redelivery could not be scheduled.");
                }

                if (state is not null)
                {
                    state.Redelivered = true;
                }

                var failureType = attemptFailure.GetType().FullName;
                SafeLog(() => MessagingRuntimeLog.RedeliveryScheduled(
                    _logger,
                    transportName,
                    endpointName,
                    envelope.MessageId,
                    nextCount,
                    (long)redeliveryDelay.TotalMilliseconds,
                    failureType));
                _telemetry.RecordRedelivery(transportName, endpointName, contractTag, messagingSystem, attemptFailure);
                return true;
            }
        }

        // Step 8: retries and redeliveries exhausted.
        LogConsumerFaulted(transportMessage, attemptFailure);
        await NotifyDeadLetterAsync(binding, transportMessage, contractId, DeadLetterReason.RetriesExhausted, attemptFailure, attempt, contractTag, messagingSystem, stopToken).ConfigureAwait(false);
        ExceptionDispatchInfo.Throw(attemptFailure);
        return true;
    }

    private object? TryDeserialize(MessageEnvelope envelope, Type clrType, out bool nullResult)
    {
        nullResult = false;
        object? deserialized;
        try
        {
            deserialized = _config.Serializer.Deserialize(envelope.Body, clrType);
        }
        catch
        {
            return null;
        }

        nullResult = deserialized is null;
        return deserialized;
    }

    private async Task<MessageRejectedException> RejectAsync(
        EndpointBinding binding,
        TransportMessage transportMessage,
        string reasonCode,
        string exceptionMessage,
        string contractTag,
        string? messagingSystem,
        int attempts,
        CancellationToken stopToken)
    {
        SafeLog(() => MessagingRuntimeLog.MessageRejected(_logger, transportMessage.TransportName, transportMessage.EndpointName, reasonCode));
        var rejection = new MessageRejectedException(exceptionMessage);
        var envelope = transportMessage.Envelope;

        // Identifiers from an envelope that failed validation are only forwarded when within the envelope metadata limits.
        var messageType = envelope.MessageType is { Length: > 0 and <= EnvelopeValidation.MaxMessageTypeLength } type ? type : string.Empty;
        var contract = new MessageContractId(messageType, envelope.SchemaVersion);
        await NotifyDeadLetterAsync(binding, transportMessage, contract, DeadLetterReason.Rejected, rejection, attempts, contractTag, messagingSystem, stopToken).ConfigureAwait(false);
        return rejection;
    }

    private Task InvokeAttemptAsync(
        EndpointBinding binding,
        TransportMessage transportMessage,
        IConsumerInvoker invoker,
        object message,
        DeliveryInfo delivery,
        CancellationToken attemptToken,
        CancellationToken stopToken)
    {
        // Step 1: every attempt runs in a new DI scope (new inbox transaction) with a new ConsumeContext.
        var envelope = transportMessage.Envelope;
        AsyncServiceScope scope;
        try
        {
            scope = _scopeFactory.CreateAsyncScope();
        }
        catch (Exception ex)
        {
            return Task.FromException(ex);
        }

        ConsumeContext consumeContext;
        try
        {
            consumeContext = invoker.CreateContext(
                message,
                envelope,
                publishEndpoint: null,
                sendEndpointProvider: null,
                delivery,
                attemptToken);

            if (consumeContext is IRuntimeAttemptContext attemptContext)
            {
                attemptContext.InitializeAttempt(this, transportMessage, scope.ServiceProvider);
            }

            var middlewareTypes = _effectiveMiddlewareTypes;
            Task invokeTask;
            if (middlewareTypes.Length == 0)
            {
                var consumer = scope.ServiceProvider.GetRequiredService(binding.ConsumerType);
                invokeTask = invoker.InvokeAsync(consumer, consumeContext);
            }
            else
            {
                var middlewareContext = new ConsumeMiddlewareContext(
                    consumeContext,
                    binding.ConsumerType,
                    transportMessage.EndpointName,
                    transportMessage.TransportName,
                    scope.ServiceProvider);

                invokeTask = new MiddlewareRunner(
                    middlewareTypes,
                    middlewareContext,
                    binding.ConsumerType,
                    invoker,
                    consumeContext).Run();
            }

            if (!invokeTask.IsCompletedSuccessfully)
            {
                return AwaitInvokeDisposeAndFlushAsync(scope, consumeContext, invokeTask, transportMessage, stopToken);
            }
        }
        catch (Exception ex)
        {
            return DisposeScopeAndRethrowAsync(scope, ex);
        }

        try
        {
            var disposeVt = scope.DisposeAsync();
            if (!disposeVt.IsCompletedSuccessfully)
            {
                return AwaitDisposeAndFlushAsync(disposeVt, consumeContext, transportMessage, stopToken);
            }

            if (consumeContext is IBufferedResponseContext { ResponseBuffer: { } bufferedResponse })
            {
                return FlushBufferedResponseAsync(transportMessage, bufferedResponse, stopToken);
            }

            return Task.CompletedTask;
        }
        catch (Exception ex)
        {
            return Task.FromException(ex);
        }
    }

    private async Task AwaitInvokeDisposeAndFlushAsync(
        AsyncServiceScope scope,
        ConsumeContext consumeContext,
        Task invokeTask,
        TransportMessage transportMessage,
        CancellationToken stopToken)
    {
        await using (scope.ConfigureAwait(false))
        {
            await invokeTask.ConfigureAwait(false);
        }

        if (consumeContext is IBufferedResponseContext { ResponseBuffer: { } bufferedResponse })
        {
            await FlushBufferedResponseAsync(transportMessage, bufferedResponse, stopToken).ConfigureAwait(false);
        }
    }

    private async Task AwaitDisposeAndFlushAsync(
        ValueTask disposeVt,
        ConsumeContext consumeContext,
        TransportMessage transportMessage,
        CancellationToken stopToken)
    {
        await disposeVt.ConfigureAwait(false);
        if (consumeContext is IBufferedResponseContext { ResponseBuffer: { } bufferedResponse })
        {
            await FlushBufferedResponseAsync(transportMessage, bufferedResponse, stopToken).ConfigureAwait(false);
        }
    }

    private async Task FlushBufferedResponseAsync(
        TransportMessage transportMessage,
        AttemptResponseBuffer bufferedResponse,
        CancellationToken stopToken)
    {
        if (TestHooks?.BeforeSendBufferedResponses is { } beforeSend)
        {
            await beforeSend().ConfigureAwait(false);
        }

        await _requestReply.FlushBufferedResponseAsync(transportMessage, bufferedResponse, stopToken).ConfigureAwait(false);
    }

    private static async Task DisposeScopeAndRethrowAsync(AsyncServiceScope scope, Exception ex)
    {
        await scope.DisposeAsync().ConfigureAwait(false);
        ExceptionDispatchInfo.Throw(ex);
    }

    private ErrorDisposition Classify(Exception failure, string transportName, string endpointName)
    {
        var classifier = _config.ErrorClassifier;
        try
        {
            return classifier.Classify(failure);
        }
        catch (Exception classifierFailure)
        {
            SafeLog(() => MessagingRuntimeLog.ClassifierFailed(
                _logger,
                transportName,
                endpointName,
                classifier.GetType().FullName,
                classifierFailure.GetType().FullName));
            return ErrorDisposition.Permanent;
        }
    }

    private TimeSpan? GetRetryDelay(EndpointBinding binding, int attempt, Exception failure, TransportMessage transportMessage)
    {
        if (attempt >= ReliabilityValidation.MaxMaxAttempts)
        {
            return null;
        }

        var policy = binding.RetryPolicy;
        TimeSpan? delay;
        try
        {
            delay = policy.GetRetryDelay(attempt, failure);
        }
        catch (Exception policyFailure)
        {
            SafeLog(() => MessagingRuntimeLog.RetryPolicyFailed(
                _logger,
                transportMessage.TransportName,
                transportMessage.EndpointName,
                policy.GetType().FullName,
                policyFailure.GetType().FullName));
            return null;
        }

        if (delay is not { } value)
        {
            return null;
        }

        if (value < TimeSpan.Zero || value > ReliabilityValidation.MaxImmediateDelay)
        {
            // Immediate retries are capped at 30 s per delay (use delayed redelivery for longer waits): stop retrying -> step 7/8.
            var reason = value < TimeSpan.Zero ? "delay-negative" : "delay-exceeds-30s";
            SafeLog(() => MessagingRuntimeLog.RetryPolicyFailed(
                _logger,
                transportMessage.TransportName,
                transportMessage.EndpointName,
                policy.GetType().FullName,
                reason));
            return null;
        }

        return value;
    }

    private TimeSpan? GetRedeliveryDelay(EndpointBinding binding, IRedeliveryPolicy policy, TransportMessage transportMessage, Exception failure)
    {
        if (transportMessage.RedeliveryCount >= MaxTransportRedeliveryCount)
        {
            return null;
        }

        TimeSpan? delay;
        try
        {
            delay = policy.GetRedeliveryDelay(transportMessage.RedeliveryCount, failure);
        }
        catch (Exception policyFailure)
        {
            SafeLog(() => MessagingRuntimeLog.RedeliveryPolicyFailed(
                _logger,
                transportMessage.TransportName,
                transportMessage.EndpointName,
                policy.GetType().FullName,
                policyFailure.GetType().FullName));
            return null;
        }

        if (delay is not { } value)
        {
            return null;
        }

        var intervals = binding.Endpoint.RedeliveryIntervals;
        for (var i = 0; i < intervals.Count; i++)
        {
            if (intervals[i] == value)
            {
                return value;
            }
        }

        SafeLog(() => MessagingRuntimeLog.RedeliveryDelayNotProvisioned(
            _logger,
            transportMessage.TransportName,
            transportMessage.EndpointName,
            (long)value.TotalMilliseconds));
        return null;
    }

    private async Task NotifyDeadLetterAsync(
        EndpointBinding binding,
        TransportMessage transportMessage,
        MessageContractId contract,
        DeadLetterReason reason,
        Exception? failure,
        int attempts,
        string contractTag,
        string? messagingSystem,
        CancellationToken stopToken)
    {
        var transportName = binding.Endpoint.TransportName;
        var endpointName = binding.Endpoint.Name;

        // Shutdown wins over dead-lettering: once the stop token is cancelled the delivery is abandoned (OperationCanceledException on the
        // stop token) so the transport redelivers it later, and observers are never told about a dead-letter that did not happen.
        stopToken.ThrowIfCancellationRequested();

        var observers = _observers;
        if (observers.Length == 0)
        {
            _telemetry.RecordDeadLetter(transportName, endpointName, contractTag, messagingSystem, reason, failure);
            return;
        }

        var envelope = transportMessage.Envelope;
        var messageId = envelope.MessageId is { Length: > 0 and <= EnvelopeValidation.MaxMessageIdLength } id ? id : string.Empty;
        var context = new DeadLetterContext(
            transportName,
            endpointName,
            messageId,
            contract,
            reason,
            _config.RecordExceptionType ? failure?.GetType().FullName : null,
            attempts,
            transportMessage.RedeliveryCount);

        // Observers run sequentially in registration order; each is bounded by the stop token and a 5 second timeout.
        foreach (var observer in observers)
        {
            stopToken.ThrowIfCancellationRequested();

            using var timeoutCts = new CancellationTokenSource(DeadLetterObserverTimeout, _timeProvider);
            using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(stopToken, timeoutCts.Token);
            try
            {
                var task = observer.OnDeadLettering(context, linkedCts.Token) ?? Task.CompletedTask;
                if (!task.IsCompleted)
                {
                    // Observe late faults of an observer that ignores its token so they never surface as unobserved exceptions.
                    _ = task.ContinueWith(
                        static t => _ = t.Exception,
                        CancellationToken.None,
                        TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
                        TaskScheduler.Default);
                }

                await task.WaitAsync(linkedCts.Token).ConfigureAwait(false);
            }
            catch (Exception) when (stopToken.IsCancellationRequested)
            {
                throw new OperationCanceledException("ASTER Messaging is stopping; the delivery is abandoned instead of dead-lettered.", stopToken);
            }
            catch (Exception observerFailure)
            {
                var timedOut = timeoutCts.IsCancellationRequested;
                SafeLog(() => MessagingRuntimeLog.DeadLetterObserverFailed(
                    _logger,
                    transportName,
                    endpointName,
                    messageId,
                    observer.GetType().FullName,
                    observerFailure.GetType().FullName,
                    timedOut));
            }
        }

        stopToken.ThrowIfCancellationRequested();
        _telemetry.RecordDeadLetter(transportName, endpointName, contractTag, messagingSystem, reason, failure);
    }

    private void LogConsumerFaulted(TransportMessage transportMessage, Exception failure)
    {
        var envelope = transportMessage.Envelope;
        SafeLog(() => MessagingRuntimeLog.ConsumerFaulted(
            _logger,
            transportMessage.TransportName,
            transportMessage.EndpointName,
            envelope.MessageId,
            envelope.MessageType,
            failure.GetType().FullName));
    }

    private static bool IsSimulatedCrash(Exception exception)
    {
        // SimulatedCrashException is internal to Aster.Messaging.Transport.Abstractions (no IVT to the runtime): recognise it by identity of
        // its assembly and full name only. Production code never constructs or unwraps it.
        var type = exception.GetType();
        return ReferenceEquals(type.Assembly, TransportAbstractionsAssembly)
            && string.Equals(type.FullName, SimulatedCrashTypeName, StringComparison.Ordinal);
    }

    internal string? GetMessagingSystem(string transportName) =>
        _messagingSystems.TryGetValue(transportName, out var system) ? system : null;

    private sealed class DeliveryState
    {
        public int Attempts { get; set; }

        public bool Redelivered { get; set; }
    }

    private sealed class MiddlewareRunner(
        Type[] middlewareTypes,
        ConsumeMiddlewareContext middlewareContext,
        Type consumerType,
        IConsumerInvoker invoker,
        ConsumeContext consumeContext)
    {
        private Func<Task>? _invokeConsumer;
        private Func<Task>?[]? _steps;

        public Task Run() => InvokeStep(0);

        private Task InvokeStep(int index)
        {
            if (index == middlewareTypes.Length)
            {
                return InvokeConsumer();
            }

            var middleware = (IConsumeMiddleware)middlewareContext.Services.GetRequiredService(middlewareTypes[index]);
            return middleware.Invoke(middlewareContext, GetNextDelegate(index + 1));
        }

        private Func<Task> GetNextDelegate(int nextIndex)
        {
            if (nextIndex == middlewareTypes.Length)
            {
                return _invokeConsumer ??= InvokeConsumer;
            }

            var steps = _steps ??= new Func<Task>?[middlewareTypes.Length];
            return steps[nextIndex] ??= new Step(this, nextIndex).Invoke;
        }

        private Task InvokeConsumer()
        {
            var consumer = middlewareContext.Services.GetRequiredService(consumerType);
            return invoker.InvokeAsync(consumer, consumeContext);
        }

        private sealed class Step(MiddlewareRunner runner, int index)
        {
            public Task Invoke() => runner.InvokeStep(index);
        }
    }

    private static void SafeLog(Action logAction)
    {
        try
        {
            logAction();
        }
        catch
        {
            // Logging failures must not interfere with message handling.
        }
    }

    internal sealed class RuntimePublishEndpoint(MessagingRuntime runtime, string transportName) : IPublishEndpoint, IBatchPublishEndpoint
    {
        public Task Publish<TMessage>(TMessage message, PublishOptions? options = null, CancellationToken cancellationToken = default)
            where TMessage : notnull =>
            runtime.PublishAsync(transportName, message, options, allowWhileStopping: false, cancellationToken);

        public Task PublishBatch<TMessage>(
            IReadOnlyList<TMessage> messages,
            Func<TMessage, PublishOptions?>? options = null,
            CancellationToken cancellationToken = default)
            where TMessage : notnull =>
            runtime.PublishBatchAsync(messages, options, transportName, transportSelector: null, allowWhileStopping: false, cancellationToken);
    }

    private sealed class RuntimeSendEndpointProvider(MessagingRuntime runtime, string transportName) : ISendEndpointProvider
    {
        public ValueTask<ISendEndpoint> GetSendEndpoint(EndpointAddress address, CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(address);
            cancellationToken.ThrowIfCancellationRequested();
            return ValueTask.FromResult<ISendEndpoint>(new RuntimeSendEndpoint(runtime, transportName, address.Name));
        }
    }

    private sealed class RuntimeSendEndpoint(MessagingRuntime runtime, string transportName, string destination) : ISendEndpoint
    {
        public Task Send<TMessage>(TMessage message, SendOptions? options = null, CancellationToken cancellationToken = default)
            where TMessage : notnull =>
            runtime.SendAsync(transportName, destination, message, options, allowWhileStopping: false, cancellationToken);
    }

    private sealed class ContextualPublishEndpoint(
        MessagingRuntime runtime,
        string transportName,
        MessageEnvelope parentEnvelope,
        CancellationToken consumeToken) : IPublishEndpoint
    {
        public Task Publish<TMessage>(TMessage message, PublishOptions? options = null, CancellationToken cancellationToken = default)
            where TMessage : notnull
        {
            var effectiveToken = cancellationToken == default ? consumeToken : cancellationToken;
            var merged = MergeOptions(new PublishOptions(), options, parentEnvelope);
            return runtime.PublishAsync(transportName, message, merged, allowWhileStopping: true, effectiveToken);
        }
    }

    private sealed class ContextualSendEndpointProvider(
        MessagingRuntime runtime,
        string transportName,
        MessageEnvelope parentEnvelope,
        CancellationToken consumeToken) : ISendEndpointProvider
    {
        public ValueTask<ISendEndpoint> GetSendEndpoint(EndpointAddress address, CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(address);
            var effectiveToken = cancellationToken == default ? consumeToken : cancellationToken;
            effectiveToken.ThrowIfCancellationRequested();
            return ValueTask.FromResult<ISendEndpoint>(
                new ContextualSendEndpoint(runtime, transportName, address.Name, parentEnvelope, effectiveToken));
        }
    }

    private sealed class ContextualSendEndpoint(
        MessagingRuntime runtime,
        string transportName,
        string destination,
        MessageEnvelope parentEnvelope,
        CancellationToken defaultToken) : ISendEndpoint
    {
        public Task Send<TMessage>(TMessage message, SendOptions? options = null, CancellationToken cancellationToken = default)
            where TMessage : notnull
        {
            var effectiveToken = cancellationToken == default ? defaultToken : cancellationToken;
            var merged = MergeOptions(new SendOptions(), options, parentEnvelope);
            return runtime.SendAsync(transportName, destination, message, merged, allowWhileStopping: true, effectiveToken);
        }
    }

    private static TOptions MergeOptions<TOptions>(TOptions target, TOptions? source, MessageEnvelope parentEnvelope)
        where TOptions : MessageOptions
    {
        target.MessageId = source?.MessageId;
        target.CorrelationId = source?.CorrelationId ?? parentEnvelope.CorrelationId;
        target.CausationId = source?.CausationId ?? parentEnvelope.MessageId;
        target.TenantId = source?.TenantId;
        target.PartitionKey = source?.PartitionKey;

        if (source is not null && source.Headers.Count > 0)
        {
            foreach (var kvp in source.Headers)
            {
                target.Headers[kvp.Key] = kvp.Value;
            }
        }

        return target;
    }
}

internal static class MessagingRuntimeConfigurationExtensions
{
    public static FrozenDictionary<string, string> TransportsMap(this MessagingRuntimeConfiguration config)
    {
        var dict = new Dictionary<string, string>(config.TransportRegistrations.Count, StringComparer.OrdinalIgnoreCase);
        foreach (var reg in config.TransportRegistrations)
        {
            dict[reg.Name] = reg.Name;
        }

        return dict.ToFrozenDictionary(StringComparer.OrdinalIgnoreCase);
    }
}

internal sealed class AsterMessagingHostedService(MessagingRuntime runtime) : IHostedService
{
    public Task StartAsync(CancellationToken cancellationToken) => runtime.StartAsync(cancellationToken);

    public Task StopAsync(CancellationToken cancellationToken) => runtime.StopAsync(cancellationToken);
}

internal static partial class MessagingRuntimeLog
{
    [LoggerMessage(
        EventId = 2001,
        Level = LogLevel.Warning,
        Message = "Incoming message on transport '{TransportName}' endpoint '{EndpointName}' was rejected (reason='{Reason}').")]
    public static partial void MessageRejected(
        ILogger logger,
        string transportName,
        string endpointName,
        string reason);

    [LoggerMessage(
        EventId = 2002,
        Level = LogLevel.Error,
        Message = "Consumer failed processing message '{MessageId}' of type '{MessageType}' on transport '{TransportName}' endpoint '{EndpointName}' (exceptionType='{ExceptionType}').")]
    public static partial void ConsumerFaulted(
        ILogger logger,
        string transportName,
        string endpointName,
        string messageId,
        string messageType,
        string? exceptionType);

    [LoggerMessage(
        EventId = 2003,
        Level = LogLevel.Warning,
        Message = "Cleanup of {Component} '{ComponentName}' failed while disposing ASTER Messaging (exceptionType='{ExceptionType}').")]
    public static partial void DisposeCleanupFailed(
        ILogger logger,
        string component,
        string componentName,
        string? exceptionType);

    [LoggerMessage(
        EventId = 2101,
        Level = LogLevel.Error,
        Message = "Error classifier '{ClassifierType}' failed on transport '{TransportName}' endpoint '{EndpointName}' (exceptionType='{ExceptionType}'); the failure is treated as permanent.")]
    public static partial void ClassifierFailed(
        ILogger logger,
        string transportName,
        string endpointName,
        string? classifierType,
        string? exceptionType);

    [LoggerMessage(
        EventId = 2102,
        Level = LogLevel.Warning,
        Message = "Retrying message '{MessageId}' of type '{MessageType}' on transport '{TransportName}' endpoint '{EndpointName}' after attempt {Attempt} failed (exceptionType='{ExceptionType}', delayMs={DelayMilliseconds}).")]
    public static partial void RetryingMessage(
        ILogger logger,
        string transportName,
        string endpointName,
        string messageId,
        string messageType,
        int attempt,
        string? exceptionType,
        long delayMilliseconds);

    [LoggerMessage(
        EventId = 2103,
        Level = LogLevel.Error,
        Message = "Redelivery policy for transport '{TransportName}' endpoint '{EndpointName}' returned a delay ({DelayMilliseconds} ms) that is not one of the endpoint's provisioned redelivery intervals; the message is dead-lettered instead.")]
    public static partial void RedeliveryDelayNotProvisioned(
        ILogger logger,
        string transportName,
        string endpointName,
        long delayMilliseconds);

    [LoggerMessage(
        EventId = 2104,
        Level = LogLevel.Warning,
        Message = "Dead-letter observer '{ObserverType}' failed for message '{MessageId}' on transport '{TransportName}' endpoint '{EndpointName}' (exceptionType='{ExceptionType}', timedOut={TimedOut}).")]
    public static partial void DeadLetterObserverFailed(
        ILogger logger,
        string transportName,
        string endpointName,
        string messageId,
        string? observerType,
        string? exceptionType,
        bool timedOut);

    [LoggerMessage(
        EventId = 2105,
        Level = LogLevel.Information,
        Message = "Scheduled delayed redelivery {RedeliveryCount} of message '{MessageId}' on transport '{TransportName}' endpoint '{EndpointName}' after {DelayMilliseconds} ms (exceptionType='{ExceptionType}').")]
    public static partial void RedeliveryScheduled(
        ILogger logger,
        string transportName,
        string endpointName,
        string messageId,
        int redeliveryCount,
        long delayMilliseconds,
        string? exceptionType);

    [LoggerMessage(
        EventId = 2106,
        Level = LogLevel.Error,
        Message = "Scheduling delayed redelivery of message '{MessageId}' on transport '{TransportName}' endpoint '{EndpointName}' failed (exceptionType='{ExceptionType}'); the message is dead-lettered.")]
    public static partial void RedeliveryScheduleFailed(
        ILogger logger,
        string transportName,
        string endpointName,
        string messageId,
        string? exceptionType);

    [LoggerMessage(
        EventId = 2107,
        Level = LogLevel.Error,
        Message = "Retry policy '{PolicyType}' produced no usable delay on transport '{TransportName}' endpoint '{EndpointName}' (reason='{Reason}'); immediate retries are stopped.")]
    public static partial void RetryPolicyFailed(
        ILogger logger,
        string transportName,
        string endpointName,
        string? policyType,
        string? reason);

    [LoggerMessage(
        EventId = 2108,
        Level = LogLevel.Warning,
        Message = "Immediate retries of message '{MessageId}' on transport '{TransportName}' endpoint '{EndpointName}' stopped after attempt {Attempt} because the next delay would exceed MaxRetryBudget ({BudgetSeconds} s).")]
    public static partial void RetryBudgetExhausted(
        ILogger logger,
        string transportName,
        string endpointName,
        string messageId,
        int attempt,
        long budgetSeconds);

    [LoggerMessage(
        EventId = 2109,
        Level = LogLevel.Error,
        Message = "Redelivery policy '{PolicyType}' failed on transport '{TransportName}' endpoint '{EndpointName}' (exceptionType='{ExceptionType}'); the message is dead-lettered.")]
    public static partial void RedeliveryPolicyFailed(
        ILogger logger,
        string transportName,
        string endpointName,
        string? policyType,
        string? exceptionType);

    [LoggerMessage(
        EventId = 2190,
        Level = LogLevel.Warning,
        Message = "Batch publish on transport '{TransportName}' partially failed ({FailureCount} of {TotalCount} items failed).")]
    public static partial void BatchPublishPartiallyFailed(
        ILogger logger,
        string transportName,
        int failureCount,
        int totalCount);
}
