using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Diagnostics;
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
        IPublishEndpoint publishEndpoint,
        ISendEndpointProvider sendEndpointProvider,
        CancellationToken cancellationToken);

    Task InvokeAsync(object consumer, ConsumeContext context);
}

internal sealed class ConsumerInvoker<TConsumer, TMessage> : IConsumerInvoker
    where TConsumer : IConsumer<TMessage>
{
    public ConsumeContext CreateContext(
        object message,
        MessageEnvelope envelope,
        IPublishEndpoint publishEndpoint,
        ISendEndpointProvider sendEndpointProvider,
        CancellationToken cancellationToken) =>
        new DefaultConsumeContext<TMessage>(
            (TMessage)message,
            envelope,
            publishEndpoint,
            sendEndpointProvider,
            cancellationToken);

    public Task InvokeAsync(object consumer, ConsumeContext context) =>
        ((TConsumer)consumer).Consume((ConsumeContext<TMessage>)context);
}

internal sealed class DefaultConsumeContext<TMessage> : ConsumeContext<TMessage>
{
    public DefaultConsumeContext(
        TMessage message,
        MessageEnvelope envelope,
        IPublishEndpoint publishEndpoint,
        ISendEndpointProvider sendEndpointProvider,
        CancellationToken cancellationToken)
    {
        Message = message;
        Envelope = envelope;
        PublishEndpoint = publishEndpoint;
        SendEndpointProvider = sendEndpointProvider;
        CancellationToken = cancellationToken;
    }

    public override TMessage Message { get; }

    public override MessageEnvelope Envelope { get; }

    public override CancellationToken CancellationToken { get; }

    public override IPublishEndpoint PublishEndpoint { get; }

    public override ISendEndpointProvider SendEndpointProvider { get; }
}

internal sealed record EndpointBinding(
    EndpointDefinition Endpoint,
    Type ConsumerType,
    FrozenSet<MessageContractId> AllowedContracts,
    FrozenDictionary<MessageContractId, IConsumerInvoker> Invokers);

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
}

internal sealed class MessagingRuntime
    : IMessageBusProvider, ITransportEnvelopePublisher, IMessageEnvelopeFactory, IMessageBusState, IAsyncDisposable, IDisposable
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

    private RuntimeState _state = RuntimeState.Created;
    private CancellationTokenSource? _startCts;
    private TaskCompletionSource? _startCompletedTcs;
    private Type[] _effectiveMiddlewareTypes = [];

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

    public TransportHealth GetTransportHealth(string transportName) =>
        throw new NotImplementedException("Planned: w1-runtime");

    internal MessagingRuntimeTestHooks? TestHooks { get; set; }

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

    private static async Task<TransportPublishResult> ExecuteEnvelopePublishAsync(
        string transportName,
        IMessageTransport transport,
        MessageEnvelope envelope,
        CancellationToken cancellationToken)
    {
        try
        {
            return await transport.Publisher.Publish(envelope, cancellationToken).ConfigureAwait(false);
        }
        catch (InvalidOperationException ex)
        {
            throw new TransportUnavailableException(
                $"Transport '{transportName}' is not currently ready to accept publish operations.",
                ex);
        }
    }

    private static async Task<TransportPublishResult> ExecuteEnvelopeSendAsync(
        string transportName,
        IMessageTransport transport,
        string destination,
        MessageEnvelope envelope,
        CancellationToken cancellationToken)
    {
        try
        {
            return await transport.Publisher.Send(envelope, destination, cancellationToken).ConfigureAwait(false);
        }
        catch (InvalidOperationException ex)
        {
            throw new TransportUnavailableException(
                $"Transport '{transportName}' is not currently ready to accept send operations.",
                ex);
        }
    }

    public IPublishEndpoint GetPublishEndpoint(string transportName)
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

            _state = RuntimeState.Starting;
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
            }

            // 3. Provision all endpoints.
            foreach (var binding in _config.EndpointBindings)
            {
                ThrowIfStopRequestedDuringStart();
                var transport = _transports[binding.Endpoint.TransportName];
                await transport.Provisioner.Provision(binding.Endpoint, startToken).ConfigureAwait(false);
            }

            // 4. Create and start all consumers (dispatch waits on _startedGate until runtime reaches Started).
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

                _state = RuntimeState.Started;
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
            foreach (var consumer in createdConsumers)
            {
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
                    _state = RuntimeState.Stopped;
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
                _state = RuntimeState.Stopped;
                _startedGate.TrySetCanceled(CancellationToken.None);
                return;
            }

            if (_state == RuntimeState.Starting)
            {
                // Do not mark transports stopped before Start finishes; cancel the linked Start token and await Start rollback.
                _state = RuntimeState.Stopping;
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
                _state = RuntimeState.Stopping;
                consumersToStop = _consumers.Where(c => _stoppedConsumers.Add(c)).ToArray();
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
                _state = RuntimeState.Stopped;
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

            _state = RuntimeState.Disposed;
            startCtsToCancel = _startCts;
            consumers = _consumers.ToArray();
            transports = _transports.ToArray();
        }

        TryCancelStart(startCtsToCancel);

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

    internal async Task PublishAsync<TMessage>(
        string transportName,
        TMessage message,
        PublishOptions? options,
        bool allowWhileStopping,
        CancellationToken cancellationToken)
        where TMessage : notnull
    {
        ArgumentNullException.ThrowIfNull(message);

        var transport = GetTransportForPublish(transportName, allowWhileStopping);
        var envelope = BuildOutgoingEnvelope(message, options, transport.Capabilities.MaxHeaderCount);

        var result = await transport.Publisher.Publish(envelope, cancellationToken).ConfigureAwait(false);
        if (!result.Confirmed)
        {
            throw new MessagingException(result.Reason ?? "Message publish was not confirmed by the transport.");
        }
    }

    internal async Task SendAsync<TMessage>(
        string transportName,
        string destination,
        TMessage message,
        SendOptions? options,
        bool allowWhileStopping,
        CancellationToken cancellationToken)
        where TMessage : notnull
    {
        ArgumentNullException.ThrowIfNull(message);

        var transport = GetTransportForPublish(transportName, allowWhileStopping);
        var envelope = BuildOutgoingEnvelope(message, options, transport.Capabilities.MaxHeaderCount);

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
        }
    }

    private MessageEnvelope BuildOutgoingEnvelope(object message, MessageOptions? options, int? transportMaxHeaders)
    {
        var runtimeType = message.GetType();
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

        var body = _config.Serializer.Serialize(message, runtimeType);
        var nowUtc = _timeProvider.GetUtcNow();
        var messageId = options?.MessageId ?? GenerateMessageId(nowUtc);

        var activity = Activity.Current;
        string? traceParent = null;
        string? traceState = null;
        if (activity is { IdFormat: ActivityIdFormat.W3C })
        {
            traceParent = activity.Id;
            if (!string.IsNullOrEmpty(activity.TraceStateString))
            {
                traceState = activity.TraceStateString;
            }
        }

        var initialCapacity = (options?.Headers.Count ?? 0) + (traceState is not null ? 1 : 0);
        var headersCopy = new Dictionary<string, string>(initialCapacity, StringComparer.Ordinal);
        if (options is not null && options.Headers.Count > 0)
        {
            foreach (var kvp in options.Headers)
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

                headersCopy[kvp.Key] = kvp.Value;
            }
        }

        if (traceState is not null)
        {
            headersCopy["tracestate"] = traceState;
        }

        var envelope = new MessageEnvelope(
            MessageId: messageId,
            MessageType: contractId.Value.Name,
            SchemaVersion: contractId.Value.Version,
            ContentType: _config.Serializer.ContentType,
            CreatedAtUtc: nowUtc,
            CorrelationId: options?.CorrelationId,
            CausationId: options?.CausationId,
            TraceParent: traceParent,
            TenantId: options?.TenantId,
            PartitionKey: options?.PartitionKey,
            Headers: headersCopy,
            Body: body);

        EnvelopeValidation.ValidateOutgoing(envelope, _config.MaxMessageBodyBytes, transportMaxHeaders);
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

    private async Task HandleIncomingAsync(EndpointBinding binding, TransportMessage transportMessage, CancellationToken cancellationToken)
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

        var envelope = transportMessage.Envelope;

        if (!EnvelopeValidation.IsValidIncoming(envelope, _config.MaxMessageBodyBytes))
        {
            SafeLog(() => MessagingRuntimeLog.MessageRejected(_logger, transportMessage.TransportName, transportMessage.EndpointName, "envelope-invalid"));
            throw new MessageRejectedException("Message envelope failed validation.");
        }

        if (!EnvelopeValidation.IsContentTypeMatch(envelope.ContentType, _config.Serializer.ContentType))
        {
            SafeLog(() => MessagingRuntimeLog.MessageRejected(_logger, transportMessage.TransportName, transportMessage.EndpointName, "content-type-mismatch"));
            throw new MessageRejectedException("Message content type is not supported.");
        }

        var contractId = new MessageContractId(envelope.MessageType, envelope.SchemaVersion);
        if (!_config.Registry.TryGetByName(contractId.Name, contractId.Version, out var contract)
            || !binding.AllowedContracts.Contains(contractId)
            || !binding.Invokers.TryGetValue(contractId, out var invoker))
        {
            SafeLog(() => MessagingRuntimeLog.MessageRejected(_logger, transportMessage.TransportName, transportMessage.EndpointName, "contract-not-allowed"));
            throw new MessageRejectedException("Message contract is not registered for this endpoint.");
        }

        object deserialized;
        try
        {
            deserialized = _config.Serializer.Deserialize(envelope.Body, contract.ClrType);
        }
        catch
        {
            SafeLog(() => MessagingRuntimeLog.MessageRejected(_logger, transportMessage.TransportName, transportMessage.EndpointName, "deserialization-failed"));
            throw new MessageRejectedException("Message payload could not be deserialized.");
        }

        if (deserialized is null)
        {
            SafeLog(() => MessagingRuntimeLog.MessageRejected(_logger, transportMessage.TransportName, transportMessage.EndpointName, "deserialization-null"));
            throw new MessageRejectedException("Message payload could not be deserialized.");
        }

        var scope = _scopeFactory.CreateAsyncScope();
        await using (scope.ConfigureAwait(false))
        {
            var contextualPublish = new ContextualPublishEndpoint(this, transportMessage.TransportName, envelope, cancellationToken);
            var contextualSendProvider = new ContextualSendEndpointProvider(this, transportMessage.TransportName, envelope, cancellationToken);
            var consumeContext = invoker.CreateContext(
                deserialized,
                envelope,
                contextualPublish,
                contextualSendProvider,
                cancellationToken);

            try
            {
                var middlewareTypes = _effectiveMiddlewareTypes;
                if (middlewareTypes.Length == 0)
                {
                    var consumer = scope.ServiceProvider.GetRequiredService(binding.ConsumerType);
                    await invoker.InvokeAsync(consumer, consumeContext).ConfigureAwait(false);
                }
                else
                {
                    var middlewareContext = new ConsumeMiddlewareContext(
                        consumeContext,
                        binding.ConsumerType,
                        transportMessage.EndpointName,
                        transportMessage.TransportName,
                        scope.ServiceProvider);

                    await InvokeMiddlewarePipelineAsync(
                        middlewareTypes,
                        0,
                        middlewareContext,
                        binding.ConsumerType,
                        invoker,
                        consumeContext).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                SafeLog(() => MessagingRuntimeLog.ConsumerFaulted(
                    _logger,
                    transportMessage.TransportName,
                    transportMessage.EndpointName,
                    envelope.MessageId,
                    envelope.MessageType,
                    ex.GetType().FullName));
                throw;
            }
        }
    }

    private static Task InvokeMiddlewarePipelineAsync(
        Type[] middlewareTypes,
        int index,
        ConsumeMiddlewareContext middlewareContext,
        Type consumerType,
        IConsumerInvoker invoker,
        ConsumeContext consumeContext)
    {
        if (index == middlewareTypes.Length)
        {
            var consumer = middlewareContext.Services.GetRequiredService(consumerType);
            return invoker.InvokeAsync(consumer, consumeContext);
        }

        var middleware = (IConsumeMiddleware)middlewareContext.Services.GetRequiredService(middlewareTypes[index]);
        return middleware.Invoke(
            middlewareContext,
            () => InvokeMiddlewarePipelineAsync(
                middlewareTypes,
                index + 1,
                middlewareContext,
                consumerType,
                invoker,
                consumeContext));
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

    private sealed class RuntimePublishEndpoint(MessagingRuntime runtime, string transportName) : IPublishEndpoint
    {
        public Task Publish<TMessage>(TMessage message, PublishOptions? options = null, CancellationToken cancellationToken = default)
            where TMessage : notnull =>
            runtime.PublishAsync(transportName, message, options, allowWhileStopping: false, cancellationToken);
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
}
