using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using Aster.Messaging.Transport;
using Microsoft.Extensions.Logging;

namespace Aster.Messaging.RequestReply;

internal interface IBufferedResponseContext
{
    AttemptResponseBuffer? ResponseBuffer { get; }
}

internal sealed class AttemptResponseBuffer
{
    public AttemptResponseBuffer(string replyTo, MessageEnvelope envelope, string contractTag)
    {
        ReplyTo = replyTo;
        Envelope = envelope;
        ContractTag = contractTag;
    }

    public string ReplyTo { get; }

    public MessageEnvelope Envelope { get; }

    public string ContractTag { get; }
}

internal sealed class RequestReplyCoordinator : IDisposable
{
    public const int MaxPendingRequests = 10_000;
    private static readonly TimeSpan FaultWatchPeriod = TimeSpan.FromMilliseconds(100);

    private readonly MessagingRuntime _runtime;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger _logger;
    private readonly MessagingTelemetry _telemetry;
    private readonly FrozenDictionary<string, TransportReplyState> _replyStates;
    private readonly ConcurrentDictionary<string, PendingRequest> _pending = new(StringComparer.Ordinal);
    private readonly CancellationTokenSource _stopCts = new();
    private readonly CancellationToken _stopToken;
    private readonly object _timerGate = new();
    private readonly Counter<long>? _lateResponsesCounter;
    private readonly Counter<long>? _replyFailuresCounter;

    private int _pendingCount;
    private ITimer? _faultWatchTimer;
    private bool _stoppingOrDisposed;
    private bool _disposed;

    public RequestReplyCoordinator(
        MessagingRuntime runtime,
        MessagingRuntimeConfiguration config,
        TimeProvider timeProvider,
        ILogger logger,
        MessagingTelemetry telemetry)
    {
        _runtime = runtime;
        _timeProvider = timeProvider;
        _logger = logger;
        _telemetry = telemetry;
        _stopToken = _stopCts.Token;

        if (telemetry.Meter is { } meter)
        {
            _lateResponsesCounter = meter.CreateCounter<long>(
                "aster.messaging.request.late_responses",
                "{message}",
                "Number of late or unmatched request/reply responses discarded.");
            _replyFailuresCounter = meter.CreateCounter<long>(
                "aster.messaging.request.reply_failures",
                "{message}",
                "Number of buffered request/reply responses that failed to send after pipeline completion.");
        }

        if (config.RequestClients.Count == 0)
        {
            _replyStates = FrozenDictionary<string, TransportReplyState>.Empty;
            return;
        }

        var grouped = new Dictionary<string, HashSet<MessageContractId>>(StringComparer.OrdinalIgnoreCase);
        foreach (var rc in config.RequestClients)
        {
            telemetry.AddKnownDestination(rc.Destination);
            if (!grouped.TryGetValue(rc.TransportName, out var contracts))
            {
                contracts = new HashSet<MessageContractId>();
                grouped[rc.TransportName] = contracts;
            }

            contracts.Add(rc.ResponseContractId);
        }

        var states = new Dictionary<string, TransportReplyState>(grouped.Count, StringComparer.OrdinalIgnoreCase);
        foreach (var (transportName, responseContracts) in grouped)
        {
            var replyEndpointName = RequestReplyAddressValidator.ReplyAddressPrefix + Guid.NewGuid().ToString("N");
            states[transportName] = new TransportReplyState(
                transportName,
                replyEndpointName,
                responseContracts.ToFrozenSet());
        }

        _replyStates = states.ToFrozenDictionary(StringComparer.OrdinalIgnoreCase);
    }

    public CancellationToken StopToken => _stopToken;

    public void ValidateTransportCapability(string transportName, IMessageTransport transport)
    {
        if (!_replyStates.TryGetValue(transportName, out var state))
        {
            return;
        }

        if (!transport.Capabilities.TemporaryEndpoints)
        {
            throw new UnsupportedTransportCapabilityException(
                $"Transport '{transportName}' does not support temporary endpoints required for request/reply clients.");
        }

        state.SetTransport(transport);
    }

    public async Task ProvisionAndStartReplyConsumersAsync(
        IReadOnlyDictionary<string, IMessageTransport> transports,
        List<ITransportConsumer> runtimeConsumers,
        List<ITransportConsumer> createdConsumers,
        object gate,
        CancellationToken cancellationToken)
    {
        foreach (var state in _replyStates.Values)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var transport = transports[state.TransportName];
            var definition = new EndpointDefinition(
                Name: state.ReplyEndpointName,
                TransportName: state.TransportName,
                MessageTypes: state.AllowedResponseContracts.ToArray(),
                PrefetchCount: null,
                ConcurrentMessageLimit: transport.Capabilities.ConcurrentConsumers ? 4 : 1,
                Durable: false)
            {
                Temporary = true,
            };

            state.Definition = definition;
            await transport.Provisioner.Provision(definition, cancellationToken).ConfigureAwait(false);

            // P2-6: Start each reply consumer immediately after provisioning its temporary endpoint and before regular consumers.
            cancellationToken.ThrowIfCancellationRequested();
            var consumer = transport.CreateConsumer(
                definition,
                (msg, ct) => HandleReplyIncomingAsync(state, msg, ct));

            lock (gate)
            {
                runtimeConsumers.Add(consumer);
            }

            createdConsumers.Add(consumer);
            await consumer.Start(cancellationToken).ConfigureAwait(false);
        }
    }

    public IRequestClient<TRequest, TResponse> CreateClient<TRequest, TResponse>(RequestClientRegistration registration)
        where TRequest : notnull
        where TResponse : notnull
    {
        var state = _replyStates[registration.TransportName];
        return new RequestClient<TRequest, TResponse>(this, _runtime, registration, state, _telemetry);
    }

    public AttemptResponseBuffer PrepareBufferedResponse<TResponse>(
        TransportMessage requestMessage,
        AttemptResponseBuffer? existing,
        TResponse response,
        CancellationToken cancellationToken)
        where TResponse : notnull
    {
        ArgumentNullException.ThrowIfNull(response);
        cancellationToken.ThrowIfCancellationRequested();

        if (existing is not null)
        {
            throw new InvalidOperationException("A response has already been prepared for this consume attempt.");
        }

        if (!_runtime.SupportsTemporaryEndpoints(requestMessage.TransportName))
        {
            throw new InvalidOperationException(
                $"Transport '{requestMessage.TransportName}' does not support temporary endpoints required for request/reply responses.");
        }

        if (!RequestReplyAddressValidator.IsValidTemporaryReplyAddress(requestMessage.ReplyTo))
        {
            SafeLog(() => RequestReplyLog.InvalidReplyAddress(
                _logger,
                requestMessage.TransportName,
                requestMessage.EndpointName,
                RequestReplyLog.SanitizeForLog(requestMessage.Envelope.MessageId)));
            throw new InvalidOperationException("The message does not carry a valid reply address.");
        }

        var options = new SendOptions
        {
            CorrelationId = requestMessage.Envelope.CorrelationId,
            CausationId = requestMessage.Envelope.MessageId,
        };

        var maxHeaders = _runtime.GetTransportMaxHeaderCount(requestMessage.TransportName);
        var envelope = _runtime.BuildInternalEnvelope(
            response,
            options,
            maxHeaders,
            AsterHeaders.InReplyTo,
            requestMessage.Envelope.MessageId);

        var contractTag = _telemetry.Enabled
            ? _telemetry.ContractTag(envelope.MessageType, envelope.SchemaVersion)
            : MessagingTelemetry.UnknownContract;

        return new AttemptResponseBuffer(requestMessage.ReplyTo!, envelope, contractTag);
    }

    public async Task FlushBufferedResponseAsync(
        TransportMessage requestMessage,
        AttemptResponseBuffer buffered,
        CancellationToken stopToken)
    {
        try
        {
            var result = await _runtime.SendInternalEnvelopeAsync(
                requestMessage.TransportName,
                buffered.ReplyTo,
                MessagingTelemetry.ReplyEndpoint,
                MessagingTelemetry.ReplyEndpoint,
                buffered.Envelope,
                allowWhileStopping: true,
                stopToken).ConfigureAwait(false);

            if (!result.Routed)
            {
                RecordReplyFailure(requestMessage, buffered.ContractTag, "unroutable", error: null);
            }
            else if (!result.Confirmed)
            {
                RecordReplyFailure(requestMessage, buffered.ContractTag, "unconfirmed", error: null);
            }
        }
        catch (Exception ex)
        {
            RecordReplyFailure(
                requestMessage,
                buffered.ContractTag,
                ex.GetType().FullName ?? "send_failed",
                ex);
        }
    }

    public void OnStopping()
    {
        lock (_timerGate)
        {
            _stoppingOrDisposed = true;
            try
            {
                _stopCts.Cancel();
            }
            catch (ObjectDisposedException)
            {
            }

            try
            {
                _faultWatchTimer?.Change(Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
            }
            catch (ObjectDisposedException)
            {
            }
        }

        foreach (var kvp in _pending)
        {
            kvp.Value.TryCancel();
            RemovePending(kvp.Key, kvp.Value);
        }
    }

    public void Dispose()
    {
        lock (_timerGate)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            _stoppingOrDisposed = true;
            try
            {
                _stopCts.Cancel();
            }
            catch (ObjectDisposedException)
            {
            }

            _faultWatchTimer?.Dispose();
            _faultWatchTimer = null;
            _stopCts.Dispose();
        }

        foreach (var kvp in _pending)
        {
            kvp.Value.TryCancel();
            RemovePending(kvp.Key, kvp.Value);
        }
    }

    internal (CancellationTokenSource TimeoutCts, CancellationTokenSource LinkedCts)? TryCreateRequestCancellation(
        TimeSpan timeout,
        CancellationToken callerToken)
    {
        lock (_timerGate)
        {
            if (_disposed || _stoppingOrDisposed)
            {
                return null;
            }

            var timeoutCts = new CancellationTokenSource(timeout, _timeProvider);
            try
            {
                var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(
                    callerToken,
                    timeoutCts.Token,
                    _stopToken);
                return (timeoutCts, linkedCts);
            }
            catch
            {
                timeoutCts.Dispose();
                throw;
            }
        }
    }

    internal bool TryAddPending(string requestId, PendingRequest pending)
    {
        while (true)
        {
            var current = Volatile.Read(ref _pendingCount);
            if (current >= MaxPendingRequests)
            {
                return false;
            }

            if (Interlocked.CompareExchange(ref _pendingCount, current + 1, current) == current)
            {
                break;
            }
        }

        if (!_pending.TryAdd(requestId, pending))
        {
            Interlocked.Decrement(ref _pendingCount);
            throw new MessagingException($"A request with MessageId '{requestId}' is already pending.");
        }

        if (pending.HasHealthProbe)
        {
            EnsureFaultWatchRunning();
        }

        return true;
    }

    internal void RemovePending(string requestId, PendingRequest pending)
    {
        _pending.TryRemove(new KeyValuePair<string, PendingRequest>(requestId, pending));
        pending.ObserveExceptionIfFaulted();
        if (pending.MarkSlotReleased())
        {
            var remaining = Interlocked.Decrement(ref _pendingCount);
            if (remaining <= 0)
            {
                StopFaultWatchIfIdle();
            }
        }
    }

    internal static bool IsTransportFaulted(TransportHealth health) =>
        health.Status == TransportHealthStatus.Unhealthy
        && string.Equals(health.Description, "transport-faulted", StringComparison.Ordinal);

    private void EnsureFaultWatchRunning()
    {
        lock (_timerGate)
        {
            if (_disposed || _stopCts.IsCancellationRequested)
            {
                return;
            }

            if (_faultWatchTimer is null)
            {
                _faultWatchTimer = _timeProvider.CreateTimer(
                    static state => ((RequestReplyCoordinator)state!).CheckFaultedTransports(),
                    this,
                    FaultWatchPeriod,
                    FaultWatchPeriod);
            }
            else
            {
                _faultWatchTimer.Change(FaultWatchPeriod, FaultWatchPeriod);
            }
        }
    }

    private void StopFaultWatchIfIdle()
    {
        lock (_timerGate)
        {
            if (_disposed || _faultWatchTimer is null || Volatile.Read(ref _pendingCount) > 0)
            {
                return;
            }

            try
            {
                _faultWatchTimer.Change(Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
            }
            catch (ObjectDisposedException)
            {
            }
        }
    }

    private void CheckFaultedTransports()
    {
        if (_disposed || _pending.IsEmpty)
        {
            return;
        }

        foreach (var state in _replyStates.Values)
        {
            if (state.HealthProbe is not { } probe)
            {
                continue;
            }

            TransportHealth health;
            try
            {
                health = probe.GetHealth();
            }
            catch
            {
                continue;
            }

            if (!IsTransportFaulted(health))
            {
                continue;
            }

            var fault = new TransportUnavailableException(
                $"Transport '{state.TransportName}' faulted while awaiting a response.");

            foreach (var kvp in _pending)
            {
                if (string.Equals(kvp.Value.TransportName, state.TransportName, StringComparison.OrdinalIgnoreCase))
                {
                    kvp.Value.TrySetException(fault);
                    RemovePending(kvp.Key, kvp.Value);
                }
            }
        }
    }

    private async Task HandleReplyIncomingAsync(
        TransportReplyState state,
        TransportMessage transportMessage,
        CancellationToken cancellationToken)
    {
        await _runtime.WaitUntilStartedAsync(cancellationToken).ConfigureAwait(false);

        var envelope = transportMessage.Envelope;
        if (!EnvelopeValidation.IsValidIncoming(envelope, _runtime.Configuration.MaxMessageBodyBytes))
        {
            LogReplyRejected(state.TransportName, envelope.MessageId, "envelope-invalid");
            throw new MessageRejectedException("Reply envelope failed validation.");
        }

        if (!EnvelopeValidation.IsContentTypeMatch(envelope.ContentType, _runtime.Configuration.Serializer.ContentType))
        {
            LogReplyRejected(state.TransportName, envelope.MessageId, "content-type-mismatch");
            throw new MessageRejectedException("Reply message content type is not supported.");
        }

        var contractId = new MessageContractId(envelope.MessageType, envelope.SchemaVersion);
        if (!_runtime.Configuration.Registry.TryGetByName(contractId.Name, contractId.Version, out _)
            || !state.AllowedResponseContracts.Contains(contractId))
        {
            LogReplyRejected(state.TransportName, envelope.MessageId, "contract-not-allowed");
            throw new MessageRejectedException("Reply message contract is not registered for this reply endpoint.");
        }

        var inReplyTo = transportMessage.InReplyTo;
        if (string.IsNullOrEmpty(inReplyTo) || !_pending.TryGetValue(inReplyTo, out var pending))
        {
            RecordLateResponse(state.TransportName, contractId, envelope.MessageId, inReplyTo);
            return;
        }

        if (contractId != pending.ExpectedContractId)
        {
            if (_runtime.TestHooks?.BeforeCompletePending is { } beforeMismatch)
            {
                await beforeMismatch(inReplyTo).ConfigureAwait(false);
            }

            if (pending.TrySetException(new MessagingException("Unexpected response contract.")))
            {
                RemovePending(inReplyTo, pending);
            }
            else
            {
                RecordLateResponse(state.TransportName, contractId, envelope.MessageId, inReplyTo);
            }

            return;
        }

        object? deserialized;
        try
        {
            deserialized = _runtime.Configuration.Serializer.Deserialize(envelope.Body, pending.ExpectedResponseType);
        }
        catch
        {
            deserialized = null;
        }

        if (deserialized is null)
        {
            LogReplyRejected(state.TransportName, envelope.MessageId, "deserialization-failed");
            throw new MessageRejectedException("Reply payload could not be deserialized.");
        }

        if (_runtime.TestHooks?.BeforeCompletePending is { } beforeComplete)
        {
            await beforeComplete(inReplyTo).ConfigureAwait(false);
        }

        if (pending.TrySetResult(deserialized))
        {
            RemovePending(inReplyTo, pending);
        }
        else
        {
            RecordLateResponse(state.TransportName, contractId, envelope.MessageId, inReplyTo);
        }
    }

    private void LogReplyRejected(string transportName, string? messageId, string reason)
    {
        var safeId = RequestReplyLog.SanitizeForLog(messageId);
        SafeLog(() => RequestReplyLog.ReplyRejected(_logger, transportName, safeId, reason));
    }

    private void RecordLateResponse(string transportName, MessageContractId contractId, string messageId, string? inReplyTo)
    {
        if (_lateResponsesCounter is { } counter)
        {
            var tags = new TagList
            {
                { MessagingTelemetry.TransportName, transportName },
                { MessagingTelemetry.EndpointName, MessagingTelemetry.ReplyEndpoint },
                { MessagingTelemetry.MessageType, _telemetry.ContractTag(contractId) },
            };
            if (_runtime.GetMessagingSystem(transportName) is { } system)
            {
                tags.Add(MessagingTelemetry.MessagingSystem, system);
            }

            counter.Add(1, tags);
        }

        var safeMessageId = RequestReplyLog.SanitizeForLog(messageId);
        var safeInReplyTo = RequestReplyLog.SanitizeForLog(inReplyTo);
        SafeLog(() => RequestReplyLog.LateResponseDiscarded(_logger, transportName, safeMessageId, safeInReplyTo));
    }

    private void RecordReplyFailure(TransportMessage requestMessage, string contractTag, string reasonCode, Exception? error)
    {
        if (_replyFailuresCounter is { } counter)
        {
            var tags = new TagList
            {
                { MessagingTelemetry.TransportName, requestMessage.TransportName },
                { MessagingTelemetry.EndpointName, _telemetry.EndpointTag(requestMessage.EndpointName) },
                { MessagingTelemetry.DestinationName, MessagingTelemetry.ReplyEndpoint },
                { MessagingTelemetry.MessageType, contractTag },
                { MessagingTelemetry.Reason, error is null ? reasonCode : "send_failed" },
            };
            if (_runtime.GetMessagingSystem(requestMessage.TransportName) is { } system)
            {
                tags.Add(MessagingTelemetry.MessagingSystem, system);
            }

            if (error is not null)
            {
                tags.Add(MessagingTelemetry.ErrorType, _telemetry.MetricErrorType(error));
            }

            counter.Add(1, tags);
        }

        SafeLog(() => RequestReplyLog.BufferedReplyFailed(
            _logger,
            requestMessage.TransportName,
            requestMessage.EndpointName,
            RequestReplyLog.SanitizeForLog(requestMessage.Envelope.MessageId),
            reasonCode));
    }

    private static void SafeLog(Action logAction)
    {
        try
        {
            logAction();
        }
        catch
        {
            // Logging failures must not break message handling.
        }
    }

    internal sealed class TransportReplyState(
        string transportName,
        string replyEndpointName,
        FrozenSet<MessageContractId> allowedResponseContracts)
    {
        public string TransportName { get; } = transportName;

        public string ReplyEndpointName { get; } = replyEndpointName;

        public FrozenSet<MessageContractId> AllowedResponseContracts { get; } = allowedResponseContracts;

        public EndpointDefinition? Definition { get; set; }

        public ITransportHealthProbe? HealthProbe { get; private set; }

        public void SetTransport(IMessageTransport transport) =>
            HealthProbe = transport as ITransportHealthProbe;
    }

    internal sealed class PendingRequest(
        string transportName,
        Type expectedResponseType,
        MessageContractId expectedContractId,
        bool hasHealthProbe)
    {
        private readonly TaskCompletionSource<object> _tcs = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _slotReleased;
        private int _callerFinished;

        public string TransportName { get; } = transportName;

        public Type ExpectedResponseType { get; } = expectedResponseType;

        public MessageContractId ExpectedContractId { get; } = expectedContractId;

        public bool HasHealthProbe { get; } = hasHealthProbe;

        public Task<object> Task => _tcs.Task;

        public bool TrySetResult(object value) => _tcs.TrySetResult(value);

        public bool TrySetException(Exception ex)
        {
            if (!_tcs.TrySetException(ex))
            {
                return false;
            }

            if (Volatile.Read(ref _callerFinished) != 0)
            {
                _ = _tcs.Task.Exception;
            }

            return true;
        }

        public bool TryCancel() => _tcs.TrySetCanceled();

        public bool MarkSlotReleased() => Interlocked.Exchange(ref _slotReleased, 1) == 0;

        public void ObserveExceptionIfFaulted()
        {
            if (_tcs.Task.IsFaulted)
            {
                _ = _tcs.Task.Exception;
            }
        }

        public void MarkCallerFinished()
        {
            Volatile.Write(ref _callerFinished, 1);
            ObserveExceptionIfFaulted();
        }
    }

    private sealed class RequestClient<TRequest, TResponse>(
        RequestReplyCoordinator coordinator,
        MessagingRuntime runtime,
        RequestClientRegistration registration,
        TransportReplyState replyState,
        MessagingTelemetry telemetry) : IRequestClient<TRequest, TResponse>
        where TRequest : notnull
        where TResponse : notnull
    {
        public async Task<TResponse> GetResponse(
            TRequest request,
            RequestOptions? options = null,
            CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(request);

            var effectiveTimeout = registration.DefaultTimeout;
            if (options?.Timeout is { } customTimeout)
            {
                RequestReplyAddressValidator.ValidateTimeout(customTimeout, nameof(options));
                effectiveTimeout = customTimeout;
            }

            var transport = runtime.GetStartedTransportForRequest(registration.TransportName);
            cancellationToken.ThrowIfCancellationRequested();

            if (transport is ITransportHealthProbe probe && IsTransportFaulted(probe.GetHealth()))
            {
                throw new TransportUnavailableException(
                    $"Transport '{registration.TransportName}' is faulted and cannot send requests.");
            }

            var contractTag = telemetry.Enabled
                ? telemetry.ContractTag(registration.RequestContractId)
                : MessagingTelemetry.UnknownContract;
            var destinationTag = telemetry.Enabled
                ? telemetry.DestinationTag(registration.Destination)
                : MessagingTelemetry.OtherDestination;
            var system = transport.Capabilities.MessagingSystem;
            var stopToken = coordinator.StopToken;

            using var requestActivity = StartRequestActivity(destinationTag, contractTag, system);
            MessageEnvelope envelope;
            try
            {
                envelope = runtime.BuildInternalEnvelope(
                    request,
                    options,
                    transport.Capabilities.MaxHeaderCount,
                    AsterHeaders.ReplyTo,
                    replyState.ReplyEndpointName,
                    forceGeneratedMessageId: true);
                MessagingTelemetry.EnrichProducer(requestActivity, envelope);
            }
            catch (Exception ex)
            {
                MessagingTelemetry.SetError(requestActivity, ex, "Request failed.");
                throw;
            }

            var pending = new PendingRequest(
                registration.TransportName,
                registration.ResponseType,
                registration.ResponseContractId,
                replyState.HealthProbe is not null);

            if (!coordinator.TryAddPending(envelope.MessageId, pending))
            {
                var limitEx = new MessagingException("Too many pending requests.");
                MessagingTelemetry.SetError(requestActivity, limitEx, "Request failed.");
                throw limitEx;
            }

            try
            {
                if (coordinator.TryCreateRequestCancellation(effectiveTimeout, cancellationToken) is not var (timeoutCts, linkedCts))
                {
                    throw new OperationCanceledException("ASTER Messaging runtime is stopping or disposed.", stopToken);
                }

                using (timeoutCts)
                using (linkedCts)
                using (linkedCts.Token.Register(static state => ((PendingRequest)state!).TryCancel(), pending))
                {
                    try
                    {
                        TransportPublishResult sendResult;
                        try
                        {
                            sendResult = await runtime.SendInternalEnvelopeAsync(
                                registration.TransportName,
                                registration.Destination,
                                registration.Destination,
                                destinationTag,
                                envelope,
                                allowWhileStopping: false,
                                linkedCts.Token).ConfigureAwait(false);
                        }
                        catch (InvalidOperationException ex)
                        {
                            if (stopToken.IsCancellationRequested)
                            {
                                throw new OperationCanceledException("ASTER Messaging runtime is stopping or disposed.", ex, stopToken);
                            }

                            throw new TransportUnavailableException(
                                $"Transport '{registration.TransportName}' is not available to send requests.",
                                ex);
                        }

                        linkedCts.Token.ThrowIfCancellationRequested();

                        if (!sendResult.Routed)
                        {
                            throw new UnroutableMessageException(
                                sendResult.Reason ?? $"Request could not be routed to endpoint '{registration.Destination}'.");
                        }

                        if (!sendResult.Confirmed)
                        {
                            throw new MessagingException(
                                sendResult.Reason ?? "Request message send was not confirmed by the transport.");
                        }

                        var responseObj = await pending.Task.ConfigureAwait(false);
                        return (TResponse)responseObj;
                    }
                    catch (OperationCanceledException)
                    {
                        cancellationToken.ThrowIfCancellationRequested();

                        if (timeoutCts.IsCancellationRequested)
                        {
                            throw new RequestTimeoutException(
                                $"Request to endpoint '{registration.Destination}' timed out after {effectiveTimeout}.");
                        }

                        stopToken.ThrowIfCancellationRequested();
                        throw;
                    }
                }
            }
            catch (Exception ex)
            {
                MessagingTelemetry.SetError(requestActivity, ex, "Request failed.");
                throw;
            }
            finally
            {
                coordinator.RemovePending(envelope.MessageId, pending);
                pending.MarkCallerFinished();
            }
        }

        private Activity? StartRequestActivity(string destinationTag, string contractTag, string? system)
        {
            var source = telemetry.Source;
            if (source is null || !source.HasListeners())
            {
                return null;
            }

            var activity = source.StartActivity("request " + registration.Destination, ActivityKind.Client);
            if (activity is { IsAllDataRequested: true })
            {
                if (system is not null)
                {
                    activity.SetTag(MessagingTelemetry.MessagingSystem, system);
                }

                activity.SetTag(MessagingTelemetry.OperationType, "send");
                activity.SetTag(MessagingTelemetry.OperationName, "request");
                activity.SetTag(MessagingTelemetry.DestinationName, destinationTag);
                activity.SetTag(MessagingTelemetry.TransportName, registration.TransportName);
                activity.SetTag(MessagingTelemetry.MessageType, contractTag);
            }

            return activity;
        }
    }
}

internal static partial class RequestReplyLog
{
    [LoggerMessage(
        EventId = 2701,
        Level = LogLevel.Debug,
        Message = "Discarded late or unmatched reply '{MessageId}' on transport '{TransportName}' (inReplyTo='{InReplyTo}').")]
    public static partial void LateResponseDiscarded(
        ILogger logger,
        string transportName,
        string messageId,
        string inReplyTo);

    [LoggerMessage(
        EventId = 2702,
        Level = LogLevel.Warning,
        Message = "Reply message '{MessageId}' on transport '{TransportName}' was rejected (reason='{Reason}').")]
    public static partial void ReplyRejected(
        ILogger logger,
        string transportName,
        string messageId,
        string reason);

    [LoggerMessage(
        EventId = 2703,
        Level = LogLevel.Warning,
        Message = "Failed to send buffered reply for request '{RequestMessageId}' on transport '{TransportName}' endpoint '{EndpointName}' (reason='{Reason}').")]
    public static partial void BufferedReplyFailed(
        ILogger logger,
        string transportName,
        string endpointName,
        string requestMessageId,
        string reason);

    [LoggerMessage(
        EventId = 2704,
        Level = LogLevel.Warning,
        Message = "Rejected Respond() for request '{RequestMessageId}' on transport '{TransportName}' endpoint '{EndpointName}' because the reply-to address is missing or not a temporary reply endpoint.")]
    public static partial void InvalidReplyAddress(
        ILogger logger,
        string transportName,
        string endpointName,
        string requestMessageId);

    private const int MaxLoggedValueLength = EnvelopeValidation.MaxMessageIdLength;

    /// <summary>
    /// Sanitizes an untrusted identifier for logging by truncating to 128 characters and replacing control characters.
    /// </summary>
    public static string SanitizeForLog(string? value)
    {
        if (string.IsNullOrEmpty(value))
        {
            return string.Empty;
        }

        var length = Math.Min(value.Length, MaxLoggedValueLength);
        var needsCopy = length < value.Length;
        for (var i = 0; i < length && !needsCopy; i++)
        {
            needsCopy = char.IsControl(value[i]);
        }

        if (!needsCopy)
        {
            return value;
        }

        return string.Create(length, value, static (span, source) =>
        {
            for (var i = 0; i < span.Length; i++)
            {
                var ch = source[i];
                span[i] = char.IsControl(ch) ? '?' : ch;
            }
        });
    }
}
