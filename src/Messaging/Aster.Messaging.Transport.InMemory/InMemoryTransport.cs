using System.Buffers;
using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Text;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Aster.Messaging.Transport.InMemory;

/// <summary>
/// Deterministic, in-process messaging transport intended for automated testing and local development.
/// <para>
/// <b>Non-durable:</b> All queued messages, pending delayed redeliveries, and dead letters live exclusively in process memory and are lost on shutdown or crash.
/// This transport does NOT guarantee at-least-once delivery across stop, crash, or faults: queued messages that have not started
/// processing when <see cref="Stop"/> is called, pending delayed redelivery timers, and in-flight messages cancelled during shutdown are discarded without dead-lettering.
/// </para>
/// <para>
/// <b>Publish fan-out and ordering:</b> Fan-out <see cref="ITransportPublisher.Publish"/> across multiple bound endpoints is not atomic
/// and may deliver to a subset of endpoints if cancelled or stopped mid-publish. <see cref="ITransportCapabilities.Ordering"/> is
/// <see langword="false"/> across the transport; FIFO ordering per endpoint is only preserved when <c>ConcurrentMessageLimit</c> is 1.
/// </para>
/// </summary>
public sealed class InMemoryTransport
    : IMessageTransport, ITransportRedeliveryScheduler, IDeadLetterQueueAdmin, ITransportHealthProbe
{
    private const int MaxConcurrentMessageLimit = 1_024;
    private const int MaxLogTokenLength = 128;
    private const int MaxAdminMessages = 10_000;
    private const int MaxTransportRedeliveryCount = 1_000;

    // Largest dueTime accepted by System.Threading.Timer (0xFFFFFFFE ms); validated up front so that no
    // pending redelivery entry is registered for a delay the timer infrastructure would reject.
    private static readonly TimeSpan MaxRedeliveryDelay = TimeSpan.FromMilliseconds(uint.MaxValue - 1d);
    internal const int DefaultWorkerDisposeTimeoutSeconds = 30;

    private enum TransportState
    {
        Created = 0,
        Started = 1,
        Stopping = 2,
        Stopped = 3,
        Disposed = 4,
    }

    private static readonly TransportCapabilities DefaultCapabilities = new()
    {
        PublisherConfirms = true,
        DelayedDelivery = false,
        NativeDeadLettering = true,
        Ordering = false,
        Partitioning = false,
        Transactions = false,
        Durable = false,
        Prefetch = false,
        ConcurrentConsumers = true,
        MaxPayloadBytes = null,
        MaxHeaderCount = null,
        DelayedRedelivery = true,
        TemporaryEndpoints = true,
        MessagingSystem = "aster_inmemory",
    };

    private static readonly IReadOnlyDictionary<string, string> EmptyHeaders = FrozenDictionary<string, string>.Empty;
    private static readonly TransportPublishResult RoutedResult = new(Confirmed: true, Routed: true);
    private static readonly TransportPublishResult UnroutedResult = new(Confirmed: true, Routed: false);
    private static readonly TransportPublishResult UnknownDestinationResult = new(Confirmed: true, Routed: false, Reason: "Destination endpoint not found.");
    private static readonly Task<TransportPublishResult> CompletedRoutedResultTask = Task.FromResult(RoutedResult);
    private static readonly Task<TransportPublishResult> CompletedUnroutedResultTask = Task.FromResult(UnroutedResult);
    private static readonly Task<TransportPublishResult> CompletedUnknownDestinationResultTask = Task.FromResult(UnknownDestinationResult);
    private static readonly TransportBatchResult CachedRoutedBatchResult = new(RoutedResult);
    private static readonly TransportBatchResult CachedUnroutedBatchResult = new(UnroutedResult);
    private static readonly TransportBatchResult CachedUnknownDestinationBatchResult = new(UnknownDestinationResult);

    private readonly struct ResolvedBatchTarget(EndpointQueue? singleTarget, EndpointQueue[]? fanOutTargets)
    {
        public EndpointQueue? SingleTarget { get; } = singleTarget;
        public EndpointQueue[]? FanOutTargets { get; } = fanOutTargets;
    }

    private readonly ILogger<InMemoryTransport> _logger;
    private readonly object _gate = new();
    private readonly CancellationTokenSource _shutdownCts = new();
    private readonly Dictionary<string, EndpointQueue> _endpoints = new(StringComparer.Ordinal);
    private readonly Dictionary<MessageContractId, EndpointQueue[]> _bindings = new();
    private readonly List<InMemoryTransportConsumer> _consumers = [];
    private readonly HashSet<PendingRedelivery> _pendingRedeliveries = [];
    private readonly HashSet<Task> _pendingBackpressureWrites = [];

    private TransportState _state = TransportState.Created;
    private string _transportName = string.Empty;
    private int _queueCapacity = 10_000;
    private int _deadLetterCapacity = 1_000;
    private TimeSpan _workerDisposeTimeout = TimeSpan.FromSeconds(DefaultWorkerDisposeTimeoutSeconds);
    private TimeProvider _timeProvider = TimeProvider.System;

    internal TimeSpan WorkerDisposeTimeout
    {
        get => _workerDisposeTimeout;
        set => _workerDisposeTimeout = value;
    }

    internal InMemoryTestHooks? TestHooks { get; set; }

    /// <summary>
    /// Gets a snapshot of the in-flight backpressure redelivery write tasks (test diagnostics only).
    /// </summary>
    internal Task[] GetPendingBackpressureWritesSnapshot()
    {
        lock (_gate)
        {
            return _pendingBackpressureWrites.ToArray();
        }
    }

    /// <summary>
    /// Gets or sets the <see cref="System.TimeProvider"/> used for scheduling delayed redelivery timers.
    /// Defaults to <see cref="System.TimeProvider.System"/>. Cannot be changed after <see cref="Start"/>.
    /// </summary>
    public TimeProvider TimeProvider
    {
        get => _timeProvider;
        set
        {
            ArgumentNullException.ThrowIfNull(value);
            lock (_gate)
            {
                if (_state != TransportState.Created)
                {
                    throw new InvalidOperationException("TimeProvider cannot be modified after the transport has started.");
                }

                _timeProvider = value;
            }
        }
    }

    /// <summary>
    /// Initializes a new instance of the <see cref="InMemoryTransport"/> class.
    /// </summary>
    /// <param name="logger">Optional logger for safe diagnostic metadata (payloads are never logged).</param>
    public InMemoryTransport(ILogger<InMemoryTransport>? logger = null)
    {
        _logger = logger ?? NullLogger<InMemoryTransport>.Instance;
        Publisher = new InMemoryTransportPublisher(this);
        Provisioner = new InMemoryEndpointProvisioner(this);
    }

    /// <summary>
    /// Gets or sets the bounded capacity of each endpoint's in-memory channel. Defaults to 10,000.
    /// When full, publish and send operations apply backpressure until space is available or cancelled.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Assigned value is less than or equal to 0.</exception>
    /// <exception cref="InvalidOperationException">Assigned after the transport has started.</exception>
    public int QueueCapacity
    {
        get
        {
            lock (_gate)
            {
                return _queueCapacity;
            }
        }
        set
        {
            if (value <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(value), "Queue capacity must be greater than zero.");
            }

            lock (_gate)
            {
                if (_state != TransportState.Created)
                {
                    throw new InvalidOperationException("QueueCapacity cannot be changed after the transport has started.");
                }

                _queueCapacity = value;
            }
        }
    }

    /// <summary>
    /// Gets or sets the maximum number of dead-lettered messages retained per endpoint before dropping the oldest entry. Defaults to 1,000.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Assigned value is less than or equal to 0.</exception>
    /// <exception cref="InvalidOperationException">Assigned after the transport has started.</exception>
    public int DeadLetterCapacity
    {
        get
        {
            lock (_gate)
            {
                return _deadLetterCapacity;
            }
        }
        set
        {
            if (value <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(value), "DeadLetterCapacity must be greater than zero.");
            }

            lock (_gate)
            {
                if (_state != TransportState.Created)
                {
                    throw new InvalidOperationException("DeadLetterCapacity cannot be changed after the transport has started.");
                }

                _deadLetterCapacity = value;
            }
        }
    }

    /// <inheritdoc />
    public ITransportCapabilities Capabilities => DefaultCapabilities;

    /// <inheritdoc />
    public ITransportPublisher Publisher { get; }

    /// <inheritdoc />
    public IEndpointProvisioner Provisioner { get; }

    /// <summary>
    /// Returns an immutable snapshot of dead-lettered messages currently retained for the specified endpoint.
    /// Returns an empty list if the endpoint does not exist.
    /// </summary>
    /// <param name="endpointName">The name of the endpoint to inspect.</param>
    /// <returns>A snapshot list of dead-lettered messages in oldest-to-newest order.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="endpointName"/> is <see langword="null"/>.</exception>
    public IReadOnlyList<DeadLetteredMessage> GetDeadLetters(string endpointName)
    {
        ArgumentNullException.ThrowIfNull(endpointName);

        EndpointQueue? queue;
        lock (_gate)
        {
            _endpoints.TryGetValue(endpointName, out queue);
        }

        return queue is null ? Array.Empty<DeadLetteredMessage>() : queue.GetDeadLettersSnapshot();
    }

    internal bool HasEndpoint(string endpointName)
    {
        lock (_gate)
        {
            return _endpoints.ContainsKey(endpointName);
        }
    }

    /// <inheritdoc />
    TransportHealth ITransportHealthProbe.GetHealth()
    {
        lock (_gate)
        {
            return _state switch
            {
                TransportState.Created => new TransportHealth(TransportHealthStatus.Unhealthy, "transport-not-started"),
                TransportState.Started => new TransportHealth(TransportHealthStatus.Healthy, "healthy"),
                _ => new TransportHealth(TransportHealthStatus.Unhealthy, "transport-stopped"),
            };
        }
    }

    /// <inheritdoc />
    Task ITransportRedeliveryScheduler.ScheduleRedelivery(
        TransportMessage message,
        TimeSpan delay,
        int redeliveryCount,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(message);
        if (delay < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(delay), delay, "Delayed redelivery interval cannot be negative.");
        }

        if (delay > MaxRedeliveryDelay)
        {
            throw new ArgumentOutOfRangeException(
                nameof(delay),
                delay,
                $"Delayed redelivery interval cannot exceed {MaxRedeliveryDelay}.");
        }

        if (redeliveryCount is < 0 or > MaxTransportRedeliveryCount)
        {
            throw new ArgumentOutOfRangeException(
                nameof(redeliveryCount),
                redeliveryCount,
                $"Redelivery count must be between 0 and {MaxTransportRedeliveryCount}.");
        }

        cancellationToken.ThrowIfCancellationRequested();

        var cloned = CloneAndExtractReplyHeaders(message.Envelope, out var extractedReplyTo, out var extractedInReplyTo);
        var replyTo = message.ReplyTo ?? extractedReplyTo;
        var inReplyTo = message.InReplyTo ?? extractedInReplyTo;

        EndpointQueue? queue;
        PendingRedelivery entry;
        CancellationToken shutdownToken;
        lock (_gate)
        {
            EnsureStartedLocked();
            if (!string.Equals(message.TransportName, _transportName, StringComparison.Ordinal))
            {
                throw new ArgumentException(
                    $"Message belongs to transport '{SanitizeForLog(message.TransportName)}' and cannot be redelivered by transport '{_transportName}'.",
                    nameof(message));
            }

            if (!_endpoints.TryGetValue(message.EndpointName, out queue))
            {
                throw new InvalidOperationException($"Endpoint '{message.EndpointName}' has not been provisioned on transport '{_transportName}'.");
            }

            if (queue.IsTemporary)
            {
                throw new ArgumentException(
                    $"Endpoint '{queue.Name}' is temporary and does not support delayed redelivery.",
                    nameof(message));
            }

            var redeliveryMessage = new TransportMessage(
                cloned,
                _transportName,
                queue.Name,
                deliveryCount: 1,
                redeliveryCount: redeliveryCount)
            {
                ReplyTo = replyTo,
                InReplyTo = inReplyTo,
            };

            shutdownToken = _shutdownCts.Token;
            entry = new PendingRedelivery(this, queue, redeliveryMessage, shutdownToken);
            _pendingRedeliveries.Add(entry);
        }

        ITimer timer;
        try
        {
            timer = _timeProvider.CreateTimer(
                static state => ((PendingRedelivery)state!).OnTimerFired(),
                entry,
                delay,
                Timeout.InfiniteTimeSpan);
        }
        catch
        {
            // Never leak the registered entry when the time provider rejects the timer.
            entry.Cancel();
            lock (_gate)
            {
                _pendingRedeliveries.Remove(entry);
            }

            throw;
        }

        entry.AttachTimer(timer);

        TestHooks?.OnRedeliveryTimerArmed?.Invoke(delay);
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    async Task<IReadOnlyList<DeadLetterMessageInfo>> IDeadLetterQueueAdmin.Inspect(
        string endpointName,
        int maxMessages,
        CancellationToken cancellationToken)
    {
        var queue = ResolveAdminQueue(endpointName, maxMessages, cancellationToken);
        await queue.AdminGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            lock (_gate)
            {
                EnsureStartedLocked();
            }

            return queue.InspectDeadLetters(maxMessages);
        }
        finally
        {
            queue.AdminGate.Release();
        }
    }

    /// <inheritdoc />
    async Task<int> IDeadLetterQueueAdmin.Requeue(
        string endpointName,
        int maxMessages,
        CancellationToken cancellationToken)
    {
        var queue = ResolveAdminQueue(endpointName, maxMessages, cancellationToken);
        await queue.AdminGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            string transportName;
            CancellationToken shutdownToken;
            lock (_gate)
            {
                EnsureStartedLocked();
                transportName = _transportName;
                shutdownToken = _shutdownCts.Token;
            }

            using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, shutdownToken);
            var requeued = 0;

            // Bound the pass by the DLQ size observed at start: a fast-failing (poison) message that is
            // dead-lettered again while this call runs must not be picked up again in the same call.
            var limit = Math.Min(maxMessages, queue.DeadLetterCount);

            for (var i = 0; i < limit; i++)
            {
                cancellationToken.ThrowIfCancellationRequested();

                lock (_gate)
                {
                    if (_state != TransportState.Started)
                    {
                        if (requeued == 0)
                        {
                            throw new InvalidOperationException($"InMemoryTransport is in state '{_state}' and is not accepting operations.");
                        }

                        break;
                    }
                }

                if (!queue.TryDequeueOldestDeadLetter(out var deadLetter))
                {
                    break;
                }

                var requeueMessage = new TransportMessage(
                    CloneEnvelope(deadLetter.Message.Envelope),
                    transportName,
                    queue.Name,
                    deliveryCount: 1,
                    redeliveryCount: 0)
                {
                    ReplyTo = deadLetter.Message.ReplyTo,
                    InReplyTo = deadLetter.Message.InReplyTo,
                };

                try
                {
                    await queue.Channel.Writer.WriteAsync(requeueMessage, linkedCts.Token).ConfigureAwait(false);
                    requeued++;
                }
                catch (OperationCanceledException)
                {
                    queue.RestoreFrontDeadLetter(deadLetter);
                    cancellationToken.ThrowIfCancellationRequested();

                    if (requeued == 0)
                    {
                        throw new InvalidOperationException($"InMemoryTransport stopped while requeuing dead letters for endpoint '{endpointName}'.");
                    }

                    break;
                }
                catch (ChannelClosedException)
                {
                    queue.RestoreFrontDeadLetter(deadLetter);
                    if (requeued == 0)
                    {
                        throw new InvalidOperationException($"InMemoryTransport stopped while requeuing dead letters for endpoint '{endpointName}'.");
                    }

                    break;
                }
            }

            return requeued;
        }
        finally
        {
            queue.AdminGate.Release();
        }
    }

    private EndpointQueue ResolveAdminQueue(string endpointName, int maxMessages, CancellationToken cancellationToken)
    {
        if (string.IsNullOrWhiteSpace(endpointName))
        {
            throw new ArgumentException("Endpoint name cannot be null, empty, or whitespace.", nameof(endpointName));
        }

        if (maxMessages is < 1 or > MaxAdminMessages)
        {
            throw new ArgumentOutOfRangeException(nameof(maxMessages), maxMessages, $"maxMessages must be between 1 and {MaxAdminMessages}.");
        }

        cancellationToken.ThrowIfCancellationRequested();

        lock (_gate)
        {
            EnsureStartedLocked();
            if (!_endpoints.TryGetValue(endpointName, out var queue) || queue.IsTemporary)
            {
                throw new ArgumentException(
                    $"Endpoint '{endpointName}' is not a provisioned non-temporary endpoint on transport '{_transportName}'.",
                    nameof(endpointName));
            }

            return queue;
        }
    }

    /// <inheritdoc />
    public Task Start(string transportName, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(transportName);
        cancellationToken.ThrowIfCancellationRequested();

        lock (_gate)
        {
            if (_state != TransportState.Created)
            {
                throw new InvalidOperationException("InMemoryTransport has already been started, stopped, or disposed and cannot be restarted.");
            }

            _transportName = transportName;
            _state = TransportState.Started;
        }

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public async Task Stop(CancellationToken cancellationToken = default)
    {
        EndpointQueue[] queues;
        InMemoryTransportConsumer[] consumers;
        PendingRedelivery[] pendingRedeliveries;
        Task[] backpressureWrites;
        string transportName;

        lock (_gate)
        {
            if (_state is TransportState.Stopped or TransportState.Disposed)
            {
                return;
            }

            if (_state == TransportState.Created)
            {
                _state = TransportState.Stopped;
                return;
            }

            _state = TransportState.Stopping;
            transportName = _transportName;
            queues = _endpoints.Values.ToArray();
            consumers = _consumers.ToArray();
            pendingRedeliveries = _pendingRedeliveries.ToArray();
            _pendingRedeliveries.Clear();
            backpressureWrites = _pendingBackpressureWrites.ToArray();
        }

        // Phase 1: Cancel pending delayed redelivery timers, unblock backpressure writers, and complete all channel writers.
        CancelShutdownToken();
        var cancelledTimers = CancelPendingRedeliveries(pendingRedeliveries);
        if (cancelledTimers > 0)
        {
            SafeLog(() => InMemoryTransportLog.RedeliveryTimersCancelled(_logger, transportName, cancelledTimers));
        }

        foreach (var queue in queues)
        {
            queue.CompleteWriter();
        }

        foreach (var consumer in consumers)
        {
            consumer.BeginStopping();
        }

        // Phase 2: Wait for in-flight handlers and any cancelled backpressure writes to drain concurrently.
        if (consumers.Length > 0)
        {
            var stopTasks = new Task[consumers.Length];
            for (var i = 0; i < consumers.Length; i++)
            {
                stopTasks[i] = consumers[i].Stop(cancellationToken);
            }

            await Task.WhenAll(stopTasks).ConfigureAwait(false);
        }

        if (backpressureWrites.Length > 0)
        {
            try
            {
                await Task.WhenAll(backpressureWrites).ConfigureAwait(false);
            }
            catch
            {
                // Backpressure writes are cancelled on Stop and non-durable messages are discarded.
            }
        }

        // Discard any remaining unread messages across all queues and log count (no payload, no DLQ).
        foreach (var queue in queues)
        {
            var discarded = queue.DiscardRemainingMessages();
            if (discarded > 0)
            {
                SafeLog(() => InMemoryTransportLog.QueuedMessagesDiscarded(_logger, transportName, queue.Name, discarded));
            }
        }

        lock (_gate)
        {
            foreach (var queue in queues)
            {
                if (queue.IsTemporary)
                {
                    _endpoints.Remove(queue.Name);
                }
            }

            if (_state == TransportState.Stopping)
            {
                _state = TransportState.Stopped;
            }
        }
    }

    /// <inheritdoc />
    public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        ArgumentNullException.ThrowIfNull(handler);

        if (endpoint.ConcurrentMessageLimit is < 1 or > MaxConcurrentMessageLimit)
        {
            throw new ArgumentOutOfRangeException(
                nameof(endpoint),
                $"ConcurrentMessageLimit must be between 1 and {MaxConcurrentMessageLimit} when specified.");
        }

        EndpointQueue queue;
        lock (_gate)
        {
            EnsureStartedLocked();

            if (!_endpoints.TryGetValue(endpoint.Name, out queue!))
            {
                throw new InvalidOperationException($"Endpoint '{endpoint.Name}' has not been provisioned on transport '{_transportName}'.");
            }

            if (queue.IsTemporary && !queue.TryClaimExclusiveConsumer())
            {
                throw new InvalidOperationException($"Temporary endpoint '{endpoint.Name}' is exclusive and already has a consumer.");
            }

            var consumer = new InMemoryTransportConsumer(endpoint, _transportName, queue, handler, _logger, _workerDisposeTimeout);
            _consumers.Add(consumer);
            return consumer;
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        EndpointQueue[] queues;
        InMemoryTransportConsumer[] consumers;
        PendingRedelivery[] pendingRedeliveries;
        Task[] backpressureWrites;

        lock (_gate)
        {
            if (_state == TransportState.Disposed)
            {
                return;
            }

            var wasRunning = _state is TransportState.Started or TransportState.Stopping;
            _state = TransportState.Disposed;
            queues = wasRunning ? _endpoints.Values.ToArray() : [];
            consumers = _consumers.ToArray();
            pendingRedeliveries = _pendingRedeliveries.ToArray();
            _pendingRedeliveries.Clear();
            backpressureWrites = _pendingBackpressureWrites.ToArray();

            foreach (var queue in _endpoints.Values)
            {
                if (queue.IsTemporary)
                {
                    _endpoints.Remove(queue.Name);
                }
            }
        }

        // Phase 1: Cancel redelivery timers, unblock writers, and cancel all consumer read/in-flight tokens before awaiting cleanup.
        CancelShutdownToken();
        _ = CancelPendingRedeliveries(pendingRedeliveries);

        foreach (var queue in queues)
        {
            queue.CompleteWriter();
        }

        foreach (var consumer in consumers)
        {
            consumer.BeginDispose();
        }

        // Phase 2: Wait for all consumers' workers and backpressure writes to finish.
        if (consumers.Length > 0)
        {
            var disposeTasks = new Task[consumers.Length];
            for (var i = 0; i < consumers.Length; i++)
            {
                disposeTasks[i] = consumers[i].DisposeAsync().AsTask();
            }

            await Task.WhenAll(disposeTasks).ConfigureAwait(false);
        }

        if (backpressureWrites.Length > 0)
        {
            try
            {
                await Task.WhenAll(backpressureWrites).ConfigureAwait(false);
            }
            catch
            {
                // Ignore cancelled backpressure writes during DisposeAsync.
            }
        }

        _shutdownCts.Dispose();
    }

    private void EnsureStartedLocked()
    {
        if (_state != TransportState.Started)
        {
            throw new InvalidOperationException($"InMemoryTransport is in state '{_state}' and is not accepting operations.");
        }
    }

    private bool IsDisposed()
    {
        lock (_gate)
        {
            return _state == TransportState.Disposed;
        }
    }

    private Task ProvisionCore(EndpointDefinition endpoint, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        ArgumentException.ThrowIfNullOrEmpty(endpoint.Name);
        ArgumentNullException.ThrowIfNull(endpoint.MessageTypes);
        cancellationToken.ThrowIfCancellationRequested();

        if (endpoint.Temporary && endpoint.Durable == true)
        {
            throw new InvalidOperationException($"Temporary endpoint '{endpoint.Name}' cannot be durable.");
        }

        var newContractSet = new HashSet<MessageContractId>(endpoint.MessageTypes);

        lock (_gate)
        {
            EnsureStartedLocked();

            if (_endpoints.TryGetValue(endpoint.Name, out var existing))
            {
                if (existing.IsTemporary == endpoint.Temporary && existing.MessageTypes.SetEquals(newContractSet))
                {
                    return Task.CompletedTask;
                }

                throw new InvalidOperationException(
                    $"Endpoint '{endpoint.Name}' is already provisioned with a different configuration or set of message contracts.");
            }

            var queue = new EndpointQueue(endpoint.Name, newContractSet, _queueCapacity, _deadLetterCapacity, endpoint.Temporary);
            _endpoints.Add(endpoint.Name, queue);

            // Temporary reply endpoints are exclusive point-to-point Send targets and never bind contract fan-out.
            if (!endpoint.Temporary)
            {
                foreach (var contractId in newContractSet)
                {
                    if (_bindings.TryGetValue(contractId, out var existingBindings))
                    {
                        var updated = new EndpointQueue[existingBindings.Length + 1];
                        existingBindings.CopyTo(updated, 0);
                        updated[^1] = queue;
                        _bindings[contractId] = updated;
                    }
                    else
                    {
                        _bindings[contractId] = [queue];
                    }
                }
            }
        }

        return Task.CompletedTask;
    }

    private Task<TransportPublishResult> PublishCore(MessageEnvelope envelope, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        if (cancellationToken.IsCancellationRequested)
        {
            return Task.FromCanceled<TransportPublishResult>(cancellationToken);
        }

        EndpointQueue[]? targets;
        string transportName;

        lock (_gate)
        {
            if (_state != TransportState.Started)
            {
                return Task.FromException<TransportPublishResult>(
                    new InvalidOperationException($"InMemoryTransport is in state '{_state}' and is not accepting operations."));
            }

            transportName = _transportName;
            _bindings.TryGetValue(new MessageContractId(envelope.MessageType, envelope.SchemaVersion), out targets);
        }

        if (TryValidateReservedHeaders(envelope) is { } headerError)
        {
            return Task.FromException<TransportPublishResult>(headerError);
        }

        if (targets is null || targets.Length == 0)
        {
            return CompletedUnroutedResultTask;
        }

        if (targets.Length == 1)
        {
            var target = targets[0];
            var transportMessage = CreateDeliveredMessage(envelope, transportName, target.Name);
            return target.Channel.Writer.TryWrite(transportMessage)
                ? CompletedRoutedResultTask
                : PublishSlowAsync(targets, 0, transportMessage, envelope, transportName, cancellationToken);
        }

        for (var i = 0; i < targets.Length; i++)
        {
            var target = targets[i];
            var transportMessage = CreateDeliveredMessage(envelope, transportName, target.Name);
            if (!target.Channel.Writer.TryWrite(transportMessage))
            {
                return PublishSlowAsync(targets, i, transportMessage, envelope, transportName, cancellationToken);
            }
        }

        return CompletedRoutedResultTask;
    }

    private async Task<TransportPublishResult> PublishSlowAsync(
        EndpointQueue[] targets,
        int startIndex,
        TransportMessage pendingMessage,
        MessageEnvelope envelope,
        string transportName,
        CancellationToken cancellationToken)
    {
        for (var i = startIndex; i < targets.Length; i++)
        {
            var target = targets[i];
            var transportMessage = i == startIndex
                ? pendingMessage
                : CreateDeliveredMessage(envelope, transportName, target.Name);
            try
            {
                await target.Channel.Writer.WriteAsync(transportMessage, cancellationToken).ConfigureAwait(false);
            }
            catch (ChannelClosedException)
            {
                if (IsDisposed())
                {
                    throw new InvalidOperationException("InMemoryTransport has been disposed.");
                }

                // Endpoint or transport writer closed during Stop: accept and discard without throwing or dead-lettering.
                target.RecordDiscardedWhileStopping();
            }
        }

        return RoutedResult;
    }

    private Task<TransportPublishResult> SendCore(MessageEnvelope envelope, string destination, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        ArgumentException.ThrowIfNullOrEmpty(destination);
        if (cancellationToken.IsCancellationRequested)
        {
            return Task.FromCanceled<TransportPublishResult>(cancellationToken);
        }

        EndpointQueue? target;
        string transportName;

        lock (_gate)
        {
            if (_state != TransportState.Started)
            {
                return Task.FromException<TransportPublishResult>(
                    new InvalidOperationException($"InMemoryTransport is in state '{_state}' and is not accepting operations."));
            }

            transportName = _transportName;
            _endpoints.TryGetValue(destination, out target);
        }

        if (TryValidateReservedHeaders(envelope) is { } headerError)
        {
            return Task.FromException<TransportPublishResult>(headerError);
        }

        if (target is null)
        {
            return CompletedUnknownDestinationResultTask;
        }

        var transportMessage = CreateDeliveredMessage(envelope, transportName, target.Name);
        return target.Channel.Writer.TryWrite(transportMessage)
            ? CompletedRoutedResultTask
            : SendSlowAsync(target, transportMessage, cancellationToken);
    }

    private async Task<TransportPublishResult> SendSlowAsync(
        EndpointQueue target,
        TransportMessage transportMessage,
        CancellationToken cancellationToken)
    {
        try
        {
            await target.Channel.Writer.WriteAsync(transportMessage, cancellationToken).ConfigureAwait(false);
        }
        catch (ChannelClosedException)
        {
            if (IsDisposed())
            {
                throw new InvalidOperationException("InMemoryTransport has been disposed.");
            }

            // Endpoint or transport writer closed during Stop: accept and discard without throwing or dead-lettering.
            target.RecordDiscardedWhileStopping();
        }

        return RoutedResult;
    }

    private Task<IReadOnlyList<TransportBatchResult>> PublishBatchCore(
        IReadOnlyList<TransportBatchItem> items,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(items);
        if (items.Count is 0 or > TransportBatch.MaxItems)
        {
            throw new ArgumentOutOfRangeException(
                nameof(items),
                items.Count,
                $"PublishBatch accepts between 1 and {TransportBatch.MaxItems} items.");
        }

        if (cancellationToken.IsCancellationRequested)
        {
            return Task.FromCanceled<IReadOnlyList<TransportBatchResult>>(cancellationToken);
        }

        var count = items.Count;
        TransportBatchResult?[]? results = null;
        string? firstMessageType = null;
        var firstSchemaVersion = 0;
        var isHomogeneousPublish = true;

        for (var i = 0; i < count; i++)
        {
            var item = items[i];
            if (item.Envelope is null)
            {
                results ??= new TransportBatchResult?[count];
                results[i] = new TransportBatchResult(
                    new ArgumentNullException(nameof(items), $"Batch item at index {i} has a null envelope."));
                isHomogeneousPublish = false;
                continue;
            }

            if (TryValidateReservedHeaders(item.Envelope) is { } headerError)
            {
                results ??= new TransportBatchResult?[count];
                results[i] = new TransportBatchResult(headerError);
                isHomogeneousPublish = false;
                continue;
            }

            if (item.Destination is { Length: 0 })
            {
                results ??= new TransportBatchResult?[count];
                results[i] = new TransportBatchResult(
                    new ArgumentException("The value cannot be an empty string.", nameof(items)));
                isHomogeneousPublish = false;
                continue;
            }

            if (isHomogeneousPublish)
            {
                if (item.Destination is not null)
                {
                    isHomogeneousPublish = false;
                }
                else if (i == 0)
                {
                    firstMessageType = item.Envelope.MessageType;
                    firstSchemaVersion = item.Envelope.SchemaVersion;
                }
                else if (item.Envelope.SchemaVersion != firstSchemaVersion
                    || !string.Equals(item.Envelope.MessageType, firstMessageType, StringComparison.Ordinal))
                {
                    isHomogeneousPublish = false;
                }
            }
        }

        if (isHomogeneousPublish)
        {
            EndpointQueue[]? targets;
            string transportName;
            lock (_gate)
            {
                if (_state != TransportState.Started)
                {
                    return Task.FromException<IReadOnlyList<TransportBatchResult>>(
                        new InvalidOperationException($"InMemoryTransport is in state '{_state}' and is not accepting operations."));
                }

                transportName = _transportName;
                _bindings.TryGetValue(new MessageContractId(firstMessageType!, firstSchemaVersion), out targets);
            }

            if (targets is null || targets.Length == 0)
            {
                var unroutedResults = new TransportBatchResult[count];
                Array.Fill(unroutedResults, CachedUnroutedBatchResult);
                return Task.FromResult<IReadOnlyList<TransportBatchResult>>(unroutedResults);
            }

            if (targets.Length == 1)
            {
                var target = targets[0];
                var targetName = target.Name;
                var writer = target.Channel.Writer;
                for (var i = 0; i < count; i++)
                {
                    var tm = CreateDeliveredMessage(items[i].Envelope, transportName, targetName);
                    if (!writer.TryWrite(tm))
                    {
                        var slowResults = new TransportBatchResult?[count];
                        if (i > 0)
                        {
                            Array.Fill(slowResults, CachedRoutedBatchResult, 0, i);
                        }

                        return PublishBatchHomogeneousSlowAsync(items, slowResults, targets, count, i, 0, tm, transportName, cancellationToken);
                    }
                }

                var routedResults = new TransportBatchResult[count];
                Array.Fill(routedResults, CachedRoutedBatchResult);
                return Task.FromResult<IReadOnlyList<TransportBatchResult>>(routedResults);
            }

            for (var i = 0; i < count; i++)
            {
                var env = items[i].Envelope;
                for (var t = 0; t < targets.Length; t++)
                {
                    var target = targets[t];
                    var tm = CreateDeliveredMessage(env, transportName, target.Name);
                    if (!target.Channel.Writer.TryWrite(tm))
                    {
                        var slowResults = new TransportBatchResult?[count];
                        if (i > 0)
                        {
                            Array.Fill(slowResults, CachedRoutedBatchResult, 0, i);
                        }

                        return PublishBatchHomogeneousSlowAsync(items, slowResults, targets, count, i, t, tm, transportName, cancellationToken);
                    }
                }
            }

            var fanOutResults = new TransportBatchResult[count];
            Array.Fill(fanOutResults, CachedRoutedBatchResult);
            return Task.FromResult<IReadOnlyList<TransportBatchResult>>(fanOutResults);
        }

        results ??= new TransportBatchResult?[count];
        var resolvedTargets = ArrayPool<ResolvedBatchTarget>.Shared.Rent(count);
        var transferredToSlowPath = false;

        try
        {
            string transportName;
            lock (_gate)
            {
                if (_state != TransportState.Started)
                {
                    return Task.FromException<IReadOnlyList<TransportBatchResult>>(
                        new InvalidOperationException($"InMemoryTransport is in state '{_state}' and is not accepting operations."));
                }

                transportName = _transportName;
                string? lastMessageType = null;
                var lastSchemaVersion = 0;
                EndpointQueue[]? lastFanOutTargets = null;
                var hasCachedPublish = false;

                string? lastDestination = null;
                EndpointQueue? lastSendTarget = null;

                for (var i = 0; i < count; i++)
                {
                    if (results[i] is not null)
                    {
                        continue;
                    }

                    var item = items[i];
                    if (item.Destination is { } destination)
                    {
                        if (!string.Equals(destination, lastDestination, StringComparison.Ordinal))
                        {
                            _endpoints.TryGetValue(destination, out lastSendTarget);
                            lastDestination = destination;
                        }

                        resolvedTargets[i] = new ResolvedBatchTarget(lastSendTarget, null);
                    }
                    else
                    {
                        var env = item.Envelope;
                        if (!hasCachedPublish
                            || env.SchemaVersion != lastSchemaVersion
                            || !string.Equals(env.MessageType, lastMessageType, StringComparison.Ordinal))
                        {
                            _bindings.TryGetValue(new MessageContractId(env.MessageType, env.SchemaVersion), out lastFanOutTargets);
                            lastMessageType = env.MessageType;
                            lastSchemaVersion = env.SchemaVersion;
                            hasCachedPublish = true;
                        }

                        resolvedTargets[i] = new ResolvedBatchTarget(null, lastFanOutTargets);
                    }
                }
            }

            for (var i = 0; i < count; i++)
            {
                if (results[i] is not null)
                {
                    continue;
                }

                var item = items[i];
                var resolved = resolvedTargets[i];

                if (item.Destination is not null)
                {
                    if (resolved.SingleTarget is not { } target)
                    {
                        results[i] = CachedUnknownDestinationBatchResult;
                        continue;
                    }

                    var tm = CreateDeliveredMessage(item.Envelope, transportName, target.Name);
                    if (target.Channel.Writer.TryWrite(tm))
                    {
                        results[i] = CachedRoutedBatchResult;
                        continue;
                    }

                    transferredToSlowPath = true;
                    return PublishBatchSlowAsync(items, results, resolvedTargets, count, i, 0, tm, transportName, cancellationToken);
                }

                var targets = resolved.FanOutTargets;
                if (targets is null || targets.Length == 0)
                {
                    results[i] = CachedUnroutedBatchResult;
                    continue;
                }

                for (var t = 0; t < targets.Length; t++)
                {
                    var target = targets[t];
                    var tm = CreateDeliveredMessage(item.Envelope, transportName, target.Name);
                    if (!target.Channel.Writer.TryWrite(tm))
                    {
                        transferredToSlowPath = true;
                        return PublishBatchSlowAsync(items, results, resolvedTargets, count, i, t, tm, transportName, cancellationToken);
                    }
                }

                results[i] = CachedRoutedBatchResult;
            }

            return Task.FromResult<IReadOnlyList<TransportBatchResult>>(results!);
        }
        finally
        {
            if (!transferredToSlowPath)
            {
                ArrayPool<ResolvedBatchTarget>.Shared.Return(resolvedTargets, clearArray: true);
            }
        }
    }

    private async Task<IReadOnlyList<TransportBatchResult>> PublishBatchHomogeneousSlowAsync(
        IReadOnlyList<TransportBatchItem> items,
        TransportBatchResult?[] results,
        EndpointQueue[] targets,
        int count,
        int startIndex,
        int startTargetIndex,
        TransportMessage pendingMessage,
        string transportName,
        CancellationToken cancellationToken)
    {
        for (var i = startIndex; i < count; i++)
        {
            var env = items[i].Envelope;
            var firstTarget = i == startIndex ? startTargetIndex : 0;
            for (var t = firstTarget; t < targets.Length; t++)
            {
                var target = targets[t];
                var tm = i == startIndex && t == startTargetIndex
                    ? pendingMessage
                    : CreateDeliveredMessage(env, transportName, target.Name);
                try
                {
                    await target.Channel.Writer.WriteAsync(tm, cancellationToken).ConfigureAwait(false);
                }
                catch (ChannelClosedException)
                {
                    if (IsDisposed())
                    {
                        throw new InvalidOperationException("InMemoryTransport has been disposed.");
                    }

                    target.RecordDiscardedWhileStopping();
                }
            }

            results[i] = CachedRoutedBatchResult;
        }

        return results!;
    }

    private async Task<IReadOnlyList<TransportBatchResult>> PublishBatchSlowAsync(
        IReadOnlyList<TransportBatchItem> items,
        TransportBatchResult?[] results,
        ResolvedBatchTarget[] resolvedTargets,
        int count,
        int startIndex,
        int startTargetIndex,
        TransportMessage pendingMessage,
        string transportName,
        CancellationToken cancellationToken)
    {
        try
        {
            for (var i = startIndex; i < count; i++)
            {
                if (results[i] is not null)
                {
                    continue;
                }

                var item = items[i];
                var resolved = resolvedTargets[i];

                if (item.Destination is not null)
                {
                    if (resolved.SingleTarget is not { } target)
                    {
                        results[i] = CachedUnknownDestinationBatchResult;
                        continue;
                    }

                    var tm = i == startIndex
                        ? pendingMessage
                        : CreateDeliveredMessage(item.Envelope, transportName, target.Name);
                    try
                    {
                        await target.Channel.Writer.WriteAsync(tm, cancellationToken).ConfigureAwait(false);
                        results[i] = CachedRoutedBatchResult;
                    }
                    catch (ChannelClosedException)
                    {
                        if (IsDisposed())
                        {
                            throw new InvalidOperationException("InMemoryTransport has been disposed.");
                        }

                        target.RecordDiscardedWhileStopping();
                        results[i] = CachedRoutedBatchResult;
                    }

                    continue;
                }

                var targets = resolved.FanOutTargets;
                if (targets is null || targets.Length == 0)
                {
                    results[i] = CachedUnroutedBatchResult;
                    continue;
                }

                var firstTarget = i == startIndex ? startTargetIndex : 0;
                for (var t = firstTarget; t < targets.Length; t++)
                {
                    var target = targets[t];
                    var tm = i == startIndex && t == startTargetIndex
                        ? pendingMessage
                        : CreateDeliveredMessage(item.Envelope, transportName, target.Name);
                    try
                    {
                        await target.Channel.Writer.WriteAsync(tm, cancellationToken).ConfigureAwait(false);
                    }
                    catch (ChannelClosedException)
                    {
                        if (IsDisposed())
                        {
                            throw new InvalidOperationException("InMemoryTransport has been disposed.");
                        }

                        target.RecordDiscardedWhileStopping();
                    }
                }

                results[i] = CachedRoutedBatchResult;
            }

            return results!;
        }
        finally
        {
            ArrayPool<ResolvedBatchTarget>.Shared.Return(resolvedTargets, clearArray: true);
        }
    }

    private static ArgumentException? TryValidateReservedHeaders(MessageEnvelope envelope)
    {
        if (envelope.Headers is null || ReferenceEquals(envelope.Headers, EmptyHeaders) || envelope.Headers.Count == 0)
        {
            return null;
        }

        foreach (var kvp in envelope.Headers)
        {
            if (kvp.Key is null)
            {
                continue;
            }

            if (string.Equals(kvp.Key, AsterHeaders.ReplyTo, StringComparison.Ordinal)
                || string.Equals(kvp.Key, AsterHeaders.InReplyTo, StringComparison.Ordinal))
            {
                if (kvp.Value is null || ContainsControlChar(kvp.Value))
                {
                    return new ArgumentException(
                        $"Header '{kvp.Key}' must have a non-null value without control characters.",
                        nameof(envelope));
                }

                continue;
            }

            if (kvp.Key.StartsWith("aster-", StringComparison.OrdinalIgnoreCase)
                || string.Equals(kvp.Key, "traceparent", StringComparison.OrdinalIgnoreCase))
            {
                return new ArgumentException(
                    $"Header key '{kvp.Key}' is reserved and cannot be used in message headers.",
                    nameof(envelope));
            }
        }

        return null;
    }

    private static bool ContainsControlChar(string value)
    {
        for (var i = 0; i < value.Length; i++)
        {
            if (char.IsControl(value[i]))
            {
                return true;
            }
        }

        return false;
    }

    private static TransportMessage CreateDeliveredMessage(MessageEnvelope source, string transportName, string endpointName)
    {
        var cloned = CloneAndExtractReplyHeaders(source, out var replyTo, out var inReplyTo);
        return new TransportMessage(cloned, transportName, endpointName, deliveryCount: 1)
        {
            ReplyTo = replyTo,
            InReplyTo = inReplyTo,
        };
    }

    private static MessageEnvelope CloneAndExtractReplyHeaders(
        MessageEnvelope source,
        out string? replyTo,
        out string? inReplyTo)
    {
        replyTo = null;
        inReplyTo = null;

        var bodyCopy = source.Body.ToArray();
        if (source.Headers is null || ReferenceEquals(source.Headers, EmptyHeaders) || source.Headers.Count == 0)
        {
            return source with
            {
                Headers = EmptyHeaders,
                Body = bodyCopy,
            };
        }

        Dictionary<string, string>? headersCopy = null;
        foreach (var kvp in source.Headers)
        {
            if (string.Equals(kvp.Key, AsterHeaders.ReplyTo, StringComparison.Ordinal))
            {
                if (!string.IsNullOrEmpty(kvp.Value))
                {
                    replyTo = kvp.Value;
                }

                continue;
            }

            if (string.Equals(kvp.Key, AsterHeaders.InReplyTo, StringComparison.Ordinal))
            {
                if (!string.IsNullOrEmpty(kvp.Value))
                {
                    inReplyTo = kvp.Value;
                }

                continue;
            }

            headersCopy ??= new Dictionary<string, string>(source.Headers.Count, StringComparer.Ordinal);
            headersCopy[kvp.Key] = kvp.Value;
        }

        return source with
        {
            Headers = (IReadOnlyDictionary<string, string>?)headersCopy ?? EmptyHeaders,
            Body = bodyCopy,
        };
    }

    private static MessageEnvelope CloneEnvelope(MessageEnvelope source)
    {
        var bodyCopy = source.Body.ToArray();
        var headersCopy = source.Headers is null || ReferenceEquals(source.Headers, EmptyHeaders) || source.Headers.Count == 0
            ? EmptyHeaders
            : new Dictionary<string, string>(source.Headers, StringComparer.Ordinal);

        return source with
        {
            Headers = headersCopy,
            Body = bodyCopy,
        };
    }

    private void CancelShutdownToken()
    {
        try
        {
            _shutdownCts.Cancel();
        }
        catch (ObjectDisposedException)
        {
        }
    }

    private static int CancelPendingRedeliveries(PendingRedelivery[] pending)
    {
        var cancelled = 0;
        foreach (var entry in pending)
        {
            if (entry.Cancel())
            {
                cancelled++;
            }
        }

        return cancelled;
    }

    private void EnqueueBackpressureRedelivery(EndpointQueue queue, TransportMessage message, CancellationToken shutdownToken)
    {
        lock (_gate)
        {
            if (_state != TransportState.Started || shutdownToken.IsCancellationRequested)
            {
                return;
            }

            var writeTask = Task.Run(
                () => WriteRedeliveryWithBackpressureAsync(queue, message, shutdownToken),
                CancellationToken.None);
            _pendingBackpressureWrites.Add(writeTask);
            _ = writeTask.ContinueWith(
                static (completed, state) => ((InMemoryTransport)state!).RemoveBackpressureWrite(completed),
                this,
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
        }
    }

    private void RemoveBackpressureWrite(Task completedTask)
    {
        lock (_gate)
        {
            _pendingBackpressureWrites.Remove(completedTask);
        }
    }

    private static async Task WriteRedeliveryWithBackpressureAsync(
        EndpointQueue queue,
        TransportMessage message,
        CancellationToken shutdownToken)
    {
        try
        {
            await queue.Channel.Writer.WriteAsync(message, shutdownToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (shutdownToken.IsCancellationRequested)
        {
            // Transport stopping or disposed: discard redelivery on non-durable transport.
        }
        catch (ChannelClosedException)
        {
            // Channel writer completed during shutdown: discard redelivery.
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
            // Logging failures must never terminate transport workers or lifecycle operations.
        }
    }

    private static string SanitizeForLog(string? value)
    {
        if (string.IsNullOrEmpty(value))
        {
            return string.Empty;
        }

        var limit = Math.Min(value.Length, MaxLogTokenLength);
        var needsSanitization = value.Length > MaxLogTokenLength;
        if (!needsSanitization)
        {
            for (var i = 0; i < limit; i++)
            {
                if (char.IsControl(value[i]))
                {
                    needsSanitization = true;
                    break;
                }
            }
        }

        if (!needsSanitization)
        {
            return value;
        }

        var sb = new StringBuilder(limit);
        for (var i = 0; i < limit; i++)
        {
            var c = value[i];
            sb.Append(char.IsControl(c) ? '?' : c);
        }

        return sb.ToString();
    }

    private sealed class InMemoryTransportPublisher(InMemoryTransport owner) : ITransportPublisher, ITransportBatchPublisher
    {
        public Task<TransportPublishResult> Publish(MessageEnvelope envelope, CancellationToken cancellationToken = default) =>
            owner.PublishCore(envelope, cancellationToken);

        public Task<TransportPublishResult> Send(MessageEnvelope envelope, string destination, CancellationToken cancellationToken = default) =>
            owner.SendCore(envelope, destination, cancellationToken);

        public Task<IReadOnlyList<TransportBatchResult>> PublishBatch(
            IReadOnlyList<TransportBatchItem> items,
            CancellationToken cancellationToken = default) =>
            owner.PublishBatchCore(items, cancellationToken);
    }

    private sealed class InMemoryEndpointProvisioner(InMemoryTransport owner) : IEndpointProvisioner
    {
        public Task Provision(EndpointDefinition endpoint, CancellationToken cancellationToken = default) =>
            owner.ProvisionCore(endpoint, cancellationToken);
    }

    private sealed class PendingRedelivery(
        InMemoryTransport owner,
        EndpointQueue queue,
        TransportMessage message,
        CancellationToken shutdownToken)
    {
        private readonly object _entryLock = new();
        private ITimer? _timer;
        private bool _fired;
        private bool _cancelled;

        public void AttachTimer(ITimer timer)
        {
            var shouldDispose = false;
            lock (_entryLock)
            {
                if (_fired || _cancelled)
                {
                    shouldDispose = true;
                }
                else
                {
                    _timer = timer;
                }
            }

            if (shouldDispose)
            {
                timer.Dispose();
            }
        }

        public bool Cancel()
        {
            ITimer? timer;
            lock (_entryLock)
            {
                if (_fired || _cancelled)
                {
                    return false;
                }

                _cancelled = true;
                timer = _timer;
                _timer = null;
            }

            timer?.Dispose();
            return true;
        }

        public void OnTimerFired()
        {
            ITimer? timer;
            lock (_entryLock)
            {
                if (_fired || _cancelled)
                {
                    return;
                }

                _fired = true;
                timer = _timer;
                _timer = null;
            }

            timer?.Dispose();

            lock (owner._gate)
            {
                owner._pendingRedeliveries.Remove(this);
                if (owner._state != TransportState.Started || shutdownToken.IsCancellationRequested)
                {
                    return;
                }
            }

            if (queue.Channel.Writer.TryWrite(message))
            {
                return;
            }

            if (!shutdownToken.IsCancellationRequested)
            {
                owner.EnqueueBackpressureRedelivery(queue, message, shutdownToken);
            }
        }
    }

    private sealed class EndpointQueue
    {
        private readonly object _dlqGate = new();
        private readonly LinkedList<DeadLetteredMessage> _deadLetters = new();
        private readonly ConcurrentQueue<TransportMessage> _overflowRedeliveries = new();
        private readonly int _deadLetterCapacity;
        private int _overflowCount;
        private int _discardedWhileStopping;
        private int _exclusiveConsumerClaimed;

        public EndpointQueue(
            string name,
            HashSet<MessageContractId> messageTypes,
            int queueCapacity,
            int deadLetterCapacity,
            bool isTemporary)
        {
            Name = name;
            MessageTypes = messageTypes;
            _deadLetterCapacity = deadLetterCapacity;
            IsTemporary = isTemporary;
            Channel = System.Threading.Channels.Channel.CreateBounded<TransportMessage>(
                new BoundedChannelOptions(queueCapacity)
                {
                    FullMode = BoundedChannelFullMode.Wait,
                    SingleReader = false,
                    SingleWriter = false,
                    AllowSynchronousContinuations = false,
                });
        }

        public string Name { get; }

        public HashSet<MessageContractId> MessageTypes { get; }

        public bool IsTemporary { get; }

        public SemaphoreSlim AdminGate { get; } = new(1, 1);

        public Channel<TransportMessage> Channel { get; }

        public bool TryClaimExclusiveConsumer() =>
            Interlocked.CompareExchange(ref _exclusiveConsumerClaimed, 1, 0) == 0;

        public void CompleteWriter() => Channel.Writer.TryComplete();

        public void EnqueueOverflowRedelivery(TransportMessage message)
        {
            _overflowRedeliveries.Enqueue(message);
            Interlocked.Increment(ref _overflowCount);
        }

        public bool TryDequeueOverflowRedelivery(out TransportMessage message)
        {
            if (Volatile.Read(ref _overflowCount) == 0)
            {
                message = null!;
                return false;
            }

            if (_overflowRedeliveries.TryDequeue(out message!))
            {
                Interlocked.Decrement(ref _overflowCount);
                return true;
            }

            return false;
        }

        public void RecordDiscardedWhileStopping() => Interlocked.Increment(ref _discardedWhileStopping);

        public int DiscardRemainingMessages()
        {
            var count = Interlocked.Exchange(ref _discardedWhileStopping, 0);
            while (_overflowRedeliveries.TryDequeue(out _))
            {
                Interlocked.Decrement(ref _overflowCount);
                count++;
            }

            var reader = Channel.Reader;
            while (reader.TryRead(out _))
            {
                count++;
            }

            return count;
        }

        public void AddDeadLetter(DeadLetteredMessage deadLetter)
        {
            lock (_dlqGate)
            {
                if (_deadLetters.Count >= _deadLetterCapacity)
                {
                    _deadLetters.RemoveFirst();
                }

                _deadLetters.AddLast(deadLetter);
            }
        }

        public DeadLetteredMessage[] GetDeadLettersSnapshot()
        {
            lock (_dlqGate)
            {
                return _deadLetters.Count == 0
                    ? Array.Empty<DeadLetteredMessage>()
                    : _deadLetters.ToArray();
            }
        }

        public DeadLetterMessageInfo[] InspectDeadLetters(int maxMessages)
        {
            lock (_dlqGate)
            {
                if (_deadLetters.Count == 0)
                {
                    return Array.Empty<DeadLetterMessageInfo>();
                }

                var take = Math.Min(maxMessages, _deadLetters.Count);
                var result = new DeadLetterMessageInfo[take];
                var node = _deadLetters.First;
                for (var i = 0; i < take && node is not null; i++, node = node.Next)
                {
                    var dl = node.Value;
                    var env = dl.Message.Envelope;
                    result[i] = new DeadLetterMessageInfo(
                        MessageId: env.MessageId,
                        MessageType: env.MessageType,
                        SchemaVersion: env.SchemaVersion,
                        Reason: dl.Reason,
                        ExceptionType: dl.ExceptionType,
                        CreatedAtUtc: env.CreatedAtUtc,
                        CorrelationId: env.CorrelationId);
                }

                return result;
            }
        }

        public bool TryDequeueOldestDeadLetter(out DeadLetteredMessage item)
        {
            lock (_dlqGate)
            {
                if (_deadLetters.First is { } first)
                {
                    item = first.Value;
                    _deadLetters.RemoveFirst();
                    return true;
                }

                item = null!;
                return false;
            }
        }

        public int DeadLetterCount
        {
            get
            {
                lock (_dlqGate)
                {
                    return _deadLetters.Count;
                }
            }
        }

        public void RestoreFrontDeadLetter(DeadLetteredMessage item)
        {
            lock (_dlqGate)
            {
                // The restored item is older than every retained entry. When the DLQ was refilled to capacity
                // meanwhile, honour the documented "drop oldest" policy by discarding the restored item itself.
                if (_deadLetters.Count >= _deadLetterCapacity)
                {
                    return;
                }

                _deadLetters.AddFirst(item);
            }
        }
    }

    private sealed class InMemoryTransportConsumer : ITransportConsumer
    {
        private enum ConsumerState
        {
            Created = 0,
            Started = 1,
            Stopping = 2,
            Stopped = 3,
            Disposed = 4,
        }

        private readonly string _transportName;
        private readonly EndpointQueue _queue;
        private readonly TransportMessageHandler _handler;
        private readonly ILogger<InMemoryTransport> _logger;
        private readonly TimeSpan _workerDisposeTimeout;
        private readonly object _gate = new();
        private readonly CancellationTokenSource _readLoopCts = new();
        private readonly CancellationTokenSource _inFlightCts = new();
        private readonly CancellationToken _readLoopToken;
        private readonly CancellationToken _inFlightToken;

        private volatile bool _stopReading;
        private ConsumerState _state = ConsumerState.Created;
        private Task[]? _workers;

        public InMemoryTransportConsumer(
            EndpointDefinition endpoint,
            string transportName,
            EndpointQueue queue,
            TransportMessageHandler handler,
            ILogger<InMemoryTransport> logger,
            TimeSpan workerDisposeTimeout)
        {
            Endpoint = endpoint;
            _transportName = transportName;
            _queue = queue;
            _handler = handler;
            _logger = logger;
            _workerDisposeTimeout = workerDisposeTimeout;
            _readLoopToken = _readLoopCts.Token;
            _inFlightToken = _inFlightCts.Token;
        }

        public EndpointDefinition Endpoint { get; }

        public Task Start(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();

            lock (_gate)
            {
                if (_state != ConsumerState.Created)
                {
                    throw new InvalidOperationException($"Consumer for endpoint '{Endpoint.Name}' has already been started or stopped.");
                }

                _state = ConsumerState.Started;
                var workerCount = Endpoint.ConcurrentMessageLimit ?? 1;
                _workers = new Task[workerCount];
                for (var i = 0; i < workerCount; i++)
                {
                    _workers[i] = Task.Run(RunWorkerAsync, CancellationToken.None);
                }
            }

            return Task.CompletedTask;
        }

        public void BeginStopping()
        {
            lock (_gate)
            {
                if (_state is ConsumerState.Stopped or ConsumerState.Disposed)
                {
                    return;
                }

                if (_state == ConsumerState.Created)
                {
                    _state = ConsumerState.Stopped;
                    return;
                }

                _state = ConsumerState.Stopping;
            }

            // Immediately stop dequeuing new messages and unblock writers waiting on a full channel.
            _stopReading = true;
            CancelReadLoop();
            _queue.CompleteWriter();
        }

        public void BeginDispose()
        {
            _stopReading = true;
            _queue.CompleteWriter();
            CancelInFlight();
        }

        public async Task Stop(CancellationToken cancellationToken = default)
        {
            Task[]? workers;
            lock (_gate)
            {
                if (_state is ConsumerState.Stopped or ConsumerState.Disposed)
                {
                    return;
                }

                if (_state == ConsumerState.Created)
                {
                    _state = ConsumerState.Stopped;
                    return;
                }

                _state = ConsumerState.Stopping;
                workers = _workers;
            }

            // Phase 1: stop reading new items and complete writer immediately.
            _stopReading = true;
            CancelReadLoop();
            _queue.CompleteWriter();

            // Phase 2: wait for in-flight handlers to finish unless stop cancellationToken fires.
            if (workers is not null && workers.Length > 0)
            {
                var allWorkers = Task.WhenAll(workers);
                if (!allWorkers.IsCompleted)
                {
                    using var reg = cancellationToken.Register(static state => ((InMemoryTransportConsumer)state!).CancelInFlight(), this);
                    try
                    {
                        await allWorkers.WaitAsync(cancellationToken).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                    {
                        CancelInFlight();
                    }
                }
            }

            var discarded = _queue.DiscardRemainingMessages();
            if (discarded > 0)
            {
                SafeLog(() => InMemoryTransportLog.QueuedMessagesDiscarded(_logger, _transportName, Endpoint.Name, discarded));
            }

            lock (_gate)
            {
                if (_state == ConsumerState.Stopping)
                {
                    _state = ConsumerState.Stopped;
                }
            }
        }

        public async ValueTask DisposeAsync()
        {
            Task[]? workers;
            bool shouldCancel;

            lock (_gate)
            {
                if (_state == ConsumerState.Disposed)
                {
                    return;
                }

                shouldCancel = _state is ConsumerState.Started or ConsumerState.Stopping;
                _state = ConsumerState.Disposed;
                workers = _workers;
            }

            if (shouldCancel)
            {
                _stopReading = true;
                _queue.CompleteWriter();
                CancelInFlight();
            }

            var timedOut = false;
            if (workers is not null && workers.Length > 0)
            {
                var allWorkers = Task.WhenAll(workers);
                if (!allWorkers.IsCompleted)
                {
                    try
                    {
                        await allWorkers.WaitAsync(_workerDisposeTimeout).ConfigureAwait(false);
                    }
                    catch (TimeoutException)
                    {
                        timedOut = true;
                        SafeLog(() => InMemoryTransportLog.ConsumerDisposeTimedOut(
                            _logger,
                            _transportName,
                            Endpoint.Name,
                            (int)_workerDisposeTimeout.TotalSeconds));
                    }
                }
            }

            if (!timedOut)
            {
                _readLoopCts.Dispose();
                _inFlightCts.Dispose();
            }
        }

        private void CancelReadLoop()
        {
            try
            {
                _readLoopCts.Cancel();
            }
            catch (ObjectDisposedException)
            {
            }
        }

        private void CancelInFlight()
        {
            CancelReadLoop();

            try
            {
                _inFlightCts.Cancel();
            }
            catch (ObjectDisposedException)
            {
            }
        }

        private async Task RunWorkerAsync()
        {
            var reader = _queue.Channel.Reader;
            try
            {
                while (!_stopReading)
                {
                    while (!_stopReading && _queue.TryDequeueOverflowRedelivery(out var redelivered))
                    {
                        if (_stopReading)
                        {
                            _queue.RecordDiscardedWhileStopping();
                            break;
                        }

                        var redeliveryTask = ProcessMessageAsync(redelivered);
                        if (!redeliveryTask.IsCompletedSuccessfully)
                        {
                            await redeliveryTask.ConfigureAwait(false);
                        }
                    }

                    if (_stopReading || !await reader.WaitToReadAsync(_readLoopToken).ConfigureAwait(false))
                    {
                        break;
                    }

                    while (!_stopReading)
                    {
                        if (_queue.TryDequeueOverflowRedelivery(out var redelivered))
                        {
                            if (_stopReading)
                            {
                                _queue.RecordDiscardedWhileStopping();
                                break;
                            }

                            var redeliveryTask = ProcessMessageAsync(redelivered);
                            if (!redeliveryTask.IsCompletedSuccessfully)
                            {
                                await redeliveryTask.ConfigureAwait(false);
                            }

                            continue;
                        }

                        if (!reader.TryRead(out var message))
                        {
                            break;
                        }

                        if (_stopReading)
                        {
                            _queue.RecordDiscardedWhileStopping();
                            break;
                        }

                        var processTask = ProcessMessageAsync(message);
                        if (!processTask.IsCompletedSuccessfully)
                        {
                            await processTask.ConfigureAwait(false);
                        }
                    }
                }
            }
            catch (OperationCanceledException) when (_readLoopToken.IsCancellationRequested)
            {
                // Shutdown requested; unread items in the non-durable queue are discarded.
            }
            catch (ObjectDisposedException)
            {
                // Disposed during shutdown.
            }
        }

        private Task ProcessMessageAsync(TransportMessage message)
        {
            Task handlerTask;
            try
            {
                handlerTask = _handler(message, _inFlightToken);
            }
            catch (Exception ex)
            {
                HandleMessageException(message, ex);
                return Task.CompletedTask;
            }

            return handlerTask.IsCompletedSuccessfully
                ? Task.CompletedTask
                : AwaitProcessMessageAsync(message, handlerTask);
        }

        private async Task AwaitProcessMessageAsync(TransportMessage message, Task handlerTask)
        {
            try
            {
                await handlerTask.ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                HandleMessageException(message, ex);
            }
        }

        private void HandleMessageException(TransportMessage message, Exception ex)
        {
            if (ex is OperationCanceledException && _inFlightToken.IsCancellationRequested)
            {
                // Transport stop cancelled in-flight handling: abandon (non-durable InMemory discards without dead-lettering).
                SafeLog(() => InMemoryTransportLog.MessageAbandoned(
                    _logger,
                    message.TransportName,
                    message.EndpointName));
                return;
            }

            if (ex is SimulatedCrashException)
            {
                // Test-only seam (tech-design-p4-p5 §6.5): simulate crash before ACK — neither ack nor dead-letter; requeue with DeliveryCount + 1.
                if (!_stopReading && !_inFlightToken.IsCancellationRequested)
                {
                    var redelivery = new TransportMessage(
                        CloneEnvelope(message.Envelope),
                        message.TransportName,
                        message.EndpointName,
                        checked(message.DeliveryCount + 1),
                        message.RedeliveryCount)
                    {
                        ReplyTo = message.ReplyTo,
                        InReplyTo = message.InReplyTo,
                    };

                    if (!_queue.Channel.Writer.TryWrite(redelivery) && !_stopReading && !_inFlightToken.IsCancellationRequested)
                    {
                        _queue.EnqueueOverflowRedelivery(redelivery);
                    }
                }

                return;
            }

            if (ex is MessageRejectedException)
            {
                var exType = ex.GetType().FullName;
                if (_queue.IsTemporary)
                {
                    SafeLog(() => InMemoryTransportLog.TemporaryMessageDiscarded(
                        _logger,
                        message.TransportName,
                        message.EndpointName,
                        "rejected",
                        exType));
                    return;
                }

                _queue.AddDeadLetter(new DeadLetteredMessage(message, "rejected", exType));
                SafeLog(() => InMemoryTransportLog.MessageRejectedDeadLettered(
                    _logger,
                    message.TransportName,
                    message.EndpointName,
                    "rejected",
                    exType));
                return;
            }

            var faultedType = ex.GetType().FullName;
            if (_queue.IsTemporary)
            {
                SafeLog(() => InMemoryTransportLog.TemporaryMessageDiscarded(
                    _logger,
                    message.TransportName,
                    message.EndpointName,
                    "consumer-faulted",
                    faultedType));
                return;
            }

            _queue.AddDeadLetter(new DeadLetteredMessage(message, "consumer-faulted", faultedType));
            var safeId = SanitizeForLog(message.Envelope.MessageId);
            SafeLog(() => InMemoryTransportLog.MessageFaultedDeadLettered(
                _logger,
                message.TransportName,
                message.EndpointName,
                safeId,
                "consumer-faulted",
                faultedType));
        }
    }
}

internal static partial class InMemoryTransportLog
{
    [LoggerMessage(
        EventId = 1001,
        Level = LogLevel.Warning,
        Message = "Message on transport '{TransportName}' endpoint '{EndpointName}' was rejected and dead-lettered (reason='{Reason}', exceptionType='{ExceptionType}').")]
    public static partial void MessageRejectedDeadLettered(
        ILogger logger,
        string transportName,
        string endpointName,
        string reason,
        string? exceptionType);

    [LoggerMessage(
        EventId = 1002,
        Level = LogLevel.Warning,
        Message = "Message '{MessageId}' on transport '{TransportName}' endpoint '{EndpointName}' faulted and was dead-lettered (reason='{Reason}', exceptionType='{ExceptionType}').")]
    public static partial void MessageFaultedDeadLettered(
        ILogger logger,
        string transportName,
        string endpointName,
        string messageId,
        string reason,
        string? exceptionType);

    [LoggerMessage(
        EventId = 1003,
        Level = LogLevel.Information,
        Message = "In-flight message on transport '{TransportName}' endpoint '{EndpointName}' was abandoned due to transport shutdown.")]
    public static partial void MessageAbandoned(
        ILogger logger,
        string transportName,
        string endpointName);

    [LoggerMessage(
        EventId = 1004,
        Level = LogLevel.Information,
        Message = "Discarded {DiscardedCount} queued message(s) on non-durable transport '{TransportName}' endpoint '{EndpointName}' during shutdown.")]
    public static partial void QueuedMessagesDiscarded(
        ILogger logger,
        string transportName,
        string endpointName,
        int discardedCount);

    [LoggerMessage(
        EventId = 1005,
        Level = LogLevel.Warning,
        Message = "Timed out after {TimeoutSeconds}s waiting for consumer workers to exit during DisposeAsync on transport '{TransportName}' endpoint '{EndpointName}'; abandoning remaining workers.")]
    public static partial void ConsumerDisposeTimedOut(
        ILogger logger,
        string transportName,
        string endpointName,
        int timeoutSeconds);

    [LoggerMessage(
        EventId = 2601,
        Level = LogLevel.Information,
        Message = "Cancelled {TimerCount} pending delayed redelivery timer(s) on non-durable transport '{TransportName}' during shutdown.")]
    public static partial void RedeliveryTimersCancelled(
        ILogger logger,
        string transportName,
        int timerCount);

    [LoggerMessage(
        EventId = 2602,
        Level = LogLevel.Warning,
        Message = "Message on temporary endpoint '{EndpointName}' of transport '{TransportName}' was discarded without dead-lettering (reason='{Reason}', exceptionType='{ExceptionType}').")]
    public static partial void TemporaryMessageDiscarded(
        ILogger logger,
        string transportName,
        string endpointName,
        string reason,
        string? exceptionType);
}
