using System.Collections.Concurrent;
using System.Text;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Aster.Messaging.Transport.InMemory;

/// <summary>
/// Deterministic, in-process messaging transport intended for automated testing and local development.
/// <para>
/// <b>Non-durable:</b> All queued messages and dead letters live exclusively in process memory and are lost on shutdown or crash.
/// This transport does NOT guarantee at-least-once delivery across stop, crash, or faults: queued messages that have not started
/// processing when <see cref="Stop"/> is called and in-flight messages cancelled during shutdown are discarded without dead-lettering.
/// </para>
/// <para>
/// <b>Publish fan-out and ordering:</b> Fan-out <see cref="ITransportPublisher.Publish"/> across multiple bound endpoints is not atomic
/// and may deliver to a subset of endpoints if cancelled or stopped mid-publish. <see cref="ITransportCapabilities.Ordering"/> is
/// <see langword="false"/> across the transport; FIFO ordering per endpoint is only preserved when <c>ConcurrentMessageLimit</c> is 1.
/// </para>
/// </summary>
public sealed class InMemoryTransport : IMessageTransport
{
    private const int MaxConcurrentMessageLimit = 1_024;
    private const int MaxLogTokenLength = 128;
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
    };

    private readonly ILogger<InMemoryTransport> _logger;
    private readonly object _gate = new();
    private readonly Dictionary<string, EndpointQueue> _endpoints = new(StringComparer.Ordinal);
    private readonly Dictionary<MessageContractId, EndpointQueue[]> _bindings = new();
    private readonly List<InMemoryTransportConsumer> _consumers = [];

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
        }

        // Phase 1: Stop reading and complete all channel writers immediately across every endpoint/consumer.
        foreach (var queue in queues)
        {
            queue.CompleteWriter();
        }

        foreach (var consumer in consumers)
        {
            consumer.BeginStopping();
        }

        // Phase 2: Wait for in-flight handlers across all consumers concurrently.
        if (consumers.Length > 0)
        {
            var stopTasks = new Task[consumers.Length];
            for (var i = 0; i < consumers.Length; i++)
            {
                stopTasks[i] = consumers[i].Stop(cancellationToken);
            }

            await Task.WhenAll(stopTasks).ConfigureAwait(false);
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
        }

        // Phase 1: Unblock writers and cancel all consumer read/in-flight tokens before awaiting cleanup.
        foreach (var queue in queues)
        {
            queue.CompleteWriter();
        }

        foreach (var consumer in consumers)
        {
            consumer.BeginDispose();
        }

        // Phase 2: Wait for all consumers' workers and async cleanup to finish.
        if (consumers.Length > 0)
        {
            var disposeTasks = new Task[consumers.Length];
            for (var i = 0; i < consumers.Length; i++)
            {
                disposeTasks[i] = consumers[i].DisposeAsync().AsTask();
            }

            await Task.WhenAll(disposeTasks).ConfigureAwait(false);
        }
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

        var newContractSet = new HashSet<MessageContractId>(endpoint.MessageTypes);

        lock (_gate)
        {
            EnsureStartedLocked();

            if (_endpoints.TryGetValue(endpoint.Name, out var existing))
            {
                if (existing.MessageTypes.SetEquals(newContractSet))
                {
                    return Task.CompletedTask;
                }

                throw new InvalidOperationException(
                    $"Endpoint '{endpoint.Name}' is already provisioned with a different set of message contracts.");
            }

            var queue = new EndpointQueue(endpoint.Name, newContractSet, _queueCapacity, _deadLetterCapacity);
            _endpoints.Add(endpoint.Name, queue);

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

        return Task.CompletedTask;
    }

    private async Task<TransportPublishResult> PublishCore(MessageEnvelope envelope, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        cancellationToken.ThrowIfCancellationRequested();

        EndpointQueue[]? targets;
        string transportName;

        lock (_gate)
        {
            EnsureStartedLocked();
            transportName = _transportName;
            var key = new MessageContractId(envelope.MessageType, envelope.SchemaVersion);
            _bindings.TryGetValue(key, out targets);
        }

        ValidateReservedHeaders(envelope);

        if (targets is null || targets.Length == 0)
        {
            return new TransportPublishResult(Confirmed: true, Routed: false);
        }

        foreach (var target in targets)
        {
            var cloned = CloneEnvelope(envelope);
            var transportMessage = new TransportMessage(cloned, transportName, target.Name, deliveryCount: 1);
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

        return new TransportPublishResult(Confirmed: true, Routed: true);
    }

    private async Task<TransportPublishResult> SendCore(MessageEnvelope envelope, string destination, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(envelope);
        ArgumentException.ThrowIfNullOrEmpty(destination);
        cancellationToken.ThrowIfCancellationRequested();

        EndpointQueue? target;
        string transportName;

        lock (_gate)
        {
            EnsureStartedLocked();
            transportName = _transportName;
            _endpoints.TryGetValue(destination, out target);
        }

        ValidateReservedHeaders(envelope);

        if (target is null)
        {
            return new TransportPublishResult(Confirmed: true, Routed: false, Reason: "Destination endpoint not found.");
        }

        var cloned = CloneEnvelope(envelope);
        var transportMessage = new TransportMessage(cloned, transportName, target.Name, deliveryCount: 1);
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

        return new TransportPublishResult(Confirmed: true, Routed: true);
    }

    private static void ValidateReservedHeaders(MessageEnvelope envelope)
    {
        if (envelope.Headers is null || envelope.Headers.Count == 0)
        {
            return;
        }

        foreach (var kvp in envelope.Headers)
        {
            if (kvp.Key is not null
                && (kvp.Key.StartsWith("aster-", StringComparison.OrdinalIgnoreCase)
                    || string.Equals(kvp.Key, "traceparent", StringComparison.OrdinalIgnoreCase)))
            {
                throw new ArgumentException(
                    $"Header key '{kvp.Key}' is reserved and cannot be used in message headers.",
                    nameof(envelope));
            }
        }
    }

    private static MessageEnvelope CloneEnvelope(MessageEnvelope source)
    {
        var bodyCopy = source.Body.ToArray();
        var headersCopy = source.Headers.Count == 0
            ? (IReadOnlyDictionary<string, string>)new Dictionary<string, string>(StringComparer.Ordinal)
            : new Dictionary<string, string>(source.Headers, StringComparer.Ordinal);

        return source with
        {
            Headers = headersCopy,
            Body = bodyCopy,
        };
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

    private sealed class InMemoryTransportPublisher(InMemoryTransport owner) : ITransportPublisher
    {
        public Task<TransportPublishResult> Publish(MessageEnvelope envelope, CancellationToken cancellationToken = default) =>
            owner.PublishCore(envelope, cancellationToken);

        public Task<TransportPublishResult> Send(MessageEnvelope envelope, string destination, CancellationToken cancellationToken = default) =>
            owner.SendCore(envelope, destination, cancellationToken);
    }

    private sealed class InMemoryEndpointProvisioner(InMemoryTransport owner) : IEndpointProvisioner
    {
        public Task Provision(EndpointDefinition endpoint, CancellationToken cancellationToken = default) =>
            owner.ProvisionCore(endpoint, cancellationToken);
    }

    private sealed class EndpointQueue
    {
        private readonly object _dlqGate = new();
        private readonly Queue<DeadLetteredMessage> _deadLetters;
        private readonly ConcurrentQueue<TransportMessage> _overflowRedeliveries = new();
        private readonly int _deadLetterCapacity;
        private int _discardedWhileStopping;

        public EndpointQueue(string name, HashSet<MessageContractId> messageTypes, int queueCapacity, int deadLetterCapacity)
        {
            Name = name;
            MessageTypes = messageTypes;
            _deadLetterCapacity = deadLetterCapacity;
            _deadLetters = new Queue<DeadLetteredMessage>(Math.Min(deadLetterCapacity, 64));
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

        public Channel<TransportMessage> Channel { get; }

        public void CompleteWriter() => Channel.Writer.TryComplete();

        public void EnqueueOverflowRedelivery(TransportMessage message) => _overflowRedeliveries.Enqueue(message);

        public bool TryDequeueOverflowRedelivery(out TransportMessage message) =>
            _overflowRedeliveries.TryDequeue(out message!);

        public void RecordDiscardedWhileStopping() => Interlocked.Increment(ref _discardedWhileStopping);

        public int DiscardRemainingMessages()
        {
            var count = Interlocked.Exchange(ref _discardedWhileStopping, 0);
            while (_overflowRedeliveries.TryDequeue(out _))
            {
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
                    _deadLetters.Dequeue();
                }

                _deadLetters.Enqueue(deadLetter);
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

                        await ProcessMessageAsync(redelivered).ConfigureAwait(false);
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

                            await ProcessMessageAsync(redelivered).ConfigureAwait(false);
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

                        await ProcessMessageAsync(message).ConfigureAwait(false);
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

        private async Task ProcessMessageAsync(TransportMessage message)
        {
            try
            {
                await _handler(message, _inFlightToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (_inFlightToken.IsCancellationRequested)
            {
                // Transport stop cancelled in-flight handling: abandon (non-durable InMemory discards without dead-lettering).
                SafeLog(() => InMemoryTransportLog.MessageAbandoned(
                    _logger,
                    message.TransportName,
                    message.EndpointName));
            }
            catch (Exception ex) when (ex is SimulatedCrashException)
            {
                // Test-only seam (tech-design-p4-p5 §6.5): simulate crash before ACK — neither ack nor dead-letter; requeue with DeliveryCount + 1.
                if (!_stopReading && !_inFlightToken.IsCancellationRequested)
                {
                    var redelivery = new TransportMessage(
                        CloneEnvelope(message.Envelope),
                        message.TransportName,
                        message.EndpointName,
                        checked(message.DeliveryCount + 1));

                    if (!_queue.Channel.Writer.TryWrite(redelivery) && !_stopReading && !_inFlightToken.IsCancellationRequested)
                    {
                        _queue.EnqueueOverflowRedelivery(redelivery);
                    }
                }
            }
            catch (MessageRejectedException ex)
            {
                var exType = ex.GetType().FullName;
                _queue.AddDeadLetter(new DeadLetteredMessage(message, "rejected", exType));
                SafeLog(() => InMemoryTransportLog.MessageRejectedDeadLettered(
                    _logger,
                    message.TransportName,
                    message.EndpointName,
                    "rejected",
                    exType));
            }
            catch (Exception ex)
            {
                var exType = ex.GetType().FullName;
                _queue.AddDeadLetter(new DeadLetteredMessage(message, "consumer-faulted", exType));
                var safeId = SanitizeForLog(message.Envelope.MessageId);
                SafeLog(() => InMemoryTransportLog.MessageFaultedDeadLettered(
                    _logger,
                    message.TransportName,
                    message.EndpointName,
                    safeId,
                    "consumer-faulted",
                    exType));
            }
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
}
