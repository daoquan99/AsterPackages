using System.Threading.Channels;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Aster.Messaging.Transport.InMemory;

/// <summary>
/// Deterministic, in-process messaging transport intended for automated testing and local development.
/// <para>
/// <b>Non-durable:</b> All queued messages and dead letters live exclusively in process memory and are lost on shutdown or crash.
/// Messages abandoned during shutdown cancellation are discarded and are not moved to the dead-letter store.
/// </para>
/// <para>
/// <b>Delivery semantics:</b> At-least-once (not exactly-once). <see cref="ITransportCapabilities.Ordering"/> is <see langword="false"/>
/// across the transport; FIFO ordering per endpoint is only preserved when <c>ConcurrentMessageLimit</c> is 1.
/// </para>
/// </summary>
public sealed class InMemoryTransport : IMessageTransport
{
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
            queues = _endpoints.Values.ToArray();
            consumers = _consumers.ToArray();
        }

        // Complete all channel writers immediately to unblock any publish/send waiting on a full queue.
        foreach (var queue in queues)
        {
            queue.CompleteWriter();
        }

        foreach (var consumer in consumers)
        {
            await consumer.Stop(cancellationToken).ConfigureAwait(false);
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

        if (endpoint.ConcurrentMessageLimit is <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(endpoint), "ConcurrentMessageLimit must be greater than zero when specified.");
        }

        EndpointQueue queue;
        lock (_gate)
        {
            EnsureStartedLocked();

            if (!_endpoints.TryGetValue(endpoint.Name, out queue!))
            {
                throw new InvalidOperationException($"Endpoint '{endpoint.Name}' has not been provisioned on transport '{_transportName}'.");
            }

            var consumer = new InMemoryTransportConsumer(endpoint, queue, handler, _logger);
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

        foreach (var queue in queues)
        {
            queue.CompleteWriter();
        }

        foreach (var consumer in consumers)
        {
            await consumer.DisposeAsync().ConfigureAwait(false);
        }
    }

    private void EnsureStartedLocked()
    {
        if (_state != TransportState.Started)
        {
            throw new InvalidOperationException($"InMemoryTransport is in state '{_state}' and is not accepting operations.");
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
                throw new InvalidOperationException("InMemoryTransport is stopping or stopped.");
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
            throw new InvalidOperationException("InMemoryTransport is stopping or stopped.");
        }

        return new TransportPublishResult(Confirmed: true, Routed: true);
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
        private readonly int _deadLetterCapacity;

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

        private readonly EndpointQueue _queue;
        private readonly TransportMessageHandler _handler;
        private readonly ILogger<InMemoryTransport> _logger;
        private readonly object _gate = new();
        private readonly CancellationTokenSource _readLoopCts = new();
        private readonly CancellationTokenSource _inFlightCts = new();
        private readonly CancellationToken _readLoopToken;
        private readonly CancellationToken _inFlightToken;

        private ConsumerState _state = ConsumerState.Created;
        private Task[]? _workers;

        public InMemoryTransportConsumer(
            EndpointDefinition endpoint,
            EndpointQueue queue,
            TransportMessageHandler handler,
            ILogger<InMemoryTransport> logger)
        {
            Endpoint = endpoint;
            _queue = queue;
            _handler = handler;
            _logger = logger;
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

            // Unblock any writer blocked on a full queue for this endpoint.
            _queue.CompleteWriter();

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

            lock (_gate)
            {
                if (_state == ConsumerState.Stopping)
                {
                    _state = ConsumerState.Stopped;
                }
            }
        }

        public ValueTask DisposeAsync()
        {
            bool shouldCancel;
            lock (_gate)
            {
                if (_state == ConsumerState.Disposed)
                {
                    return ValueTask.CompletedTask;
                }

                shouldCancel = _state is ConsumerState.Started or ConsumerState.Stopping;
                _state = ConsumerState.Disposed;
            }

            if (shouldCancel)
            {
                _queue.CompleteWriter();
                CancelInFlight();
            }

            _readLoopCts.Dispose();
            _inFlightCts.Dispose();
            return ValueTask.CompletedTask;
        }

        private void CancelInFlight()
        {
            try
            {
                _readLoopCts.Cancel();
            }
            catch (ObjectDisposedException)
            {
            }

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
                while (await reader.WaitToReadAsync(_readLoopToken).ConfigureAwait(false))
                {
                    while (!_readLoopToken.IsCancellationRequested && reader.TryRead(out var message))
                    {
                        await ProcessMessageAsync(message).ConfigureAwait(false);
                    }
                }
            }
            catch (OperationCanceledException) when (_readLoopToken.IsCancellationRequested)
            {
                // Shutdown cancellation requested; unread items in the non-durable queue are abandoned.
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
                InMemoryTransportLog.MessageAbandoned(_logger, message.TransportName, message.EndpointName, message.Envelope.MessageId, message.Envelope.MessageType);
            }
            catch (MessageRejectedException ex)
            {
                var exType = ex.GetType().FullName;
                _queue.AddDeadLetter(new DeadLetteredMessage(message, "rejected", exType));
                InMemoryTransportLog.MessageDeadLettered(_logger, message.TransportName, message.EndpointName, message.Envelope.MessageId, message.Envelope.MessageType, "rejected", exType);
            }
            catch (Exception ex)
            {
                var exType = ex.GetType().FullName;
                _queue.AddDeadLetter(new DeadLetteredMessage(message, "consumer-faulted", exType));
                InMemoryTransportLog.MessageDeadLettered(_logger, message.TransportName, message.EndpointName, message.Envelope.MessageId, message.Envelope.MessageType, "consumer-faulted", exType);
            }
        }
    }
}

internal static partial class InMemoryTransportLog
{
    [LoggerMessage(
        EventId = 1001,
        Level = LogLevel.Warning,
        Message = "Message '{MessageId}' of type '{MessageType}' on transport '{TransportName}' endpoint '{EndpointName}' was dead-lettered (reason='{Reason}', exceptionType='{ExceptionType}').")]
    public static partial void MessageDeadLettered(
        ILogger logger,
        string transportName,
        string endpointName,
        string messageId,
        string messageType,
        string reason,
        string? exceptionType);

    [LoggerMessage(
        EventId = 1002,
        Level = LogLevel.Information,
        Message = "Message '{MessageId}' of type '{MessageType}' on transport '{TransportName}' endpoint '{EndpointName}' was abandoned due to transport shutdown.")]
    public static partial void MessageAbandoned(
        ILogger logger,
        string transportName,
        string endpointName,
        string messageId,
        string messageType);
}
