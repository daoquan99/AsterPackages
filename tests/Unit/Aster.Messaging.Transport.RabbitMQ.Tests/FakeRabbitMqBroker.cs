using System.Collections.Concurrent;
using System.Net;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;

namespace Aster.Messaging.Transport.RabbitMQ.Tests;

internal sealed record AckRecord(ulong DeliveryTag, bool Multiple);

internal sealed record NackRecord(ulong DeliveryTag, bool Multiple, bool Requeue);

internal sealed record RejectRecord(ulong DeliveryTag, bool Requeue);

internal sealed record DeadLetterPublishRecord(string Exchange, string RoutingKey, IReadOnlyBasicProperties Properties, byte[] Body);

internal sealed record BrokerQueuedMessage(
    string MessageId,
    string MessageType,
    int SchemaVersion,
    byte[] Body,
    BasicProperties Properties,
    int DeliveryAttempts = 0);

internal sealed record PublishedRecord(
    string? ConnectionName,
    string Exchange,
    string RoutingKey,
    IReadOnlyBasicProperties Properties,
    byte[] Body);

internal sealed class FakeRabbitMqConnection : IConnection
{
    private readonly ConcurrentQueue<FakeRabbitMqChannel> _channels = new();
    private readonly object _gate = new();
    private bool _isOpen = true;
    private int _channelSeq;
    private readonly TopologyRecoveryFilter? _topologyRecoveryFilter;

    public FakeRabbitMqConnection() : this(null, null, null)
    {
    }

    public FakeRabbitMqConnection(
        FakeRabbitMqBroker? broker,
        string? clientProvidedName = null,
        TopologyRecoveryFilter? topologyRecoveryFilter = null)
    {
        Broker = broker ?? new FakeRabbitMqBroker();
        ClientProvidedName = clientProvidedName ?? "fake-connection";
        _topologyRecoveryFilter = topologyRecoveryFilter;
    }

    public FakeRabbitMqBroker Broker { get; }

    public List<CreateChannelOptions?> CreatedChannelOptions { get; } = [];

    public IReadOnlyList<FakeRabbitMqChannel> Channels => _channels.ToArray();

    public FakeRabbitMqChannel? LatestConsumerChannel =>
        _channels.LastOrDefault(c => c.ConsumedQueue is not null);

    public int LocalPort => 56720;
    public int RemotePort => 5672;
    public ushort ChannelMax { get; set; } = 2047;
    public IDictionary<string, object?> ClientProperties { get; } = new Dictionary<string, object?>();
    public ShutdownEventArgs? CloseReason { get; private set; }
    public AmqpTcpEndpoint Endpoint { get; } = new("localhost");
    public uint FrameMax => 131072;
    public TimeSpan Heartbeat => TimeSpan.FromSeconds(30);
    public bool IsOpen { get { lock (_gate) return _isOpen; } }
    public IProtocol Protocol => Protocols.AMQP_0_9_1;
    public IDictionary<string, object?> ServerProperties { get; } = new Dictionary<string, object?>();
    public IEnumerable<ShutdownReportEntry> ShutdownReport => [];
    public string? ClientProvidedName { get; }

    public event AsyncEventHandler<CallbackExceptionEventArgs>? CallbackExceptionAsync { add { } remove { } }
    public event AsyncEventHandler<ShutdownEventArgs>? ConnectionShutdownAsync;
    public event AsyncEventHandler<AsyncEventArgs>? RecoverySucceededAsync;
    public event AsyncEventHandler<ConnectionRecoveryErrorEventArgs>? ConnectionRecoveryErrorAsync { add { } remove { } }
    public event AsyncEventHandler<ConsumerTagChangedAfterRecoveryEventArgs>? ConsumerTagChangeAfterRecoveryAsync { add { } remove { } }
    public event AsyncEventHandler<QueueNameChangedAfterRecoveryEventArgs>? QueueNameChangedAfterRecoveryAsync { add { } remove { } }
    public event AsyncEventHandler<RecoveringConsumerEventArgs>? RecoveringConsumerAsync { add { } remove { } }
    public event AsyncEventHandler<ConnectionBlockedEventArgs>? ConnectionBlockedAsync
    {
        add
        {
            _connectionBlockedAsync += value;
            OnConnectionBlockedSubscribed?.Invoke(this);
        }
        remove => _connectionBlockedAsync -= value;
    }

    public event AsyncEventHandler<AsyncEventArgs>? ConnectionUnblockedAsync;

    private AsyncEventHandler<ConnectionBlockedEventArgs>? _connectionBlockedAsync;

    public Action<FakeRabbitMqConnection>? OnConnectionBlockedSubscribed { get; set; }

    public Task<IChannel> CreateChannelAsync(CreateChannelOptions? options = null, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            if (!_isOpen)
            {
                throw new AlreadyClosedException(CloseReason ?? new ShutdownEventArgs(ShutdownInitiator.Application, 200, "Closed"));
            }

            CreatedChannelOptions.Add(options);
            var num = Interlocked.Increment(ref _channelSeq);
            var channel = new FakeRabbitMqChannel(num, options, Broker, this);
            _channels.Enqueue(channel);
            return Task.FromResult<IChannel>(channel);
        }
    }

    public Task UpdateSecretAsync(string newSecret, string reason, CancellationToken cancellationToken = default) => Task.CompletedTask;

    public Task CloseAsync(ushort reasonCode, string reasonText, TimeSpan timeout, bool abort, CancellationToken cancellationToken = default)
        => CloseInternalAsync(new ShutdownEventArgs(ShutdownInitiator.Application, reasonCode, reasonText));

    public Task SimulatePeerShutdownAsync(ushort replyCode = 320, string replyText = "simulated peer connection shutdown", object? senderOverride = null)
        => CloseInternalAsync(new ShutdownEventArgs(ShutdownInitiator.Peer, replyCode, replyText), senderOverride);

    public async Task SimulateRecoverySucceededAsync(
        bool autoRecoverOldChannels = false,
        bool honorTopologyRecoveryFilter = false)
    {
        FakeRabbitMqChannel[] channels;
        AsyncEventHandler<AsyncEventArgs>? handler;
        lock (_gate)
        {
            _isOpen = true;
            CloseReason = null;
            channels = _channels.ToArray();
            handler = RecoverySucceededAsync;
        }

        if (autoRecoverOldChannels)
        {
            foreach (var ch in channels)
            {
                if (ch.ConsumedQueue is not null && !ch.WasExplicitlyClosedByApplication)
                {
                    if (honorTopologyRecoveryFilter && _topologyRecoveryFilter?.ConsumerFilter is { } consumerFilter)
                    {
                        var recorded = new FakeRecordedConsumer(
                            ch.ConsumerTag ?? string.Empty,
                            ch.ConsumedQueue,
                            AutoAck: false,
                            Exclusive: false,
                            Arguments: null);
                        if (!consumerFilter(recorded))
                        {
                            continue;
                        }
                    }

                    ch.SimulateAutoRecoverForTest();
                }
            }
        }

        if (handler is not null)
        {
            await handler(this, new AsyncEventArgs(CancellationToken.None)).ConfigureAwait(false);
        }
    }

    public async Task SimulateConnectionDropAndRecoveryAsync(
        bool autoRecoverOldChannels = false,
        bool honorTopologyRecoveryFilter = false)
    {
        await SimulatePeerShutdownAsync().ConfigureAwait(false);
        await SimulateRecoverySucceededAsync(autoRecoverOldChannels, honorTopologyRecoveryFilter).ConfigureAwait(false);
    }

    public async Task SimulateConnectionBlockedAsync(string reason = "low memory watermark", object? senderOverride = null)
    {
        AsyncEventHandler<ConnectionBlockedEventArgs>? handler;
        lock (_gate)
        {
            handler = _connectionBlockedAsync;
        }

        if (handler is not null)
        {
            await handler(senderOverride ?? this, new ConnectionBlockedEventArgs(reason, CancellationToken.None)).ConfigureAwait(false);
        }
    }

    public async Task SimulateConnectionUnblockedAsync(object? senderOverride = null)
    {
        AsyncEventHandler<AsyncEventArgs>? handler;
        lock (_gate)
        {
            handler = ConnectionUnblockedAsync;
        }

        if (handler is not null)
        {
            await handler(senderOverride ?? this, new AsyncEventArgs(CancellationToken.None)).ConfigureAwait(false);
        }
    }

    private sealed record FakeRecordedConsumer(
        string ConsumerTag,
        string Queue,
        bool AutoAck,
        bool Exclusive,
        IDictionary<string, object?>? Arguments) : IRecordedConsumer;

    private async Task CloseInternalAsync(ShutdownEventArgs args, object? senderOverride = null)
    {
        FakeRabbitMqChannel[] channels;
        AsyncEventHandler<ShutdownEventArgs>? handler;
        lock (_gate)
        {
            if (!_isOpen)
            {
                return;
            }

            _isOpen = false;
            CloseReason = args;
            channels = _channels.ToArray();
            handler = ConnectionShutdownAsync;
        }

        foreach (var ch in channels)
        {
            await ch.CloseAsync(args, abort: false, CancellationToken.None).ConfigureAwait(false);
        }

        if (handler is not null)
        {
            await handler(senderOverride ?? this, args).ConfigureAwait(false);
        }
    }

    public ValueTask DisposeAsync() => new(CloseAsync(200, "Dispose", TimeSpan.FromSeconds(1), false));

    public void Dispose() => CloseAsync(200, "Dispose", TimeSpan.FromSeconds(1), false).GetAwaiter().GetResult();
}

internal sealed class FakeRabbitMqBroker
{
    private readonly object _gate = new();
    private readonly Dictionary<string, Queue<BrokerQueuedMessage>> _queues = new(StringComparer.Ordinal);
    private readonly List<DeadLetterPublishRecord> _deadLetters = [];
    private readonly List<PublishedRecord> _published = [];
    private readonly List<FakeRabbitMqChannel> _activeConsumerChannels = [];
    private readonly HashSet<string> _declaredExchanges = new(StringComparer.Ordinal);
    private readonly HashSet<string> _deletedExchanges = new(StringComparer.Ordinal);
    private readonly Dictionary<string, HashSet<string>> _exchangeBindings = new(StringComparer.Ordinal);

    public string VirtualHost { get; set; } = "/";
    public bool AutoRouteDefaultExchangeSends { get; set; }
    public bool AutoRouteBoundExchanges { get; set; }
    public Exception? DeadLetterPublishException { get; set; }
    public Func<Task>? BeforeDeadLetterPublishAsync { get; set; }
    public Func<string, string, CancellationToken, Task>? BeforeBasicPublishAsync { get; set; }
    public Func<string, string, IReadOnlyBasicProperties, ulong, CancellationToken, Task>? BasicPublishConfirmAsync { get; set; }
    public Func<string, CancellationToken, Task>? BeforeExchangeDeclareAsync { get; set; }
    public Func<string, CancellationToken, Task>? BeforeBasicCancelAsync { get; set; }

    public void DeclareExchange(string exchange)
    {
        if (string.IsNullOrEmpty(exchange))
        {
            return;
        }

        lock (_gate)
        {
            _declaredExchanges.Add(exchange);
            _deletedExchanges.Remove(exchange);
        }
    }

    public void DeleteExchange(string exchange)
    {
        if (string.IsNullOrEmpty(exchange))
        {
            return;
        }

        lock (_gate)
        {
            _declaredExchanges.Remove(exchange);
            _deletedExchanges.Add(exchange);
            _exchangeBindings.Remove(exchange);
        }
    }

    public bool IsExchangeDeleted(string exchange)
    {
        if (string.IsNullOrEmpty(exchange))
        {
            return false;
        }

        lock (_gate)
        {
            return _deletedExchanges.Contains(exchange);
        }
    }

    public void BindQueue(string exchange, string queue)
    {
        if (string.IsNullOrEmpty(exchange) || string.IsNullOrEmpty(queue))
        {
            return;
        }

        lock (_gate)
        {
            if (!_exchangeBindings.TryGetValue(exchange, out var queues))
            {
                queues = new HashSet<string>(StringComparer.Ordinal);
                _exchangeBindings[exchange] = queues;
            }

            queues.Add(queue);
        }
    }

    public void UnbindQueue(string exchange, string queue)
    {
        if (string.IsNullOrEmpty(exchange) || string.IsNullOrEmpty(queue))
        {
            return;
        }

        lock (_gate)
        {
            if (_exchangeBindings.TryGetValue(exchange, out var queues))
            {
                queues.Remove(queue);
            }
        }
    }

    public string[] GetBoundQueues(string exchange)
    {
        if (string.IsNullOrEmpty(exchange))
        {
            return [];
        }

        lock (_gate)
        {
            return _exchangeBindings.TryGetValue(exchange, out var queues)
                ? queues.ToArray()
                : [];
        }
    }

    public IReadOnlyList<DeadLetterPublishRecord> DeadLetters
    {
        get { lock (_gate) return _deadLetters.ToArray(); }
    }

    public IReadOnlyList<PublishedRecord> Published
    {
        get { lock (_gate) return _published.ToArray(); }
    }

    public void RecordPublished(string? connectionName, string exchange, string routingKey, IReadOnlyBasicProperties properties, byte[] body)
    {
        lock (_gate)
        {
            _published.Add(new PublishedRecord(connectionName, exchange, routingKey, properties, body));
        }
    }

    public int QueueDepth(string queue)
    {
        lock (_gate)
        {
            return _queues.TryGetValue(queue, out var q) ? q.Count : 0;
        }
    }

    public void EnsureQueue(string queue)
    {
        lock (_gate)
        {
            if (!_queues.ContainsKey(queue))
            {
                _queues[queue] = new Queue<BrokerQueuedMessage>();
            }
        }
    }

    public void Enqueue(string queue, BrokerQueuedMessage msg)
    {
        FakeRabbitMqChannel[] consumerChannels;
        lock (_gate)
        {
            if (!_queues.TryGetValue(queue, out var q))
            {
                q = new Queue<BrokerQueuedMessage>();
                _queues[queue] = q;
            }

            q.Enqueue(msg);
            consumerChannels = _activeConsumerChannels
                .Where(c => c.IsOpen && c.ConsumedQueue == queue)
                .ToArray();
        }

        foreach (var consumerChannel in consumerChannels)
        {
            consumerChannel.PumpDeliveries();
        }
    }

    public void EnqueueFrontRequeue(string queue, BrokerQueuedMessage msg)
    {
        FakeRabbitMqChannel[] consumerChannels;
        lock (_gate)
        {
            if (!_queues.TryGetValue(queue, out var q))
            {
                q = new Queue<BrokerQueuedMessage>();
                _queues[queue] = q;
            }

            var existing = q.ToArray();
            q.Clear();
            q.Enqueue(msg);
            foreach (var item in existing)
            {
                q.Enqueue(item);
            }

            consumerChannels = _activeConsumerChannels
                .Where(c => c.IsOpen && c.ConsumedQueue == queue)
                .ToArray();
        }

        foreach (var consumerChannel in consumerChannels)
        {
            consumerChannel.PumpDeliveries();
        }
    }

    public bool TryDequeue(string queue, out BrokerQueuedMessage msg)
    {
        lock (_gate)
        {
            if (_queues.TryGetValue(queue, out var q) && q.Count > 0)
            {
                msg = q.Dequeue();
                return true;
            }

            msg = null!;
            return false;
        }
    }

    public void RegisterConsumerChannel(FakeRabbitMqChannel channel)
    {
        lock (_gate)
        {
            if (!_activeConsumerChannels.Contains(channel))
            {
                _activeConsumerChannels.Add(channel);
            }
        }

        channel.PumpDeliveries();
    }

    public void UnregisterConsumerChannel(FakeRabbitMqChannel channel)
    {
        lock (_gate)
        {
            _activeConsumerChannels.Remove(channel);
        }
    }

    public void RecordDeadLetter(DeadLetterPublishRecord record)
    {
        lock (_gate)
        {
            _deadLetters.Add(record);
        }
    }
}

internal sealed class FakeRabbitMqChannel : IChannel
{
    private readonly object _gate = new();
    private readonly FakeRabbitMqBroker _broker;
    private readonly Dictionary<ulong, BrokerQueuedMessage> _unacked = new();
    private readonly List<AckRecord> _acks = [];
    private readonly List<NackRecord> _nacks = [];
    private readonly List<RejectRecord> _rejects = [];
    private readonly List<string> _opsOrder = [];
    private readonly Dictionary<ulong, TaskCompletionSource> _pendingPublishConfirms = new();
    private IAsyncBasicConsumer? _consumer;
    private string? _consumerTag;
    private bool _cancelled;
    private int _isOpen = 1;
    private ulong _nextDeliveryTag;
    private ulong _nextPublishSeqNo;
    private int _activeDispatches;
    private ushort _prefetchCount;
    private ushort _dispatchConcurrency;
    private int _exchangeDeclareCount;

    public FakeRabbitMqChannel(int channelNumber, CreateChannelOptions? options, FakeRabbitMqBroker broker, FakeRabbitMqConnection? ownerConnection = null)
    {
        ChannelNumber = channelNumber;
        _broker = broker;
        OwnerConnection = ownerConnection;
        _dispatchConcurrency = options?.ConsumerDispatchConcurrency ?? 1;
    }

    private ShutdownEventArgs? _closeReason;
    private int _disposed;

    public FakeRabbitMqConnection? OwnerConnection { get; }
    public bool WasExplicitlyClosedByApplication => _closeReason?.Initiator == ShutdownInitiator.Application;
    public int ChannelNumber { get; }
    public bool ThrowObjectDisposedOnCloseReasonAfterDispose { get; set; }
    public ShutdownEventArgs? CloseReason
    {
        get
        {
            ObjectDisposedException.ThrowIf(
                ThrowObjectDisposedOnCloseReasonAfterDispose && Volatile.Read(ref _disposed) != 0,
                "RabbitMQ.Client.Impl.AutorecoveringChannel");

            return _closeReason;
        }
        private set => _closeReason = value;
    }
    public IAsyncBasicConsumer? DefaultConsumer { get; set; }
    public bool IsClosed => !IsOpen;
    public bool IsOpen
    {
        get
        {
            OnIsOpenChecked?.Invoke();
            return Volatile.Read(ref _isOpen) != 0;
        }
    }
    public string? CurrentQueue => ConsumedQueue;
    public TimeSpan ContinuationTimeout { get; set; } = TimeSpan.FromSeconds(20);

    public string? ConsumedQueue { get; private set; }
    public string? ConsumerTag { get { lock (_gate) return _consumerTag; } }
    public ushort PrefetchCount { get { lock (_gate) return _prefetchCount; } }
    public bool PrefetchGlobal { get; private set; }
    public ushort DispatchConcurrency => _dispatchConcurrency;
    public Exception? AckExceptionToThrow { get; set; }
    public bool ThrowOnFirstAckOnly { get; set; }
    public Exception? NackExceptionToThrow { get; set; }
    public bool ThrowOnFirstNackOnly { get; set; }
    public Task? AckWaitTask { get; set; }
    public Action? OnBasicAckEntered { get; set; }
    public Action? OnIsOpenChecked { get; set; }
    public Func<Task>? BeforeDisposeAsync { get; set; }
    private int _ackThrowCount;
    private int _nackThrowCount;

    public IReadOnlyList<AckRecord> Acks { get { lock (_gate) return _acks.ToArray(); } }
    public IReadOnlyList<NackRecord> Nacks { get { lock (_gate) return _nacks.ToArray(); } }
    public IReadOnlyList<RejectRecord> Rejects { get { lock (_gate) return _rejects.ToArray(); } }
    public IReadOnlyList<string> OpsOrder { get { lock (_gate) return _opsOrder.ToArray(); } }
    public int UnackedCount { get { lock (_gate) return _unacked.Count; } }
    public int ExchangeDeclareCount => Volatile.Read(ref _exchangeDeclareCount);
    public int PendingPublishConfirmCount { get { lock (_gate) return _pendingPublishConfirms.Count; } }
    public bool SimulateOrphanedConfirmOnClose { get; set; }

    public bool IsTagUnacked(ulong deliveryTag)
    {
        lock (_gate)
        {
            return _unacked.ContainsKey(deliveryTag);
        }
    }

    internal void SeedUnackedTagForTest(ulong deliveryTag, string messageId = "seeded")
    {
        lock (_gate)
        {
            _unacked[deliveryTag] = new BrokerQueuedMessage(
                messageId,
                "orders.created",
                1,
                [],
                new BasicProperties { MessageId = messageId });
        }
    }

    public event AsyncEventHandler<BasicAckEventArgs>? BasicAcksAsync { add { } remove { } }
    public event AsyncEventHandler<BasicNackEventArgs>? BasicNacksAsync { add { } remove { } }
    public event AsyncEventHandler<BasicReturnEventArgs>? BasicReturnAsync { add { } remove { } }
    public event AsyncEventHandler<CallbackExceptionEventArgs>? CallbackExceptionAsync { add { } remove { } }
    public event AsyncEventHandler<FlowControlEventArgs>? FlowControlAsync { add { } remove { } }
    public event AsyncEventHandler<ShutdownEventArgs>? ChannelShutdownAsync;

    public ValueTask<ulong> GetNextPublishSequenceNumberAsync(CancellationToken cancellationToken = default)
    {
        lock (_gate)
        {
            return ValueTask.FromResult(_nextPublishSeqNo + 1UL);
        }
    }

    public Task BasicQosAsync(uint prefetchSize, ushort prefetchCount, bool global, CancellationToken cancellationToken = default)
    {
        lock (_gate)
        {
            EnsureOpenLocked();
            _prefetchCount = prefetchCount;
            PrefetchGlobal = global;
        }

        return Task.CompletedTask;
    }

    public Task<string> BasicConsumeAsync(
        string queue,
        bool autoAck,
        string consumerTag,
        bool noLocal,
        bool exclusive,
        IDictionary<string, object?>? arguments,
        IAsyncBasicConsumer consumer,
        CancellationToken cancellationToken = default)
    {
        string tag;
        lock (_gate)
        {
            EnsureOpenLocked();
            ConsumedQueue = queue;
            _consumer = consumer;
            _consumerTag = string.IsNullOrEmpty(consumerTag) ? $"ctag-{ChannelNumber}-{Guid.NewGuid():N}" : consumerTag;
            _cancelled = false;
            tag = _consumerTag;
        }

        _broker.RegisterConsumerChannel(this);
        return Task.FromResult(tag);
    }

    public async Task BasicCancelAsync(string consumerTag, bool noWait = false, CancellationToken cancellationToken = default)
    {
        if (_broker.BeforeBasicCancelAsync is { } hook)
        {
            await hook(consumerTag, cancellationToken).ConfigureAwait(false);
        }

        lock (_gate)
        {
            _cancelled = true;
            _opsOrder.Add($"cancel:{consumerTag}");
        }

        _broker.UnregisterConsumerChannel(this);
    }

    public ValueTask BasicAckAsync(ulong deliveryTag, bool multiple, CancellationToken cancellationToken = default)
    {
        OnBasicAckEntered?.Invoke();
        var ackWaitTask = AckWaitTask;
        if (ackWaitTask is not null)
        {
            return AwaitAndAckAsync(deliveryTag, multiple, ackWaitTask);
        }

        return BasicAckCoreAsync(deliveryTag, multiple);
    }

    private async ValueTask AwaitAndAckAsync(ulong deliveryTag, bool multiple, Task waitTask)
    {
        await waitTask.ConfigureAwait(false);
        await BasicAckCoreAsync(deliveryTag, multiple).ConfigureAwait(false);
    }

    private ValueTask BasicAckCoreAsync(ulong deliveryTag, bool multiple)
    {
        lock (_gate)
        {
            EnsureOpenLocked();

            if (AckExceptionToThrow is not null && (!ThrowOnFirstAckOnly || Interlocked.Increment(ref _ackThrowCount) == 1))
            {
                throw AckExceptionToThrow;
            }

            if (deliveryTag == 0 ? !multiple : !_unacked.ContainsKey(deliveryTag))
            {
                return FailWithPreconditionFailedAsync(deliveryTag);
            }

            _acks.Add(new AckRecord(deliveryTag, multiple));
            _opsOrder.Add($"ack:{deliveryTag}:m={multiple}");

            if (multiple)
            {
                var toRemove = deliveryTag == 0
                    ? _unacked.Keys.ToArray()
                    : _unacked.Keys.Where(k => k <= deliveryTag).ToArray();
                foreach (var k in toRemove)
                {
                    _unacked.Remove(k);
                }
            }
            else
            {
                _unacked.Remove(deliveryTag);
            }
        }

        PumpDeliveries();
        return ValueTask.CompletedTask;
    }

    public ValueTask BasicNackAsync(ulong deliveryTag, bool multiple, bool requeue, CancellationToken cancellationToken = default)
    {
        List<BrokerQueuedMessage> toRequeue = [];
        string? queue;
        lock (_gate)
        {
            EnsureOpenLocked();

            if (NackExceptionToThrow is not null && (!ThrowOnFirstNackOnly || Interlocked.Increment(ref _nackThrowCount) == 1))
            {
                throw NackExceptionToThrow;
            }

            if (deliveryTag == 0 ? !multiple : !_unacked.ContainsKey(deliveryTag))
            {
                return FailWithPreconditionFailedAsync(deliveryTag);
            }

            _nacks.Add(new NackRecord(deliveryTag, multiple, requeue));
            _opsOrder.Add($"nack:{deliveryTag}:m={multiple}:r={requeue}");
            queue = ConsumedQueue;

            var keys = multiple
                ? (deliveryTag == 0
                    ? _unacked.Keys.OrderByDescending(k => k).ToArray()
                    : _unacked.Keys.Where(k => k <= deliveryTag).OrderByDescending(k => k).ToArray())
                : (_unacked.ContainsKey(deliveryTag) ? [deliveryTag] : []);

            foreach (var k in keys)
            {
                if (_unacked.Remove(k, out var msg) && requeue)
                {
                    toRequeue.Add(msg);
                }
            }
        }

        if (queue is not null)
        {
            foreach (var msg in toRequeue)
            {
                _broker.EnqueueFrontRequeue(queue, msg);
            }
        }

        PumpDeliveries();
        return ValueTask.CompletedTask;
    }

    public ValueTask BasicRejectAsync(ulong deliveryTag, bool requeue, CancellationToken cancellationToken = default)
    {
        BrokerQueuedMessage? requeuedMsg = null;
        string? queue;
        lock (_gate)
        {
            EnsureOpenLocked();

            if (deliveryTag == 0 || !_unacked.ContainsKey(deliveryTag))
            {
                return FailWithPreconditionFailedAsync(deliveryTag);
            }

            _rejects.Add(new RejectRecord(deliveryTag, requeue));
            _opsOrder.Add($"reject:{deliveryTag}:r={requeue}");
            queue = ConsumedQueue;

            if (_unacked.Remove(deliveryTag, out var msg))
            {
                if (requeue)
                {
                    requeuedMsg = msg;
                }
                else
                {
                    _broker.RecordDeadLetter(new DeadLetterPublishRecord(
                        RabbitMqEnvelopeMapper.DeadLetterExchangeName,
                        queue ?? string.Empty,
                        msg.Properties,
                        msg.Body));
                }
            }
        }

        if (requeuedMsg is not null && queue is not null)
        {
            _broker.EnqueueFrontRequeue(queue, requeuedMsg);
        }

        PumpDeliveries();
        return ValueTask.CompletedTask;
    }

    private async ValueTask FailWithPreconditionFailedAsync(ulong deliveryTag)
    {
        var args = new ShutdownEventArgs(
            ShutdownInitiator.Peer,
            Constants.PreconditionFailed,
            $"PRECONDITION_FAILED - unknown delivery tag {deliveryTag}");
        await CloseCoreAsync(args).ConfigureAwait(false);
        throw new AlreadyClosedException(args);
    }

    public async ValueTask BasicPublishAsync<TProperties>(
        string exchange,
        string routingKey,
        bool mandatory,
        TProperties basicProperties,
        ReadOnlyMemory<byte> body,
        CancellationToken cancellationToken = default) where TProperties : IReadOnlyBasicProperties, IAmqpHeader
    {
        cancellationToken.ThrowIfCancellationRequested();

        if (_broker.BeforeBasicPublishAsync is null
            && _broker.BasicPublishConfirmAsync is null
            && !_broker.IsExchangeDeleted(exchange))
        {
            lock (_gate)
            {
                EnsureOpenLocked();
                _nextPublishSeqNo++;
            }

            await DispatchFrameOnBrokerAsync(exchange, routingKey, basicProperties, body).ConfigureAwait(false);
            return;
        }

        ulong seqNo;
        TaskCompletionSource confirmTcs;
        lock (_gate)
        {
            EnsureOpenLocked();
            seqNo = ++_nextPublishSeqNo;
            confirmTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _pendingPublishConfirms[seqNo] = confirmTcs;
        }

        using var ctr = cancellationToken.Register(static state =>
        {
            var (ch, id, tcs, ct) = ((FakeRabbitMqChannel, ulong, TaskCompletionSource, CancellationToken))state!;
            ch.RemovePendingPublishConfirm(id);
            tcs.TrySetCanceled(ct);
        }, (this, seqNo, confirmTcs, cancellationToken));

        _ = RunConfirmFlowAsync(seqNo, confirmTcs, exchange, routingKey, basicProperties, body, cancellationToken);
        await confirmTcs.Task.ConfigureAwait(false);
    }

    private async Task RunConfirmFlowAsync<TProperties>(
        ulong seqNo,
        TaskCompletionSource confirmTcs,
        string exchange,
        string routingKey,
        TProperties basicProperties,
        ReadOnlyMemory<byte> body,
        CancellationToken cancellationToken) where TProperties : IReadOnlyBasicProperties, IAmqpHeader
    {
        try
        {
            if (_broker.BeforeBasicPublishAsync is { } beforePub)
            {
                await beforePub(exchange, routingKey, cancellationToken).ConfigureAwait(false);
            }

            if (!string.IsNullOrEmpty(exchange) && _broker.IsExchangeDeleted(exchange))
            {
                var notFound = new ShutdownEventArgs(
                    ShutdownInitiator.Peer,
                    Constants.NotFound,
                    $"NOT_FOUND - no exchange '{exchange}' in vhost '{_broker.VirtualHost}'");
                await CloseCoreAsync(notFound).ConfigureAwait(false);
                RemovePendingPublishConfirm(seqNo);
                confirmTcs.TrySetException(new AlreadyClosedException(CloseReason ?? notFound));
                return;
            }

            // Realistic broker ordering: route/enqueue immediately when the publish frame arrives on the broker
            // (before awaiting confirm / Raft commit), so retry-after-dispatch duplicates are visible.
            await DispatchFrameOnBrokerAsync(exchange, routingKey, basicProperties, body).ConfigureAwait(false);

            if (_broker.BasicPublishConfirmAsync is { } confirmHook)
            {
                await confirmHook(exchange, routingKey, basicProperties, seqNo, cancellationToken).ConfigureAwait(false);
            }

            cancellationToken.ThrowIfCancellationRequested();

            lock (_gate)
            {
                EnsureOpenLocked();
                _pendingPublishConfirms.Remove(seqNo);
            }

            confirmTcs.TrySetResult();
        }
        catch (OperationCanceledException oce)
        {
            RemovePendingPublishConfirm(seqNo);
            confirmTcs.TrySetCanceled(oce.CancellationToken.CanBeCanceled ? oce.CancellationToken : cancellationToken);
        }
        catch (Exception ex)
        {
            RemovePendingPublishConfirm(seqNo);
            confirmTcs.TrySetException(ex);
        }
    }

    private async ValueTask DispatchFrameOnBrokerAsync<TProperties>(
        string exchange,
        string routingKey,
        TProperties basicProperties,
        ReadOnlyMemory<byte> body) where TProperties : IReadOnlyBasicProperties, IAmqpHeader
    {
        var bodyBytes = body.ToArray();
        _broker.RecordPublished(OwnerConnection?.ClientProvidedName, exchange, routingKey, basicProperties, bodyBytes);

        if (exchange == RabbitMqEnvelopeMapper.DeadLetterExchangeName)
        {
            if (_broker.BeforeDeadLetterPublishAsync is { } beforeDlq)
            {
                await beforeDlq().ConfigureAwait(false);
            }

            if (_broker.DeadLetterPublishException is { } dlqEx)
            {
                throw dlqEx;
            }

            _broker.RecordDeadLetter(new DeadLetterPublishRecord(exchange, routingKey, basicProperties, bodyBytes));
        }
        else if (_broker.AutoRouteDefaultExchangeSends && string.IsNullOrEmpty(exchange) && !string.IsNullOrEmpty(routingKey))
        {
            _broker.Enqueue(routingKey, CreateBrokerQueuedMessage(basicProperties, bodyBytes));
        }
        else if (_broker.AutoRouteBoundExchanges && !string.IsNullOrEmpty(exchange))
        {
            foreach (var boundQueue in _broker.GetBoundQueues(exchange))
            {
                _broker.Enqueue(boundQueue, CreateBrokerQueuedMessage(basicProperties, bodyBytes));
            }
        }
    }

    private static BrokerQueuedMessage CreateBrokerQueuedMessage<TProperties>(TProperties basicProperties, byte[] bodyBytes)
        where TProperties : IReadOnlyBasicProperties, IAmqpHeader
    {
        var propsCopy = new BasicProperties
        {
            MessageId = basicProperties.MessageId,
            Type = basicProperties.Type,
            ContentType = basicProperties.ContentType,
            CorrelationId = basicProperties.CorrelationId,
            Headers = basicProperties.Headers is null
                ? new Dictionary<string, object?>(StringComparer.Ordinal)
                : new Dictionary<string, object?>(basicProperties.Headers, StringComparer.Ordinal),
        };
        return new BrokerQueuedMessage(
            basicProperties.MessageId ?? Guid.NewGuid().ToString("N"),
            basicProperties.Type ?? "orders.created",
            1,
            bodyBytes,
            propsCopy);
    }

    private void RemovePendingPublishConfirm(ulong seqNo)
    {
        lock (_gate)
        {
            _pendingPublishConfirms.Remove(seqNo);
        }
    }

    public ValueTask BasicPublishAsync<TProperties>(string exchange, string routingKey, bool mandatory, TProperties basicProperties, ReadOnlyMemory<byte> body, IDisposable? propertiesLifetime, CancellationToken cancellationToken = default) where TProperties : IReadOnlyBasicProperties, IAmqpHeader
        => BasicPublishAsync(exchange, routingKey, mandatory, basicProperties, body, cancellationToken);

    public ValueTask BasicPublishAsync<TProperties>(CachedString exchange, CachedString routingKey, bool mandatory, TProperties basicProperties, ReadOnlyMemory<byte> body, CancellationToken cancellationToken = default) where TProperties : IReadOnlyBasicProperties, IAmqpHeader
        => BasicPublishAsync(exchange.Value, routingKey.Value, mandatory, basicProperties, body, cancellationToken);

    public ValueTask BasicPublishAsync<TProperties>(CachedString exchange, CachedString routingKey, bool mandatory, TProperties basicProperties, ReadOnlyMemory<byte> body, IDisposable? propertiesLifetime, CancellationToken cancellationToken = default) where TProperties : IReadOnlyBasicProperties, IAmqpHeader
        => BasicPublishAsync(exchange.Value, routingKey.Value, mandatory, basicProperties, body, cancellationToken);

    public ValueTask BasicPublishAsync<TProperties>(string exchange, string routingKey, bool mandatory, TProperties basicProperties, System.Buffers.ReadOnlySequence<byte> body, IDisposable? propertiesLifetime, CancellationToken cancellationToken = default) where TProperties : IReadOnlyBasicProperties, IAmqpHeader
        => BasicPublishAsync(exchange, routingKey, mandatory, basicProperties, System.Buffers.BuffersExtensions.ToArray(body), cancellationToken);

    public ValueTask BasicPublishAsync<TProperties>(CachedString exchange, CachedString routingKey, bool mandatory, TProperties basicProperties, System.Buffers.ReadOnlySequence<byte> body, IDisposable? propertiesLifetime, CancellationToken cancellationToken = default) where TProperties : IReadOnlyBasicProperties, IAmqpHeader
        => BasicPublishAsync(exchange.Value, routingKey.Value, mandatory, basicProperties, System.Buffers.BuffersExtensions.ToArray(body), cancellationToken);

    public Task<BasicGetResult?> BasicGetAsync(string queue, bool autoAck, CancellationToken cancellationToken = default)
        => Task.FromResult<BasicGetResult?>(null);

    public async Task ExchangeDeclareAsync(string exchange, string type, bool durable, bool autoDelete, IDictionary<string, object?>? arguments = null, bool passive = false, bool noWait = false, CancellationToken cancellationToken = default)
    {
        Interlocked.Increment(ref _exchangeDeclareCount);
        if (_broker.BeforeExchangeDeclareAsync is { } hook)
        {
            await hook(exchange, cancellationToken).ConfigureAwait(false);
        }

        _broker.DeclareExchange(exchange);
    }

    public Task ExchangeDeclarePassiveAsync(string exchange, CancellationToken cancellationToken = default) => Task.CompletedTask;
    public Task ExchangeDeleteAsync(string exchange, bool ifUnused = false, bool noWait = false, CancellationToken cancellationToken = default)
    {
        _broker.DeleteExchange(exchange);
        return Task.CompletedTask;
    }
    public Task ExchangeBindAsync(string destination, string source, string routingKey, IDictionary<string, object?>? arguments = null, bool noWait = false, CancellationToken cancellationToken = default) => Task.CompletedTask;
    public Task ExchangeUnbindAsync(string destination, string source, string routingKey, IDictionary<string, object?>? arguments = null, bool noWait = false, CancellationToken cancellationToken = default) => Task.CompletedTask;

    public Task<QueueDeclareOk> QueueDeclareAsync(string queue, bool durable, bool exclusive, bool autoDelete, IDictionary<string, object?>? arguments = null, bool passive = false, bool noWait = false, CancellationToken cancellationToken = default)
    {
        _broker.EnsureQueue(queue);
        return Task.FromResult(new QueueDeclareOk(queue, 0, 0));
    }

    public Task<QueueDeclareOk> QueueDeclarePassiveAsync(string queue, CancellationToken cancellationToken = default)
        => Task.FromResult(new QueueDeclareOk(queue, 0, 0));

    public Task<uint> QueueDeleteAsync(string queue, bool ifUnused = false, bool ifEmpty = false, bool noWait = false, CancellationToken cancellationToken = default) => Task.FromResult(0u);
    public Task<uint> QueuePurgeAsync(string queue, CancellationToken cancellationToken = default) => Task.FromResult(0u);
    public Task QueueBindAsync(string queue, string exchange, string routingKey, IDictionary<string, object?>? arguments = null, bool noWait = false, CancellationToken cancellationToken = default)
    {
        _broker.BindQueue(exchange, queue);
        return Task.CompletedTask;
    }

    public Task QueueUnbindAsync(string queue, string exchange, string routingKey, IDictionary<string, object?>? arguments = null, CancellationToken cancellationToken = default)
    {
        _broker.UnbindQueue(exchange, queue);
        return Task.CompletedTask;
    }
    public Task<uint> MessageCountAsync(string queue, CancellationToken cancellationToken = default) => Task.FromResult((uint)_broker.QueueDepth(queue));
    public Task<uint> ConsumerCountAsync(string queue, CancellationToken cancellationToken = default) => Task.FromResult(ConsumedQueue == queue && IsOpen ? 1u : 0u);
    public Task TxCommitAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
    public Task TxRollbackAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
    public Task TxSelectAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;

    public async Task SimulateChannelShutdownAsync(ushort replyCode = 504, string replyText = "simulated broker channel shutdown")
    {
        var args = new ShutdownEventArgs(ShutdownInitiator.Peer, replyCode, replyText);
        await CloseCoreAsync(args).ConfigureAwait(false);
    }

    public async Task SimulatePeerShutdownBeforeEventDispatchedAsync(ushort replyCode = 504, string replyText = "simulated pre-event peer shutdown")
    {
        var args = new ShutdownEventArgs(ShutdownInitiator.Peer, replyCode, replyText);
        await CloseCoreAsync(args, suppressShutdownEvent: true).ConfigureAwait(false);
    }

    internal void SimulateAutoRecoverForTest()
    {
        lock (_gate)
        {
            Volatile.Write(ref _isOpen, 1);
            CloseReason = null;
            _cancelled = false;
            _nextDeliveryTag = 0;
        }

        if (ConsumedQueue is not null)
        {
            _broker.RegisterConsumerChannel(this);
        }
    }

    public Task CloseAsync(ushort replyCode = 200, string replyText = "Goodbye", bool abort = false, CancellationToken cancellationToken = default)
        => CloseCoreAsync(new ShutdownEventArgs(ShutdownInitiator.Application, replyCode, replyText));

    public Task CloseAsync(ShutdownEventArgs reason, bool abort = false)
        => CloseCoreAsync(reason);

    public Task CloseAsync(ShutdownEventArgs reason, bool abort, CancellationToken cancellationToken)
        => CloseCoreAsync(reason);

    private Task CloseCoreAsync(ShutdownEventArgs args) => CloseCoreAsync(args, suppressShutdownEvent: false);

    private async Task CloseCoreAsync(ShutdownEventArgs args, bool suppressShutdownEvent)
    {
        List<BrokerQueuedMessage> toRequeue;
        List<TaskCompletionSource> pendingConfirms;
        string? queue;
        AsyncEventHandler<ShutdownEventArgs>? shutdownHandler;
        lock (_gate)
        {
            if (Volatile.Read(ref _isOpen) == 0)
            {
                return;
            }

            Volatile.Write(ref _isOpen, 0);
            CloseReason = args;
            _opsOrder.Add($"close:{args.Initiator}:{args.ReplyCode}");
            queue = ConsumedQueue;
            toRequeue = _unacked.OrderByDescending(kv => kv.Key).Select(kv => kv.Value).ToList();
            _unacked.Clear();
            pendingConfirms = _pendingPublishConfirms.Values.ToList();
            _pendingPublishConfirms.Clear();
            shutdownHandler = suppressShutdownEvent ? null : ChannelShutdownAsync;
        }

        if (!SimulateOrphanedConfirmOnClose && pendingConfirms.Count > 0)
        {
            var closedEx = new AlreadyClosedException(args);
            foreach (var pending in pendingConfirms)
            {
                pending.TrySetException(closedEx);
            }
        }

        _broker.UnregisterConsumerChannel(this);

        if (queue is not null)
        {
            foreach (var msg in toRequeue)
            {
                _broker.EnqueueFrontRequeue(queue, msg);
            }
        }

        if (shutdownHandler is not null)
        {
            await shutdownHandler(this, args).ConfigureAwait(false);
        }
    }

    public async ValueTask DisposeAsync()
    {
        if (BeforeDisposeAsync is { } beforeDispose)
        {
            await beforeDispose().ConfigureAwait(false);
        }

        await CloseAsync().ConfigureAwait(false);
        Volatile.Write(ref _disposed, 1);
    }

    public void Dispose()
    {
        CloseAsync().GetAwaiter().GetResult();
        Volatile.Write(ref _disposed, 1);
    }

    public void PumpDeliveries()
    {
        while (true)
        {
            IAsyncBasicConsumer? consumer;
            string? ctag;
            string? queue;
            ulong tag;
            BrokerQueuedMessage msg;

            lock (_gate)
            {
                if (Volatile.Read(ref _isOpen) == 0 || _cancelled || _consumer is null || ConsumedQueue is null)
                {
                    return;
                }

                if (_prefetchCount > 0 && _unacked.Count >= _prefetchCount)
                {
                    return;
                }

                if (_activeDispatches >= _dispatchConcurrency)
                {
                    return;
                }

                if (!_broker.TryDequeue(ConsumedQueue, out msg))
                {
                    return;
                }

                tag = ++_nextDeliveryTag;
                var priorAttempts = msg.DeliveryAttempts;
                var redelivered = priorAttempts > 0;
                msg = msg with { DeliveryAttempts = priorAttempts + 1 };
                _unacked[tag] = msg;
                _activeDispatches++;
                consumer = _consumer;
                ctag = _consumerTag!;
                queue = ConsumedQueue;

                var capturedProps = new BasicProperties
                {
                    MessageId = msg.Properties.MessageId,
                    Type = msg.Properties.Type,
                    ContentType = msg.Properties.ContentType,
                    CorrelationId = msg.Properties.CorrelationId,
                    DeliveryMode = msg.Properties.DeliveryMode,
                    Headers = msg.Properties.Headers is null
                        ? null
                        : new Dictionary<string, object?>(msg.Properties.Headers, StringComparer.Ordinal),
                };
                if (msg.Properties.IsTimestampPresent())
                {
                    capturedProps.Timestamp = msg.Properties.Timestamp;
                }
                if (priorAttempts > 0)
                {
                    capturedProps.Headers ??= new Dictionary<string, object?>(StringComparer.Ordinal);
                    capturedProps.Headers["x-delivery-count"] = (long)priorAttempts;
                }

                var capturedMsg = msg;
                var capturedTag = tag;
                var capturedRedelivered = redelivered;
                _ = Task.Run(async () =>
                {
                    try
                    {
                        await consumer.HandleBasicDeliverAsync(
                            ctag,
                            capturedTag,
                            capturedRedelivered,
                            exchange: string.Empty,
                            routingKey: queue,
                            capturedProps,
                            capturedMsg.Body,
                            CancellationToken.None).ConfigureAwait(false);
                    }
                    finally
                    {
                        lock (_gate)
                        {
                            _activeDispatches--;
                        }

                        PumpDeliveries();
                    }
                });
            }
        }
    }

    private void EnsureOpenLocked()
    {
        if (Volatile.Read(ref _isOpen) == 0)
        {
            throw new AlreadyClosedException(CloseReason ?? new ShutdownEventArgs(ShutdownInitiator.Application, 200, "Closed"));
        }
    }
}
