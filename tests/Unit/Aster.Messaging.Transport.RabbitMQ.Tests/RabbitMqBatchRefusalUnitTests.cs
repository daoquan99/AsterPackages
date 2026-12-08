using System.Collections.Concurrent;
using System.Text;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;

namespace Aster.Messaging.Transport.RabbitMQ.Tests;

public sealed class RabbitMqBatchRefusalUnitTests
{
    private static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(10);

    private static MessageEnvelope CreateEnvelope(string id, string messageType = "orders.refusal") =>
        new(
            MessageId: id,
            MessageType: messageType,
            SchemaVersion: 1,
            ContentType: "application/json",
            CreatedAtUtc: new DateTimeOffset(2026, 12, 3, 18, 0, 0, TimeSpan.Zero),
            CorrelationId: null,
            CausationId: null,
            TraceParent: null,
            TenantId: null,
            PartitionKey: null,
            Headers: new Dictionary<string, string>(StringComparer.Ordinal),
            Body: Encoding.UTF8.GetBytes("{}"));

    [Fact]
    public async Task PublishBatch_Attempt0DeferredRefusal_WhenTimeoutExpiresBeforeRetry_ReturnsTimeoutTransportUnavailableAndEvictsExchange()
    {
        var channel = new RefusalTestChannel();
        var conn = new RefusalTestConnection(channel);

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            PublishTimeout = TimeSpan.FromSeconds(1),
            SeparateConsumerConnection = false,
            TestHooks = new RabbitMqTestHooks
            {
                CreateConnectionOverride = (_, _) => Task.FromResult<IConnection>(conn),
            },
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");
        var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);

        // Seed exchange declaration cache.
        var seedResults = await batchPublisher.PublishBatch([new TransportBatchItem(CreateEnvelope("seed-0"), Destination: null)]);
        var seedSingle = Assert.Single(seedResults);
        Assert.True(seedSingle.Result is { Confirmed: true, Routed: true }, $"Seed publish failed: {seedSingle.Error}");
        Assert.Equal(1, channel.ExchangeDeclareCount);

        // Next batch: item 0 fails immediately with 404 channel refusal (deferredIsRefusal[0] = true),
        // item 1 blocks on timeoutCts.Token so attempt 0 cannot retry due to timeout.
        var batchCallIndex = 0;
        channel.BasicPublishHandler = (_, _, _, ct) =>
        {
            var idx = Interlocked.Increment(ref batchCallIndex);
            if (idx == 1)
            {
                return new ValueTask(Task.FromException(new OperationInterruptedException(
                    new ShutdownEventArgs(ShutdownInitiator.Peer, Constants.NotFound, "NOT_FOUND - no exchange"))));
            }

            if (idx == 2)
            {
                return new ValueTask(Task.Delay(Timeout.InfiniteTimeSpan, ct));
            }

            return ValueTask.CompletedTask;
        };

        var results = await batchPublisher.PublishBatch(
        [
            new TransportBatchItem(CreateEnvelope("ref-0"), Destination: null),
            new TransportBatchItem(CreateEnvelope("to-1"), Destination: null),
        ]).WaitAsync(SafetyTimeout);

        Assert.Equal(2, results.Count);
        Assert.All(results, r => Assert.NotNull(r));

        // Both item 0 (deferred refusal aborted by timeout) and item 1 (timed out) must report TransportUnavailableException wrapping TimeoutException.
        var err0 = Assert.IsType<TransportUnavailableException>(results[0].Error);
        Assert.IsType<TimeoutException>(err0.InnerException);
        var err1 = Assert.IsType<TransportUnavailableException>(results[1].Error);
        Assert.IsType<TimeoutException>(err1.InnerException);

        // Evicted exchange must be re-declared on the subsequent publish.
        channel.BasicPublishHandler = null;
        var recovery = await batchPublisher.PublishBatch([new TransportBatchItem(CreateEnvelope("rec-0"), Destination: null)]);
        Assert.True(Assert.Single(recovery).Result is { Confirmed: true, Routed: true });
        Assert.Equal(2, channel.ExchangeDeclareCount);

        await transport.Stop();
    }

    [Fact]
    public async Task PublishBatch_Attempt0DeferredRefusal_WhenStoppingBeforeRetry_ReturnsTransportUnavailableAndEvictsExchange()
    {
        var refusalObserved = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var emitFinished = 0;
        Task? stopTask = null;

        var channel = new RefusalTestChannel();
        var conn = new RefusalTestConnection(channel)
        {
            OnIsOpenChecked = () =>
            {
                if (Volatile.Read(ref emitFinished) == 1)
                {
                    refusalObserved.TrySetResult();
                }
            },
        };

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            PublishTimeout = TimeSpan.FromSeconds(10),
            SeparateConsumerConnection = false,
            TestHooks = new RabbitMqTestHooks
            {
                CreateConnectionOverride = (_, _) => Task.FromResult<IConnection>(conn),
            },
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");
        var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);

        var seed = await batchPublisher.PublishBatch([new TransportBatchItem(CreateEnvelope("seed-0"), Destination: null)]);
        Assert.True(Assert.Single(seed).Result is { Confirmed: true, Routed: true });
        Assert.Equal(1, channel.ExchangeDeclareCount);

        var batchCallIndex = 0;
        channel.BasicPublishHandler = (_, _, _, _) =>
        {
            var idx = Interlocked.Increment(ref batchCallIndex);
            if (idx == 1)
            {
                return new ValueTask(Task.FromException(new OperationInterruptedException(
                    new ShutdownEventArgs(ShutdownInitiator.Peer, Constants.NotFound, "NOT_FOUND - no exchange"))));
            }

            if (idx == 2)
            {
                Volatile.Write(ref emitFinished, 1);
                return new ValueTask(WaitForRefusalObservedAndStopAsync());
            }

            return ValueTask.CompletedTask;
        };

        async Task WaitForRefusalObservedAndStopAsync()
        {
            await refusalObserved.Task.WaitAsync(SafetyTimeout).ConfigureAwait(false);
            stopTask = transport.Stop(CancellationToken.None);
        }

        var results = await batchPublisher.PublishBatch(
        [
            new TransportBatchItem(CreateEnvelope("ref-0"), Destination: null),
            new TransportBatchItem(CreateEnvelope("stop-1"), Destination: null),
        ]).WaitAsync(SafetyTimeout);

        Assert.NotNull(stopTask);
        await stopTask!.WaitAsync(SafetyTimeout);

        Assert.Equal(2, results.Count);
        Assert.All(results, r => Assert.NotNull(r));

        var err0 = Assert.IsType<TransportUnavailableException>(results[0].Error);
        Assert.Contains("stopping or stopped", err0.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Null(results[1].Error);
        Assert.True(results[1].Result is { Confirmed: true, Routed: true });
    }

    [Fact]
    public async Task PublishBatch_PermanentAttempt1Refusal_StillReturnsMessagingException()
    {
        var channel = new RefusalTestChannel();
        var conn = new RefusalTestConnection(channel);

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            PublishTimeout = TimeSpan.FromSeconds(10),
            SeparateConsumerConnection = false,
            TestHooks = new RabbitMqTestHooks
            {
                CreateConnectionOverride = (_, _) => Task.FromResult<IConnection>(conn),
            },
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        await transport.Start("rmq");
        var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);

        channel.BasicPublishHandler = (_, _, _, _) => new ValueTask(Task.FromException(
            new OperationInterruptedException(new ShutdownEventArgs(ShutdownInitiator.Peer, Constants.NotFound, "NOT_FOUND - permanent"))));

        var results = await batchPublisher.PublishBatch(
        [
            new TransportBatchItem(CreateEnvelope("perm-0"), Destination: null),
        ]).WaitAsync(SafetyTimeout);

        var single = Assert.Single(results);
        var msgEx = Assert.IsType<MessagingException>(single.Error);
        Assert.Contains("404", msgEx.Message, StringComparison.Ordinal);
        Assert.Equal(2, channel.ExchangeDeclareCount);

        await transport.Stop();
    }

    private sealed class RefusalTestConnection(RefusalTestChannel channel) : IConnection
    {
        private bool _isOpen = true;

        public Action? OnIsOpenChecked { get; set; }

        public ushort ChannelMax => 2047;
        public IDictionary<string, object?> ClientProperties { get; } = new Dictionary<string, object?>();
        public ShutdownEventArgs? CloseReason { get; private set; }
        public AmqpTcpEndpoint Endpoint { get; } = new("localhost");
        public uint FrameMax => 131072;
        public TimeSpan Heartbeat => TimeSpan.FromSeconds(30);
        public bool IsOpen
        {
            get
            {
                OnIsOpenChecked?.Invoke();
                return Volatile.Read(ref _isOpen);
            }
        }
        public int LocalPort => 56720;
        public IProtocol Protocol => Protocols.AMQP_0_9_1;
        public int RemotePort => 5672;
        public IDictionary<string, object?> ServerProperties { get; } = new Dictionary<string, object?>();
        public IEnumerable<ShutdownReportEntry> ShutdownReport => [];
        public string? ClientProvidedName => "refusal-test-conn";

        public event AsyncEventHandler<CallbackExceptionEventArgs>? CallbackExceptionAsync { add { } remove { } }
        public event AsyncEventHandler<ShutdownEventArgs>? ConnectionShutdownAsync { add { } remove { } }
        public event AsyncEventHandler<AsyncEventArgs>? RecoverySucceededAsync { add { } remove { } }
        public event AsyncEventHandler<ConnectionRecoveryErrorEventArgs>? ConnectionRecoveryErrorAsync { add { } remove { } }
        public event AsyncEventHandler<ConsumerTagChangedAfterRecoveryEventArgs>? ConsumerTagChangeAfterRecoveryAsync { add { } remove { } }
        public event AsyncEventHandler<QueueNameChangedAfterRecoveryEventArgs>? QueueNameChangedAfterRecoveryAsync { add { } remove { } }
        public event AsyncEventHandler<RecoveringConsumerEventArgs>? RecoveringConsumerAsync { add { } remove { } }
        public event AsyncEventHandler<ConnectionBlockedEventArgs>? ConnectionBlockedAsync { add { } remove { } }
        public event AsyncEventHandler<AsyncEventArgs>? ConnectionUnblockedAsync { add { } remove { } }

        public Task<IChannel> CreateChannelAsync(CreateChannelOptions? options = null, CancellationToken cancellationToken = default)
        {
            channel.Reopen();
            return Task.FromResult<IChannel>(channel);
        }

        public Task UpdateSecretAsync(string newSecret, string reason, CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task CloseAsync(ushort reasonCode, string reasonText, TimeSpan timeout, bool abort, CancellationToken cancellationToken = default)
        {
            Volatile.Write(ref _isOpen, false);
            CloseReason = new ShutdownEventArgs(ShutdownInitiator.Application, reasonCode, reasonText);
            return Task.CompletedTask;
        }

        public ValueTask DisposeAsync() => new(CloseAsync(200, "Dispose", TimeSpan.FromSeconds(1), false));
        public void Dispose() => CloseAsync(200, "Dispose", TimeSpan.FromSeconds(1), false).GetAwaiter().GetResult();
    }

    private sealed class RefusalTestChannel : IChannel
    {
        private int _isOpen = 1;
        private int _exchangeDeclareCount;

        public Func<string, string, bool, CancellationToken, ValueTask>? BasicPublishHandler { get; set; }
        public int ExchangeDeclareCount => Volatile.Read(ref _exchangeDeclareCount);

        public int ChannelNumber => 1;
        public ShutdownEventArgs? CloseReason { get; private set; }
        public IAsyncBasicConsumer? DefaultConsumer { get; set; }
        public bool IsClosed => !IsOpen;
        public bool IsOpen => Volatile.Read(ref _isOpen) != 0;
        public string? CurrentQueue => null;
        public TimeSpan ContinuationTimeout { get; set; } = TimeSpan.FromSeconds(20);

        public event AsyncEventHandler<BasicAckEventArgs>? BasicAcksAsync { add { } remove { } }
        public event AsyncEventHandler<BasicNackEventArgs>? BasicNacksAsync { add { } remove { } }
        public event AsyncEventHandler<BasicReturnEventArgs>? BasicReturnAsync { add { } remove { } }
        public event AsyncEventHandler<CallbackExceptionEventArgs>? CallbackExceptionAsync { add { } remove { } }
        public event AsyncEventHandler<FlowControlEventArgs>? FlowControlAsync { add { } remove { } }
        public event AsyncEventHandler<ShutdownEventArgs>? ChannelShutdownAsync { add { } remove { } }

        public void Reopen()
        {
            Volatile.Write(ref _isOpen, 1);
            CloseReason = null;
        }

        public ValueTask<ulong> GetNextPublishSequenceNumberAsync(CancellationToken cancellationToken = default) => ValueTask.FromResult(1UL);
        public Task BasicQosAsync(uint prefetchSize, ushort prefetchCount, bool global, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<string> BasicConsumeAsync(string queue, bool autoAck, string consumerTag, bool noLocal, bool exclusive, IDictionary<string, object?>? arguments, IAsyncBasicConsumer consumer, CancellationToken cancellationToken = default) => Task.FromResult("ctag");
        public Task BasicCancelAsync(string consumerTag, bool noWait = false, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public ValueTask BasicAckAsync(ulong deliveryTag, bool multiple, CancellationToken cancellationToken = default) => ValueTask.CompletedTask;
        public ValueTask BasicNackAsync(ulong deliveryTag, bool multiple, bool requeue, CancellationToken cancellationToken = default) => ValueTask.CompletedTask;
        public ValueTask BasicRejectAsync(ulong deliveryTag, bool requeue, CancellationToken cancellationToken = default) => ValueTask.CompletedTask;

        public ValueTask BasicPublishAsync<TProperties>(
            string exchange,
            string routingKey,
            bool mandatory,
            TProperties basicProperties,
            ReadOnlyMemory<byte> body,
            CancellationToken cancellationToken = default) where TProperties : IReadOnlyBasicProperties, IAmqpHeader
            => BasicPublishHandler?.Invoke(exchange, routingKey, mandatory, cancellationToken) ?? ValueTask.CompletedTask;

        public ValueTask BasicPublishAsync<TProperties>(string exchange, string routingKey, bool mandatory, TProperties basicProperties, ReadOnlyMemory<byte> body, IDisposable? propertiesLifetime, CancellationToken cancellationToken = default) where TProperties : IReadOnlyBasicProperties, IAmqpHeader
            => BasicPublishAsync(exchange, routingKey, mandatory, basicProperties, body, cancellationToken);

        public ValueTask BasicPublishAsync<TProperties>(CachedString exchange, CachedString routingKey, bool mandatory, TProperties basicProperties, ReadOnlyMemory<byte> body, CancellationToken cancellationToken = default) where TProperties : IReadOnlyBasicProperties, IAmqpHeader
            => BasicPublishAsync(exchange.Value, routingKey.Value, mandatory, basicProperties, body, cancellationToken);

        public ValueTask BasicPublishAsync<TProperties>(CachedString exchange, CachedString routingKey, bool mandatory, TProperties basicProperties, ReadOnlyMemory<byte> body, IDisposable? propertiesLifetime, CancellationToken cancellationToken = default) where TProperties : IReadOnlyBasicProperties, IAmqpHeader
            => BasicPublishAsync(exchange.Value, routingKey.Value, mandatory, basicProperties, body, cancellationToken);

        public ValueTask BasicPublishAsync<TProperties>(string exchange, string routingKey, bool mandatory, TProperties basicProperties, System.Buffers.ReadOnlySequence<byte> body, IDisposable? propertiesLifetime, CancellationToken cancellationToken = default) where TProperties : IReadOnlyBasicProperties, IAmqpHeader
            => BasicPublishAsync(exchange, routingKey, mandatory, basicProperties, ReadOnlyMemory<byte>.Empty, cancellationToken);

        public ValueTask BasicPublishAsync<TProperties>(CachedString exchange, CachedString routingKey, bool mandatory, TProperties basicProperties, System.Buffers.ReadOnlySequence<byte> body, IDisposable? propertiesLifetime, CancellationToken cancellationToken = default) where TProperties : IReadOnlyBasicProperties, IAmqpHeader
            => BasicPublishAsync(exchange.Value, routingKey.Value, mandatory, basicProperties, ReadOnlyMemory<byte>.Empty, cancellationToken);

        public Task<BasicGetResult?> BasicGetAsync(string queue, bool autoAck, CancellationToken cancellationToken = default) => Task.FromResult<BasicGetResult?>(null);

        public Task ExchangeDeclareAsync(string exchange, string type, bool durable, bool autoDelete, IDictionary<string, object?>? arguments = null, bool passive = false, bool noWait = false, CancellationToken cancellationToken = default)
        {
            Interlocked.Increment(ref _exchangeDeclareCount);
            return Task.CompletedTask;
        }

        public Task ExchangeDeclarePassiveAsync(string exchange, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task ExchangeDeleteAsync(string exchange, bool ifUnused = false, bool noWait = false, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task ExchangeBindAsync(string destination, string source, string routingKey, IDictionary<string, object?>? arguments = null, bool noWait = false, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task ExchangeUnbindAsync(string destination, string source, string routingKey, IDictionary<string, object?>? arguments = null, bool noWait = false, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<QueueDeclareOk> QueueDeclareAsync(string queue, bool durable, bool exclusive, bool autoDelete, IDictionary<string, object?>? arguments = null, bool passive = false, bool noWait = false, CancellationToken cancellationToken = default) => Task.FromResult(new QueueDeclareOk(queue, 0, 0));
        public Task<QueueDeclareOk> QueueDeclarePassiveAsync(string queue, CancellationToken cancellationToken = default) => Task.FromResult(new QueueDeclareOk(queue, 0, 0));
        public Task<uint> QueueDeleteAsync(string queue, bool ifUnused = false, bool ifEmpty = false, bool noWait = false, CancellationToken cancellationToken = default) => Task.FromResult(0u);
        public Task<uint> QueuePurgeAsync(string queue, CancellationToken cancellationToken = default) => Task.FromResult(0u);
        public Task QueueBindAsync(string queue, string exchange, string routingKey, IDictionary<string, object?>? arguments = null, bool noWait = false, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task QueueUnbindAsync(string queue, string exchange, string routingKey, IDictionary<string, object?>? arguments = null, CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task<uint> MessageCountAsync(string queue, CancellationToken cancellationToken = default) => Task.FromResult(0u);
        public Task<uint> ConsumerCountAsync(string queue, CancellationToken cancellationToken = default) => Task.FromResult(0u);
        public Task TxCommitAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task TxRollbackAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public Task TxSelectAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;

        public Task CloseAsync(ushort replyCode = 200, string replyText = "Goodbye", bool abort = false, CancellationToken cancellationToken = default)
        {
            Volatile.Write(ref _isOpen, 0);
            CloseReason = new ShutdownEventArgs(ShutdownInitiator.Application, replyCode, replyText);
            return Task.CompletedTask;
        }

        public Task CloseAsync(ShutdownEventArgs reason, bool abort = false) => CloseAsync(reason.ReplyCode, reason.ReplyText, abort);
        public Task CloseAsync(ShutdownEventArgs reason, bool abort, CancellationToken cancellationToken) => CloseAsync(reason.ReplyCode, reason.ReplyText, abort, cancellationToken);
        public ValueTask DisposeAsync() => new(CloseAsync());
        public void Dispose() => CloseAsync().GetAwaiter().GetResult();
    }
}
