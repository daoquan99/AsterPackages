using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;

namespace Aster.Messaging.Transport.RabbitMQ;

internal sealed class RabbitMqTransportConsumer : ITransportConsumer
{
    private enum ConsumerState
    {
        Created = 0,
        Started = 1,
        Stopping = 2,
        Stopped = 3,
        Disposed = 4,
    }

    private static readonly TimeSpan InitialRecoveryDelay = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan MaxRecoveryDelay = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan AbandonAckGracePeriod = TimeSpan.FromMilliseconds(250);

    private readonly RabbitMqTransport _transport;
    private readonly TransportMessageHandler _handler;
    private readonly ILogger<RabbitMqTransport> _logger;
    private readonly object _gate = new();
    private readonly SemaphoreSlim _channelOpGate = new(1, 1);
    private readonly CancellationTokenSource _recoveryCts = new();
    private readonly CancellationTokenSource _inFlightCts = new();
    private readonly CancellationToken _recoveryToken;
    private readonly CancellationToken _inFlightToken;

    private ConsumerState _state = ConsumerState.Created;
    private IChannel? _channel;
    private AsyncEventingBasicConsumer? _basicConsumer;
    private string? _consumerTag;
    private int _inFlightCount;
    private TaskCompletionSource? _drainedTcs;
    private int _recovering;
    private Task? _recoveryTask;

    public RabbitMqTransportConsumer(
        RabbitMqTransport transport,
        EndpointDefinition endpoint,
        TransportMessageHandler handler,
        ILogger<RabbitMqTransport> logger)
    {
        _transport = transport;
        Endpoint = endpoint;
        _handler = handler;
        _logger = logger;
        _recoveryToken = _recoveryCts.Token;
        _inFlightToken = _inFlightCts.Token;
    }

    public EndpointDefinition Endpoint { get; }

    public async Task Start(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();

        lock (_gate)
        {
            if (_state != ConsumerState.Created)
            {
                throw new InvalidOperationException($"Consumer for endpoint '{Endpoint.Name}' has already been started or stopped.");
            }

            _state = ConsumerState.Started;
        }

        // In StartupConnectMode.Background, the broker connection may not be ready yet;
        // OnConnectionReadyAsync will attach the consumer once connected.
        if (_transport.TryGetOpenConnection() is null)
        {
            return;
        }

        try
        {
            await AttachConsumerAsync(cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            lock (_gate)
            {
                if (_state == ConsumerState.Started)
                {
                    _state = ConsumerState.Stopped;
                }
            }

            throw;
        }
    }

    internal async Task OnConnectionReadyAsync(CancellationToken cancellationToken)
    {
        lock (_gate)
        {
            if (_state != ConsumerState.Started)
            {
                return;
            }

            if (_channel is { IsOpen: true } && !string.IsNullOrEmpty(_consumerTag))
            {
                return;
            }
        }

        await AttachConsumerAsync(cancellationToken).ConfigureAwait(false);
    }

    internal void OnConnectionRecovered()
    {
        bool needsRecovery;
        lock (_gate)
        {
            needsRecovery = _state == ConsumerState.Started && (_channel is null || !_channel.IsOpen);
        }

        if (needsRecovery)
        {
            TriggerRecovery("connection-recovered-channel-closed");
        }
    }

    public async Task Stop(CancellationToken cancellationToken = default)
    {
        IChannel? channel;
        string? consumerTag;
        Task? recoveryTask;
        Task? drainTask = null;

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
            channel = _channel;
            consumerTag = _consumerTag;
            recoveryTask = _recoveryTask;
        }

        CancelRecovery();

        // Cancel server subscription first so RabbitMQ stops dispatching new deliveries.
        if (channel is not null && !string.IsNullOrEmpty(consumerTag))
        {
            await CancelBrokerConsumerSafeAsync(channel, consumerTag).ConfigureAwait(false);
        }

        lock (_gate)
        {
            if (Volatile.Read(ref _inFlightCount) > 0)
            {
                _drainedTcs ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                drainTask = _drainedTcs.Task;
            }
        }

        if (drainTask is not null && !drainTask.IsCompleted)
        {
            using var reg = cancellationToken.Register(static state => ((RabbitMqTransportConsumer)state!).CancelInFlight(), this);
            try
            {
                await drainTask.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                CancelInFlight();
                // Allow cooperative handlers a brief grace period to execute BasicNack(requeue: true) before closing channel.
                using var graceCts = new CancellationTokenSource(AbandonAckGracePeriod);
                try
                {
                    await drainTask.WaitAsync(graceCts.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    // Closing the channel below also causes the broker to requeue any remaining unacked deliveries.
                }
            }
        }

        await DetachAndCloseChannelAsync().ConfigureAwait(false);

        if (recoveryTask is not null)
        {
            try
            {
                await recoveryTask.ConfigureAwait(false);
            }
            catch
            {
                // Ignore cancellation or shutdown faults from background recovery.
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

    public async ValueTask DisposeAsync()
    {
        bool shouldTearDown;
        lock (_gate)
        {
            if (_state == ConsumerState.Disposed)
            {
                return;
            }

            shouldTearDown = _state is ConsumerState.Started or ConsumerState.Stopping;
            _state = ConsumerState.Disposed;
        }

        CancelRecovery();

        if (shouldTearDown)
        {
            CancelInFlight();
        }

        await DetachAndCloseChannelAsync().ConfigureAwait(false);

        _recoveryCts.Dispose();
        _inFlightCts.Dispose();
        _channelOpGate.Dispose();
    }

    private async Task AttachConsumerAsync(CancellationToken cancellationToken)
    {
        var connection = _transport.TryGetOpenConnection()
            ?? throw new MessagingException("RabbitMQ transport is not currently connected to the broker.");

        ushort concurrency = (ushort)(Endpoint.ConcurrentMessageLimit ?? 1);
        ushort prefetch = (ushort)(Endpoint.PrefetchCount ?? Math.Max(16, (int)concurrency));

        var options = new CreateChannelOptions(
            publisherConfirmationsEnabled: false,
            publisherConfirmationTrackingEnabled: false,
            consumerDispatchConcurrency: concurrency);

        var channel = await connection.CreateChannelAsync(options, cancellationToken).ConfigureAwait(false);
        try
        {
            await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: prefetch, global: false, cancellationToken).ConfigureAwait(false);

            var basicConsumer = new AsyncEventingBasicConsumer(channel);
            basicConsumer.ReceivedAsync += OnMessageReceivedAsync;
            basicConsumer.UnregisteredAsync += OnConsumerUnregisteredAsync;
            channel.ChannelShutdownAsync += OnChannelShutdownAsync;

            var consumerTag = await channel.BasicConsumeAsync(
                queue: Endpoint.Name,
                autoAck: false,
                consumer: basicConsumer,
                cancellationToken: cancellationToken).ConfigureAwait(false);

            bool keepChannel;
            lock (_gate)
            {
                keepChannel = _state == ConsumerState.Started;
                if (keepChannel)
                {
                    _channel = channel;
                    _basicConsumer = basicConsumer;
                    _consumerTag = consumerTag;
                }
            }

            if (!keepChannel)
            {
                basicConsumer.ReceivedAsync -= OnMessageReceivedAsync;
                basicConsumer.UnregisteredAsync -= OnConsumerUnregisteredAsync;
                channel.ChannelShutdownAsync -= OnChannelShutdownAsync;
                await CloseChannelSafeAsync(channel).ConfigureAwait(false);
            }
        }
        catch
        {
            await CloseChannelSafeAsync(channel).ConfigureAwait(false);
            throw;
        }
    }

    private async Task OnMessageReceivedAsync(object sender, BasicDeliverEventArgs ea)
    {
        var consumer = (AsyncEventingBasicConsumer)sender;
        var channel = consumer.Channel;

        Interlocked.Increment(ref _inFlightCount);
        try
        {
            if (_inFlightToken.IsCancellationRequested)
            {
                await BasicNackSafeAsync(channel, ea.DeliveryTag, requeue: true).ConfigureAwait(false);
                return;
            }

            // Check payload size BEFORE copying body bytes into memory (tech-design-p4-p5 §6.3 S4-N5/N6).
            if (ea.Body.Length > _transport.MaxMessageSizeBytes)
            {
                RabbitMqTransportLog.MessageDeadLettered(
                    _logger,
                    _transport.TransportName,
                    Endpoint.Name,
                    ea.BasicProperties.MessageId ?? string.Empty,
                    ea.BasicProperties.Type ?? string.Empty,
                    "rejected",
                    typeof(MessageRejectedException).FullName);

                // Reject directly to broker DLX without allocating a buffer copy for oversized payloads.
                await BasicRejectSafeAsync(channel, ea.DeliveryTag, requeue: false).ConfigureAwait(false);
                return;
            }

            // Copy body early so we never touch the pooled RabbitMQ buffer after any await.
            var bodyCopy = ea.Body.ToArray();

            TransportMessage transportMessage;
            try
            {
                transportMessage = RabbitMqEnvelopeMapper.FromDelivery(
                    ea,
                    _transport.TransportName,
                    Endpoint.Name,
                    _transport.MaxMessageSizeBytes);
            }
            catch (MessageRejectedException ex)
            {
                var exType = ex.GetType().FullName;
                RabbitMqTransportLog.MessageDeadLettered(
                    _logger,
                    _transport.TransportName,
                    Endpoint.Name,
                    ea.BasicProperties.MessageId ?? string.Empty,
                    ea.BasicProperties.Type ?? string.Empty,
                    "rejected",
                    exType);

                await DeadLetterAndAckAsync(channel, ea, bodyCopy, "rejected", exType).ConfigureAwait(false);
                return;
            }

            try
            {
                await _handler(transportMessage, _inFlightToken).ConfigureAwait(false);

                if (_transport.TestHooks?.AfterHandlerBeforeAck is { } afterHook)
                {
                    await afterHook(transportMessage).ConfigureAwait(false);
                }

                await BasicAckSafeAsync(channel, ea.DeliveryTag).ConfigureAwait(false);
            }
            catch (SimulatedCrashException)
            {
                // Test-only seam (§6.5): neither ack nor dead-letter; requeue so broker redelivers.
                await BasicNackSafeAsync(channel, ea.DeliveryTag, requeue: true).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (_inFlightToken.IsCancellationRequested)
            {
                RabbitMqTransportLog.MessageAbandoned(
                    _logger,
                    _transport.TransportName,
                    Endpoint.Name,
                    transportMessage.Envelope.MessageId,
                    transportMessage.Envelope.MessageType);

                await BasicNackSafeAsync(channel, ea.DeliveryTag, requeue: true).ConfigureAwait(false);
            }
            catch (MessageRejectedException ex)
            {
                var exType = ex.GetType().FullName;
                RabbitMqTransportLog.MessageDeadLettered(
                    _logger,
                    _transport.TransportName,
                    Endpoint.Name,
                    transportMessage.Envelope.MessageId,
                    transportMessage.Envelope.MessageType,
                    "rejected",
                    exType);

                await DeadLetterAndAckAsync(channel, ea, bodyCopy, "rejected", exType).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                var exType = ex.GetType().FullName;
                RabbitMqTransportLog.MessageDeadLettered(
                    _logger,
                    _transport.TransportName,
                    Endpoint.Name,
                    transportMessage.Envelope.MessageId,
                    transportMessage.Envelope.MessageType,
                    "consumer-faulted",
                    exType);

                await DeadLetterAndAckAsync(channel, ea, bodyCopy, "consumer-faulted", exType).ConfigureAwait(false);
            }
        }
        finally
        {
            if (Interlocked.Decrement(ref _inFlightCount) == 0)
            {
                lock (_gate)
                {
                    if (_state is ConsumerState.Stopping or ConsumerState.Stopped or ConsumerState.Disposed)
                    {
                        _drainedTcs?.TrySetResult();
                    }
                }
            }
        }
    }

    private async Task DeadLetterAndAckAsync(
        IChannel channel,
        BasicDeliverEventArgs ea,
        byte[] bodyCopy,
        string reason,
        string? exceptionType)
    {
        var dlqProps = RabbitMqEnvelopeMapper.CreateDeadLetterProperties(
            ea.BasicProperties,
            Endpoint.Name,
            reason,
            exceptionType);

        try
        {
            if (_transport.TestHooks?.BeforeDeadLetterPublish is { } beforeDlq)
            {
                await beforeDlq().ConfigureAwait(false);
            }

            await _transport.PublishDeadLetterAsync(Endpoint.Name, dlqProps, bodyCopy, CancellationToken.None).ConfigureAwait(false);
            await BasicAckSafeAsync(channel, ea.DeliveryTag).ConfigureAwait(false);
        }
        catch (Exception dlqEx)
        {
            // Republish to DLQ failed: fall back to BasicReject(requeue: false) so broker DLX dead-letters atomically without hot-loop.
            RabbitMqTransportLog.DeadLetterRepublishFailed(_logger, _transport.TransportName, Endpoint.Name, dlqEx.GetType().FullName);
            await BasicRejectSafeAsync(channel, ea.DeliveryTag, requeue: false).ConfigureAwait(false);
        }
    }

    private Task OnConsumerUnregisteredAsync(object sender, ConsumerEventArgs e)
    {
        bool shouldRecover;
        lock (_gate)
        {
            shouldRecover = _state == ConsumerState.Started && ReferenceEquals(sender, _basicConsumer);
        }

        if (shouldRecover)
        {
            TriggerRecovery("basic.cancel");
        }

        return Task.CompletedTask;
    }

    private Task OnChannelShutdownAsync(object sender, ShutdownEventArgs e)
    {
        if (e.Initiator == ShutdownInitiator.Application)
        {
            return Task.CompletedTask;
        }

        bool shouldRecover;
        lock (_gate)
        {
            shouldRecover = _state == ConsumerState.Started && ReferenceEquals(sender, _channel);
        }

        // If connection itself dropped while AutomaticRecovery is enabled, RabbitMQ.Client auto-recovers
        // both connection and channels; OnConnectionRecovered() will step in if the channel stays closed.
        if (shouldRecover && (_transport.TryGetOpenConnection() is not null || !_transport.AutomaticRecovery))
        {
            TriggerRecovery($"channel-shutdown:{e.ReplyCode}");
        }

        return Task.CompletedTask;
    }

    private void TriggerRecovery(string trigger)
    {
        if (Interlocked.CompareExchange(ref _recovering, 1, 0) != 0)
        {
            return;
        }

        lock (_gate)
        {
            if (_state != ConsumerState.Started)
            {
                Volatile.Write(ref _recovering, 0);
                return;
            }

            RabbitMqTransportLog.ConsumerRecoveryStarted(_logger, _transport.TransportName, Endpoint.Name, trigger);
            _recoveryTask = Task.Run(RecoverConsumerLoopAsync, CancellationToken.None);
        }
    }

    private async Task RecoverConsumerLoopAsync()
    {
        var attempt = 0;
        var delay = InitialRecoveryDelay;

        try
        {
            await DetachAndCloseChannelAsync().ConfigureAwait(false);
            _transport.InvalidateEndpointTopologyCache(Endpoint.Name);

            while (!_recoveryToken.IsCancellationRequested)
            {
                lock (_gate)
                {
                    if (_state != ConsumerState.Started)
                    {
                        return;
                    }
                }

                attempt++;
                try
                {
                    if (_transport.TryGetOpenConnection() is null)
                    {
                        throw new MessagingException("Broker connection is not currently open.");
                    }

                    await _transport.EnsureEndpointProvisionedOnBrokerAsync(Endpoint, _recoveryToken).ConfigureAwait(false);
                    await AttachConsumerAsync(_recoveryToken).ConfigureAwait(false);
                    RabbitMqTransportLog.ConsumerRecovered(_logger, _transport.TransportName, Endpoint.Name);
                    return;
                }
                catch (OperationCanceledException) when (_recoveryToken.IsCancellationRequested)
                {
                    return;
                }
                catch (Exception ex)
                {
                    RabbitMqTransportLog.ConsumerRecoveryAttemptFailed(
                        _logger,
                        _transport.TransportName,
                        Endpoint.Name,
                        attempt,
                        ex.GetType().FullName ?? ex.GetType().Name,
                        delay.TotalMilliseconds);

                    try
                    {
                        await Task.Delay(delay, _recoveryToken).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException)
                    {
                        return;
                    }

                    delay = TimeSpan.FromTicks(Math.Min(delay.Ticks * 2, MaxRecoveryDelay.Ticks));
                }
            }
        }
        finally
        {
            Volatile.Write(ref _recovering, 0);
        }
    }

    private async Task BasicAckSafeAsync(IChannel channel, ulong deliveryTag)
    {
        if (!channel.IsOpen)
        {
            return;
        }

        try
        {
            await _channelOpGate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (ObjectDisposedException)
        {
            return;
        }

        try
        {
            if (channel.IsOpen)
            {
                await channel.BasicAckAsync(deliveryTag, multiple: false, CancellationToken.None).ConfigureAwait(false);
            }
        }
        catch (AlreadyClosedException)
        {
        }
        catch (ObjectDisposedException)
        {
        }
        finally
        {
            try
            {
                _channelOpGate.Release();
            }
            catch (ObjectDisposedException)
            {
            }
        }
    }

    private async Task BasicNackSafeAsync(IChannel channel, ulong deliveryTag, bool requeue)
    {
        if (!channel.IsOpen)
        {
            return;
        }

        try
        {
            await _channelOpGate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (ObjectDisposedException)
        {
            return;
        }

        try
        {
            if (channel.IsOpen)
            {
                await channel.BasicNackAsync(deliveryTag, multiple: false, requeue: requeue, CancellationToken.None).ConfigureAwait(false);
            }
        }
        catch (AlreadyClosedException)
        {
        }
        catch (ObjectDisposedException)
        {
        }
        finally
        {
            try
            {
                _channelOpGate.Release();
            }
            catch (ObjectDisposedException)
            {
            }
        }
    }

    private async Task BasicRejectSafeAsync(IChannel channel, ulong deliveryTag, bool requeue)
    {
        if (!channel.IsOpen)
        {
            return;
        }

        try
        {
            await _channelOpGate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (ObjectDisposedException)
        {
            return;
        }

        try
        {
            if (channel.IsOpen)
            {
                await channel.BasicRejectAsync(deliveryTag, requeue: requeue, CancellationToken.None).ConfigureAwait(false);
            }
        }
        catch (AlreadyClosedException)
        {
        }
        catch (ObjectDisposedException)
        {
        }
        finally
        {
            try
            {
                _channelOpGate.Release();
            }
            catch (ObjectDisposedException)
            {
            }
        }
    }

    private async Task CancelBrokerConsumerSafeAsync(IChannel channel, string consumerTag)
    {
        if (!channel.IsOpen)
        {
            return;
        }

        try
        {
            await _channelOpGate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (ObjectDisposedException)
        {
            return;
        }

        try
        {
            if (channel.IsOpen)
            {
                await channel.BasicCancelAsync(consumerTag, noWait: false, CancellationToken.None).ConfigureAwait(false);
            }
        }
        catch (AlreadyClosedException)
        {
        }
        catch (OperationInterruptedException)
        {
        }
        catch (ObjectDisposedException)
        {
        }
        finally
        {
            try
            {
                _channelOpGate.Release();
            }
            catch (ObjectDisposedException)
            {
            }
        }
    }

    private async Task DetachAndCloseChannelAsync()
    {
        IChannel? channel;
        AsyncEventingBasicConsumer? consumer;

        lock (_gate)
        {
            channel = _channel;
            consumer = _basicConsumer;
            _channel = null;
            _basicConsumer = null;
            _consumerTag = null;
        }

        if (consumer is not null)
        {
            consumer.ReceivedAsync -= OnMessageReceivedAsync;
            consumer.UnregisteredAsync -= OnConsumerUnregisteredAsync;
        }

        if (channel is not null)
        {
            channel.ChannelShutdownAsync -= OnChannelShutdownAsync;
            await CloseChannelSafeAsync(channel).ConfigureAwait(false);
        }
    }

    private static async Task CloseChannelSafeAsync(IChannel channel)
    {
        try
        {
            if (channel.IsOpen)
            {
                await channel.CloseAsync(CancellationToken.None).ConfigureAwait(false);
            }
        }
        catch
        {
            // Best-effort cleanup.
        }

        try
        {
            await channel.DisposeAsync().ConfigureAwait(false);
        }
        catch
        {
            // Best-effort cleanup.
        }
    }

    private void CancelRecovery()
    {
        try
        {
            _recoveryCts.Cancel();
        }
        catch (ObjectDisposedException)
        {
        }
    }

    private void CancelInFlight()
    {
        try
        {
            _inFlightCts.Cancel();
        }
        catch (ObjectDisposedException)
        {
        }
    }
}
