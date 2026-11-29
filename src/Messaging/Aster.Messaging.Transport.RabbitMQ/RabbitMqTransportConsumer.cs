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
    private readonly SemaphoreSlim _lifecycleGate = new(1, 1);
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
    private bool _recovering;
    private bool _recoveryPending;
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
        catch (MessagingConfigurationException)
        {
            RabbitMqTransportLog.EndpointConfigurationError(_logger, _transport.TransportName, Endpoint.Name);
            lock (_gate)
            {
                if (_state == ConsumerState.Started)
                {
                    _state = ConsumerState.Stopped;
                }
            }

            throw;
        }
        catch (Exception) when (_transport.StartupConnectMode == StartupConnectMode.Background && !cancellationToken.IsCancellationRequested)
        {
            // In Background mode, transient attach/topology errors (e.g. missing configure permission) retry asynchronously.
            TriggerRecovery("background-start-attach");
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

    internal void BeginStopping()
    {
        lock (_gate)
        {
            if (_state == ConsumerState.Created)
            {
                _state = ConsumerState.Stopped;
            }
            else if (_state == ConsumerState.Started)
            {
                _state = ConsumerState.Stopping;
            }
        }
    }

    internal void OnTransportFaulted()
    {
        CancelRecovery();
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

        try
        {
            await _transport.EnsureEndpointProvisionedOnBrokerAsync(Endpoint, cancellationToken).ConfigureAwait(false);
            await AttachConsumerAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (MessagingConfigurationException)
        {
            RabbitMqTransportLog.EndpointConfigurationError(_logger, _transport.TransportName, Endpoint.Name);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
        }
        catch
        {
            TriggerRecovery("background-attach-retry");
        }
    }

    internal void OnConnectionRecovered()
    {
        bool needsRecovery;
        lock (_gate)
        {
            needsRecovery = _state == ConsumerState.Started
                && !_transport.IsFaulted
                && (_channel is null || !_channel.IsOpen);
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

            if (_inFlightCount > 0)
            {
                _drainedTcs ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                drainTask = _drainedTcs.Task;
            }
        }

        CancelRecovery();

        // Cancel server subscription first so RabbitMQ stops dispatching new deliveries.
        if (channel is not null && !string.IsNullOrEmpty(consumerTag))
        {
            await CancelBrokerConsumerSafeAsync(channel, consumerTag, cancellationToken).ConfigureAwait(false);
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

        await DetachAndCloseChannelAsync(cancellationToken).ConfigureAwait(false);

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
        Task? drainTask = null;
        Task? recoveryTask;

        lock (_gate)
        {
            if (_state == ConsumerState.Disposed)
            {
                return;
            }

            shouldTearDown = _state is ConsumerState.Started or ConsumerState.Stopping;
            _state = ConsumerState.Disposed;
            recoveryTask = _recoveryTask;

            if (_inFlightCount > 0)
            {
                _drainedTcs ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                drainTask = _drainedTcs.Task;
            }
        }

        CancelRecovery();

        if (shouldTearDown)
        {
            CancelInFlight();
        }

        // Wait for cancelled in-flight handlers to finish their async finally cleanup before tearing down channels.
        if (drainTask is not null && !drainTask.IsCompleted)
        {
            await drainTask.ConfigureAwait(false);
        }

        await DetachAndCloseChannelAsync(CancellationToken.None).ConfigureAwait(false);

        if (recoveryTask is not null)
        {
            try
            {
                await recoveryTask.ConfigureAwait(false);
            }
            catch
            {
            }
        }

        _recoveryCts.Dispose();
        _inFlightCts.Dispose();
        _channelOpGate.Dispose();
        _lifecycleGate.Dispose();
    }

    private async Task AttachConsumerAsync(CancellationToken cancellationToken)
    {
        await _lifecycleGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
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

            var connection = _transport.TryGetOpenConnection()
                ?? throw new MessagingException("RabbitMQ transport is not currently connected to the broker.");

            ushort concurrency = (ushort)(Endpoint.ConcurrentMessageLimit ?? 1);
            ushort prefetch = (ushort)(Endpoint.PrefetchCount ?? Math.Max(16, (int)concurrency));

            var options = new CreateChannelOptions(
                publisherConfirmationsEnabled: false,
                publisherConfirmationTrackingEnabled: false,
                consumerDispatchConcurrency: concurrency);

            var channel = await connection.CreateChannelAsync(options, cancellationToken).ConfigureAwait(false);
            AsyncEventingBasicConsumer? basicConsumer = null;
            try
            {
                await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: prefetch, global: false, cancellationToken).ConfigureAwait(false);

                basicConsumer = new AsyncEventingBasicConsumer(channel);
                basicConsumer.ReceivedAsync += OnMessageReceivedAsync;
                basicConsumer.UnregisteredAsync += OnConsumerUnregisteredAsync;
                channel.ChannelShutdownAsync += OnChannelShutdownAsync;

                // Assign _channel and _basicConsumer BEFORE BasicConsumeAsync so early shutdown/cancel events are observed.
                lock (_gate)
                {
                    if (_state != ConsumerState.Started)
                    {
                        basicConsumer.ReceivedAsync -= OnMessageReceivedAsync;
                        basicConsumer.UnregisteredAsync -= OnConsumerUnregisteredAsync;
                        channel.ChannelShutdownAsync -= OnChannelShutdownAsync;
                        goto CloseEarly;
                    }

                    _channel = channel;
                    _basicConsumer = basicConsumer;
                    _consumerTag = null;
                }

                var consumerTag = await channel.BasicConsumeAsync(
                    queue: Endpoint.Name,
                    autoAck: false,
                    consumer: basicConsumer,
                    cancellationToken: cancellationToken).ConfigureAwait(false);

                bool keepChannel;
                lock (_gate)
                {
                    keepChannel = _state == ConsumerState.Started && ReferenceEquals(_channel, channel);
                    if (keepChannel)
                    {
                        _consumerTag = consumerTag;
                    }
                    else if (ReferenceEquals(_channel, channel))
                    {
                        _channel = null;
                        _basicConsumer = null;
                        _consumerTag = null;
                    }
                }

                if (!keepChannel)
                {
                    basicConsumer.ReceivedAsync -= OnMessageReceivedAsync;
                    basicConsumer.UnregisteredAsync -= OnConsumerUnregisteredAsync;
                    channel.ChannelShutdownAsync -= OnChannelShutdownAsync;
                    await CancelBrokerConsumerSafeAsync(channel, consumerTag, CancellationToken.None).ConfigureAwait(false);
                    await CloseChannelSafeAsync(channel, CancellationToken.None).ConfigureAwait(false);
                }

                return;

            CloseEarly:
                await CloseChannelSafeAsync(channel, CancellationToken.None).ConfigureAwait(false);
            }
            catch
            {
                lock (_gate)
                {
                    if (ReferenceEquals(_channel, channel))
                    {
                        _channel = null;
                        _basicConsumer = null;
                        _consumerTag = null;
                    }
                }

                if (basicConsumer is not null)
                {
                    basicConsumer.ReceivedAsync -= OnMessageReceivedAsync;
                    basicConsumer.UnregisteredAsync -= OnConsumerUnregisteredAsync;
                }

                channel.ChannelShutdownAsync -= OnChannelShutdownAsync;
                await CloseChannelSafeAsync(channel, CancellationToken.None).ConfigureAwait(false);
                throw;
            }
        }
        finally
        {
            _lifecycleGate.Release();
        }
    }

    private async Task OnMessageReceivedAsync(object sender, BasicDeliverEventArgs ea)
    {
        var consumer = (AsyncEventingBasicConsumer)sender;
        var channel = consumer.Channel;

        // Atomically check consumer state and increment _inFlightCount under the same lock (B1/C1).
        bool accepted;
        lock (_gate)
        {
            if (_state == ConsumerState.Started && !_inFlightToken.IsCancellationRequested)
            {
                _inFlightCount++;
                accepted = true;
            }
            else
            {
                accepted = false;
            }
        }

        if (!accepted)
        {
            RabbitMqTransportLog.MessageAbandoned(
                _logger,
                _transport.TransportName,
                Endpoint.Name,
                ea.BasicProperties.MessageId ?? string.Empty,
                ea.BasicProperties.Type ?? string.Empty);

            await BasicNackSafeAsync(channel, ea.DeliveryTag, requeue: true).ConfigureAwait(false);
            return;
        }

        try
        {
            // Check payload size BEFORE copying body bytes into memory (tech-design-p4-p5 §6.3 S4-N5/N6).
            if (ea.Body.Length > _transport.MaxMessageSizeBytes)
            {
                var exType = typeof(MessageRejectedException).FullName;
                RabbitMqTransportLog.MessageDeadLettered(
                    _logger,
                    _transport.TransportName,
                    Endpoint.Name,
                    ea.BasicProperties.MessageId ?? string.Empty,
                    ea.BasicProperties.Type ?? string.Empty,
                    "rejected",
                    exType);

                // Republish to DLQ with empty body + reason & original-size headers (without copying oversized payload).
                await DeadLetterAndAckAsync(
                    channel,
                    ea,
                    ReadOnlyMemory<byte>.Empty,
                    "rejected",
                    exType,
                    originalSizeBytes: ea.Body.Length).ConfigureAwait(false);
                return;
            }

            // Copy body once so we never touch the pooled RabbitMQ buffer after any await.
            var bodyCopy = ea.Body.ToArray();

            TransportMessage transportMessage;
            try
            {
                transportMessage = RabbitMqEnvelopeMapper.FromDelivery(
                    ea,
                    bodyCopy,
                    _transport.TransportName,
                    Endpoint.Name,
                    _transport.TimeProvider);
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

            // Phase 1: Execute handler (faults dead-letter; SimulatedCrash / stop cancellation requeue).
            var handlerSucceeded = false;
            try
            {
                await _handler(transportMessage, _inFlightToken).ConfigureAwait(false);
                handlerSucceeded = true;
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

            // Phase 2: Separate ACK from handler try/catch (C3/N2): handler succeeded -> ACK failure logs Warning and NEVER dead-letters.
            if (handlerSucceeded)
            {
                try
                {
                    if (_transport.TestHooks?.AfterHandlerBeforeAck is { } afterHook)
                    {
                        await afterHook(transportMessage).ConfigureAwait(false);
                    }

                    await BasicAckForHandlerAsync(channel, ea.DeliveryTag).ConfigureAwait(false);
                }
                catch (SimulatedCrashException)
                {
                    await BasicNackSafeAsync(channel, ea.DeliveryTag, requeue: true).ConfigureAwait(false);
                }
                catch (Exception ackEx)
                {
                    RabbitMqTransportLog.MessageAckFailed(
                        _logger,
                        _transport.TransportName,
                        Endpoint.Name,
                        transportMessage.Envelope.MessageId,
                        ackEx.GetType().FullName ?? ackEx.GetType().Name);
                }
            }
        }
        finally
        {
            lock (_gate)
            {
                _inFlightCount--;
                if (_inFlightCount == 0 && _state is ConsumerState.Stopping or ConsumerState.Stopped or ConsumerState.Disposed)
                {
                    _drainedTcs?.TrySetResult();
                }
            }
        }
    }

    private async Task DeadLetterAndAckAsync(
        IChannel channel,
        BasicDeliverEventArgs ea,
        ReadOnlyMemory<byte> body,
        string reason,
        string? exceptionType,
        int? originalSizeBytes = null)
    {
        var dlqProps = RabbitMqEnvelopeMapper.CreateDeadLetterProperties(
            ea.BasicProperties,
            Endpoint.Name,
            reason,
            exceptionType,
            originalSizeBytes);

        try
        {
            if (_transport.TestHooks?.BeforeDeadLetterPublish is { } beforeDlq)
            {
                await beforeDlq().ConfigureAwait(false);
            }

            await _transport.PublishDeadLetterAsync(Endpoint.Name, dlqProps, body, CancellationToken.None).ConfigureAwait(false);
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
            shouldRecover = _state == ConsumerState.Started
                && !_transport.IsFaulted
                && ReferenceEquals(sender, _basicConsumer);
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
            shouldRecover = _state == ConsumerState.Started
                && !_transport.IsFaulted
                && ReferenceEquals(sender, _channel);
        }

        // If connection itself dropped while AutomaticRecovery is enabled, RabbitMQ.Client auto-recovers
        // both connection and channels; OnConnectionRecovered() will step in if the channel stays closed.
        // If AutomaticRecovery is disabled and transport is Faulted, do not start consumer recovery.
        if (shouldRecover && _transport.TryGetOpenConnection() is not null)
        {
            TriggerRecovery($"channel-shutdown:{e.ReplyCode}");
        }

        return Task.CompletedTask;
    }

    internal void TriggerRecovery(string trigger)
    {
        lock (_gate)
        {
            if (_state != ConsumerState.Started || _transport.IsFaulted)
            {
                return;
            }

            if (_recovering)
            {
                _recoveryPending = true;
                return;
            }

            _recovering = true;
            _recoveryPending = false;
            RabbitMqTransportLog.ConsumerRecoveryStarted(_logger, _transport.TransportName, Endpoint.Name, trigger);
            _recoveryTask = Task.Run(RecoverConsumerLoopAsync, CancellationToken.None);
        }
    }

    private async Task RecoverConsumerLoopAsync()
    {
        try
        {
            while (true)
            {
                var attempt = 0;
                var delay = InitialRecoveryDelay;

                await DetachAndCloseChannelAsync(CancellationToken.None).ConfigureAwait(false);
                _transport.InvalidateEndpointTopologyCache(Endpoint.Name);

                var recovered = false;
                while (!_recoveryToken.IsCancellationRequested)
                {
                    lock (_gate)
                    {
                        if (_state != ConsumerState.Started || _transport.IsFaulted)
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
                        recovered = true;
                        break;
                    }
                    catch (MessagingConfigurationException)
                    {
                        RabbitMqTransportLog.EndpointConfigurationError(_logger, _transport.TransportName, Endpoint.Name);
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

                lock (_gate)
                {
                    if (_recoveryPending && _state == ConsumerState.Started && !_transport.IsFaulted && !_recoveryToken.IsCancellationRequested)
                    {
                        _recoveryPending = false;
                        continue;
                    }

                    if (!recovered || !_recoveryPending)
                    {
                        _recovering = false;
                        _recoveryPending = false;
                        return;
                    }
                }
            }
        }
        finally
        {
            lock (_gate)
            {
                _recovering = false;
                _recoveryPending = false;
            }
        }
    }

    private async Task BasicAckForHandlerAsync(IChannel channel, ulong deliveryTag)
    {
        if (!channel.IsOpen)
        {
            throw new AlreadyClosedException(new ShutdownEventArgs(ShutdownInitiator.Library, 0, "Channel is closed."));
        }

        await _channelOpGate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        try
        {
            if (!channel.IsOpen)
            {
                throw new AlreadyClosedException(new ShutdownEventArgs(ShutdownInitiator.Library, 0, "Channel is closed."));
            }

            await channel.BasicAckAsync(deliveryTag, multiple: false, CancellationToken.None).ConfigureAwait(false);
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

    private async Task CancelBrokerConsumerSafeAsync(IChannel channel, string consumerTag, CancellationToken cancellationToken)
    {
        if (!channel.IsOpen)
        {
            return;
        }

        try
        {
            await _channelOpGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            return;
        }
        catch (ObjectDisposedException)
        {
            return;
        }

        try
        {
            if (channel.IsOpen)
            {
                await channel.BasicCancelAsync(consumerTag, noWait: false, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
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

    private async Task DetachAndCloseChannelAsync(CancellationToken cancellationToken)
    {
        var acquired = false;
        try
        {
            await _lifecycleGate.WaitAsync(cancellationToken).ConfigureAwait(false);
            acquired = true;
        }
        catch (OperationCanceledException)
        {
        }
        catch (ObjectDisposedException)
        {
        }

        try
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
                await CloseChannelSafeAsync(channel, cancellationToken).ConfigureAwait(false);
            }
        }
        finally
        {
            if (acquired)
            {
                try
                {
                    _lifecycleGate.Release();
                }
                catch (ObjectDisposedException)
                {
                }
            }
        }
    }

    private static async Task CloseChannelSafeAsync(IChannel channel, CancellationToken cancellationToken)
    {
        try
        {
            if (channel.IsOpen)
            {
                await channel.CloseAsync(cancellationToken).ConfigureAwait(false);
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
