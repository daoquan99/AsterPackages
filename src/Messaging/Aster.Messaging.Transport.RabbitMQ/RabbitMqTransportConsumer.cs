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

    // basic.cancel / channel.close run with their own short timeout, independent of the caller's (possibly already cancelled) token:
    // skipping them would keep the broker subscription alive and let requeued deliveries come straight back (hot redelivery loop).
    private static readonly TimeSpan BrokerCancelTimeout = TimeSpan.FromSeconds(2);
    private static readonly TimeSpan ChannelCloseTimeout = TimeSpan.FromSeconds(2);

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
    private ChannelAckBatcher? _ackBatcher;
    private string? _consumerTag;
    private int _inFlightCount;
    private TaskCompletionSource? _drainedTcs;
    private bool _recovering;
    private bool _recoveryPending;
    private bool _pausedForPublishUnavailable;
    private Task? _recoveryTask;

    private int _attached;
    private int _reportedPaused;
    private long _attachedAtEpoch;

    private void SetAttached(bool attached)
    {
        var value = attached ? 1 : 0;
        var previous = Interlocked.Exchange(ref _attached, value);
        if (Endpoint.Temporary && previous != value) _transport.ReplyConsumerAttachmentChanged(value - previous);
    }

    private void SetPausedForPublishUnavailableLocked(bool paused)
    {
        if (Endpoint.Temporary)
        {
            return;
        }

        _pausedForPublishUnavailable = paused;
        SyncPausedReportLocked();
    }

    private void SyncPausedReportLocked()
    {
        if (Endpoint.Temporary)
        {
            return;
        }

        var shouldReport = _state == ConsumerState.Started && _pausedForPublishUnavailable ? 1 : 0;
        var prev = Interlocked.Exchange(ref _reportedPaused, shouldReport);
        if (prev != shouldReport)
        {
            _transport.DurableConsumerPauseChanged(shouldReport - prev);
        }
    }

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
            _pausedForPublishUnavailable = false;

            // In RabbitMqStartupConnectMode.Background, the broker consumer connection may not be ready yet;
            // OnConnectionReadyAsync will attach the consumer once connected.
            if (_transport.TryGetOpenConsumerConnection() is null)
            {
                return;
            }

            if (!Endpoint.Temporary && !_transport.IsPublishConnectionOperational)
            {
                SetPausedForPublishUnavailableLocked(true);
                return;
            }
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
                    SyncPausedReportLocked();
                }
            }

            CancelInFlight();
            throw;
        }
        catch (Exception) when (_transport.ConnectMode == RabbitMqStartupConnectMode.Background && !cancellationToken.IsCancellationRequested)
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
                    SyncPausedReportLocked();
                }
            }

            CancelInFlight();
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

            SyncPausedReportLocked();
        }
    }

    internal void OnTransportFaulted()
    {
        SetAttached(false);
        lock (_gate)
        {
            SetPausedForPublishUnavailableLocked(false);
        }

        CancelRecovery();
    }

    internal void OnConnectionShutdown()
    {
        if (Endpoint.Temporary)
        {
            SetAttached(false);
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

            if (!Endpoint.Temporary && (_pausedForPublishUnavailable || !_transport.IsPublishConnectionOperational))
            {
                SetPausedForPublishUnavailableLocked(true);
                return;
            }

            if (_channel is { IsOpen: true } && !string.IsNullOrEmpty(_consumerTag))
            {
                return;
            }
        }

        try
        {
            if (!Endpoint.Temporary)
            {
                await _transport.EnsureEndpointProvisionedOnBrokerAsync(Endpoint, cancellationToken).ConfigureAwait(false);
            }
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

    internal void OnConnectionRecovered(long currentConnectionEpoch, bool allowResumePaused = false)
    {
        bool needsRecovery;
        bool logResumed = false;
        string? trigger = null;
        lock (_gate)
        {
            if (_state != ConsumerState.Started || _transport.IsFaulted)
            {
                return;
            }

            var publishOperational = _transport.IsPublishConnectionOperational;
            if (!Endpoint.Temporary && (!publishOperational || (_pausedForPublishUnavailable && !allowResumePaused)))
            {
                SetPausedForPublishUnavailableLocked(true);
                needsRecovery = _state == ConsumerState.Started
                    && !_transport.IsFaulted
                    && _channel is not null;
                trigger = "publish-connection-unavailable";
            }
            else
            {
                var wasPaused = false;
                if (!Endpoint.Temporary)
                {
                    wasPaused = _pausedForPublishUnavailable;
                    SetPausedForPublishUnavailableLocked(false);
                }

                // ADR-035 N1: recreate consumer IChannel + ChannelAckBatcher after any connection recovery
                // (including non-temporary endpoints whose AutorecoveringChannel stayed open in permanent individual-ack mode).
                needsRecovery = _state == ConsumerState.Started
                    && !_transport.IsFaulted
                    && (wasPaused || _attachedAtEpoch < currentConnectionEpoch || _channel is null || !_channel.IsOpen);
                logResumed = wasPaused && needsRecovery;
                trigger = wasPaused
                    ? "publish-connection-available-after-recovery"
                    : "connection-recovered-recreate-channel";
            }
        }

        if (logResumed)
        {
            RabbitMqTransportLog.DurableConsumerResumedAfterPublishAvailable(_logger, _transport.TransportName, Endpoint.Name);
        }

        if (needsRecovery)
        {
            TriggerRecovery(trigger);
        }
    }

    internal bool OnPublishConnectionUnavailable(string reason)
    {
        if (Endpoint.Temporary)
        {
            return false;
        }

        lock (_gate)
        {
            if (_state != ConsumerState.Started || _transport.IsFaulted)
            {
                return false;
            }

            if (!_pausedForPublishUnavailable && _transport.IsPublishConnectionOperational)
            {
                return false;
            }

            SetPausedForPublishUnavailableLocked(true);
            if (_recovering)
            {
                _recoveryPending = true;
                return true;
            }

            _recovering = true;
            _recoveryPending = false;
            RabbitMqTransportLog.DurableConsumerPausedForPublishUnavailable(_logger, _transport.TransportName, Endpoint.Name);
            _recoveryTask = Task.Run(RecoverConsumerLoopAsync, CancellationToken.None);
            return true;
        }
    }

    internal void OnPublishConnectionAvailable()
    {
        if (Endpoint.Temporary)
        {
            return;
        }

        lock (_gate)
        {
            if (_state != ConsumerState.Started || _transport.IsFaulted || !_transport.IsPublishConnectionOperational)
            {
                return;
            }

            var wasPaused = _pausedForPublishUnavailable;
            SetPausedForPublishUnavailableLocked(false);

            if (!wasPaused && _channel is { IsOpen: true } && !string.IsNullOrEmpty(_consumerTag))
            {
                return;
            }

            if (!wasPaused && !_recovering)
            {
                return;
            }

            if (_recovering)
            {
                if (wasPaused)
                {
                    RabbitMqTransportLog.DurableConsumerResumedAfterPublishAvailable(_logger, _transport.TransportName, Endpoint.Name);
                }

                _recoveryPending = true;
                return;
            }

            _recovering = true;
            _recoveryPending = false;
            RabbitMqTransportLog.DurableConsumerResumedAfterPublishAvailable(_logger, _transport.TransportName, Endpoint.Name);
            _recoveryTask = Task.Run(RecoverConsumerLoopAsync, CancellationToken.None);
        }
    }

    private bool IsPausedForPublishUnavailable
    {
        get
        {
            lock (_gate)
            {
                return _pausedForPublishUnavailable;
            }
        }
    }

    public async Task Stop(CancellationToken cancellationToken = default)
    {
        Task? recoveryTask;
        Task? drainTask = null;
        var alreadyStoppedWithInFlight = false;

        lock (_gate)
        {
            if (_state == ConsumerState.Disposed)
            {
                return;
            }

            if (_state == ConsumerState.Created)
            {
                _state = ConsumerState.Stopped;
                return;
            }

            if (_state == ConsumerState.Stopped)
            {
                if (_inFlightCount == 0)
                {
                    return;
                }

                alreadyStoppedWithInFlight = true;
                recoveryTask = _recoveryTask;
                if (_drainedTcs is null || _drainedTcs.Task.IsCompleted)
                {
                    _drainedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                }

                drainTask = _drainedTcs.Task;
            }
            else
            {
                _state = ConsumerState.Stopping;
                SyncPausedReportLocked();
                recoveryTask = _recoveryTask;

                if (_inFlightCount > 0)
                {
                    if (_drainedTcs is null || _drainedTcs.Task.IsCompleted)
                    {
                        _drainedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    }

                    drainTask = _drainedTcs.Task;
                }
            }
        }

        CancelRecovery();

        // Cancel server subscription first (always, with its own timeout) so RabbitMQ stops dispatching new deliveries
        // before any in-flight handler is abandoned and requeued.
        await CancelBrokerSubscriptionAsync().ConfigureAwait(false);

        if (alreadyStoppedWithInFlight)
        {
            CancelInFlight();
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

            SyncPausedReportLocked();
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

            shouldTearDown = _state is ConsumerState.Started or ConsumerState.Stopping
                || (_state == ConsumerState.Stopped && _inFlightCount > 0);
            _state = ConsumerState.Disposed;
            SyncPausedReportLocked();
            recoveryTask = _recoveryTask;

            if (_inFlightCount > 0)
            {
                if (_drainedTcs is null || _drainedTcs.Task.IsCompleted)
                {
                    _drainedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                }

                drainTask = _drainedTcs.Task;
            }
        }

        CancelRecovery();

        if (shouldTearDown)
        {
            // Stop broker dispatch before abandoning in-flight handlers so their requeued deliveries are not redelivered here.
            await CancelBrokerSubscriptionAsync().ConfigureAwait(false);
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

    /// <summary>
    /// Sends <c>basic.cancel</c> for the current broker subscription (if any) with its own short timeout, independent of any
    /// caller token. Idempotent: the consumer tag is cleared so later calls are no-ops.
    /// </summary>
    internal async Task CancelBrokerSubscriptionAsync()
    {
        IChannel? channel;
        string? consumerTag;
        lock (_gate)
        {
            channel = _channel;
            consumerTag = _consumerTag;
            if (_state is ConsumerState.Started)
            {
                // Only reachable when invoked directly; Stop/Dispose transition state first.
                return;
            }

            _consumerTag = null;
        }

        if (channel is not null && !string.IsNullOrEmpty(consumerTag))
        {
            await CancelBrokerConsumerSafeAsync(channel, consumerTag).ConfigureAwait(false);
        }
    }

    private async Task<bool> AttachConsumerAsync(CancellationToken cancellationToken)
    {
        await _lifecycleGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            lock (_gate)
            {
                if (_state != ConsumerState.Started)
                {
                    return false;
                }

                if (!Endpoint.Temporary && (_pausedForPublishUnavailable || !_transport.IsPublishConnectionOperational))
                {
                    SetPausedForPublishUnavailableLocked(true);
                    return false;
                }

                if (_channel is { IsOpen: true } && !string.IsNullOrEmpty(_consumerTag))
                {
                    return false;
                }
            }

            var connection = _transport.TryGetOpenConsumerConnection()
                ?? throw new TransportUnavailableException("RabbitMQ consumer connection is not currently connected to the broker.");
            var connectEpoch = _transport.ConsumerConnectionEpoch;

            ushort concurrency = (ushort)(Endpoint.ConcurrentMessageLimit ?? 1);
            var prefetchInfo = _transport.ComputeEffectivePrefetchInfo(Endpoint);
            ushort prefetch = prefetchInfo.EffectivePrefetch;

            var options = new CreateChannelOptions(
                publisherConfirmationsEnabled: false,
                publisherConfirmationTrackingEnabled: false,
                consumerDispatchConcurrency: concurrency);

            var channel = await connection.CreateChannelAsync(options, cancellationToken).ConfigureAwait(false);
            AsyncEventingBasicConsumer? basicConsumer = null;
            ChannelAckBatcher? batcher = null;
            string? consumerTag = null;
            try
            {
                if (Endpoint.Temporary)
                {
                    await _transport.RedeclareReplyEndpointAsync(Endpoint, channel, cancellationToken).ConfigureAwait(false);
                }

                await channel.BasicQosAsync(prefetchSize: 0, prefetchCount: prefetch, global: false, cancellationToken).ConfigureAwait(false);

                basicConsumer = new AsyncEventingBasicConsumer(channel);
                basicConsumer.ReceivedAsync += OnMessageReceivedAsync;
                basicConsumer.UnregisteredAsync += OnConsumerUnregisteredAsync;
                channel.ChannelShutdownAsync += OnChannelShutdownAsync;

                batcher = new ChannelAckBatcher(
                    channel,
                    _channelOpGate,
                    _transport.ConsumerAckBatchSize,
                    _transport.ConsumerAckFlushInterval,
                    prefetch,
                    _logger,
                    _transport.TransportName,
                    Endpoint.Name,
                    multiple => _transport.RecordConsumerAckFrame(multiple));

                // Assign _channel, _basicConsumer, and _ackBatcher BEFORE BasicConsumeAsync so early shutdown/cancel events are observed.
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
                    _ackBatcher = batcher;
                    _consumerTag = null;
                }

                consumerTag = await channel.BasicConsumeAsync(
                    queue: Endpoint.Name,
                    autoAck: false,
                    consumer: basicConsumer,
                    cancellationToken: cancellationToken).ConfigureAwait(false);

                bool keepChannel;
                lock (_gate)
                {
                    keepChannel = _state == ConsumerState.Started
                        && ReferenceEquals(_channel, channel)
                        && (Endpoint.Temporary || (!_pausedForPublishUnavailable && _transport.IsPublishConnectionOperational));
                    if (keepChannel)
                    {
                        _consumerTag = consumerTag;
                        _attachedAtEpoch = connectEpoch;
                        SetAttached(true);
                    }
                    else if (ReferenceEquals(_channel, channel))
                    {
                        _channel = null;
                        _basicConsumer = null;
                        _ackBatcher = null;
                        _consumerTag = null;
                    }
                }

                if (!keepChannel)
                {
                    basicConsumer.ReceivedAsync -= OnMessageReceivedAsync;
                    basicConsumer.UnregisteredAsync -= OnConsumerUnregisteredAsync;
                    channel.ChannelShutdownAsync -= OnChannelShutdownAsync;
                    await batcher.FlushAndDisposeAsync(ChannelCloseTimeout).ConfigureAwait(false);
                    await CancelBrokerConsumerSafeAsync(channel, consumerTag).ConfigureAwait(false);
                    await CloseChannelSafeAsync(channel).ConfigureAwait(false);
                    return false;
                }
                else
                {
                    if (prefetchInfo.IsBudgetCapped
                        && _logger.IsEnabled(LogLevel.Information)
                        && _transport.TryMarkPrefetchBudgetCapLogged(Endpoint.Name))
                    {
                        RabbitMqTransportLog.ConsumerPrefetchCappedByMemoryBudget(
                            _logger,
                            _transport.TransportName,
                            Endpoint.Name,
                            prefetchInfo.DesiredPrefetch,
                            prefetchInfo.EffectivePrefetch,
                            prefetchInfo.BudgetBytes!.Value,
                            prefetchInfo.MaxMessageSizeBytes);
                    }

                    if (_logger.IsEnabled(LogLevel.Debug))
                    {
                        RabbitMqTransportLog.ConsumerEffectivePrefetch(
                            _logger,
                            _transport.TransportName,
                            Endpoint.Name,
                            prefetchInfo.EffectivePrefetch,
                            prefetchInfo.Source);
                    }

                    if (Endpoint.Temporary) _transport.TestHooks?.OnReplyConsumerAttached?.Invoke();
                    if (_transport.TestHooks?.AfterBasicConsume is { } afterBasicConsume)
                        await afterBasicConsume(Endpoint.Name).ConfigureAwait(false);
                    return true;
                }

            CloseEarly:
                if (batcher is not null)
                {
                    await batcher.FlushAndDisposeAsync(ChannelCloseTimeout).ConfigureAwait(false);
                }

                await CloseChannelSafeAsync(channel).ConfigureAwait(false);
                return false;
            }
            catch
            {
                SetAttached(false);
                lock (_gate)
                {
                    if (ReferenceEquals(_channel, channel))
                    {
                        _channel = null;
                        _basicConsumer = null;
                        _ackBatcher = null;
                        _consumerTag = null;
                    }
                }

                if (basicConsumer is not null)
                {
                    basicConsumer.ReceivedAsync -= OnMessageReceivedAsync;
                    basicConsumer.UnregisteredAsync -= OnConsumerUnregisteredAsync;
                }

                if (batcher is not null)
                {
                    await batcher.FlushAndDisposeAsync(ChannelCloseTimeout).ConfigureAwait(false);
                }

                if (!string.IsNullOrEmpty(consumerTag))
                {
                    await CancelBrokerConsumerSafeAsync(channel, consumerTag).ConfigureAwait(false);
                }

                channel.ChannelShutdownAsync -= OnChannelShutdownAsync;
                await CloseChannelSafeAsync(channel).ConfigureAwait(false);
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

        // Atomically check current channel, consumer state, and increment _inFlightCount under the same lock (B1/C1).
        bool accepted;
        ChannelAckBatcher? batcher;
        var deliveryGen = 0;
        lock (_gate)
        {
            var isCurrentChannel = ReferenceEquals(_channel, channel);
            batcher = isCurrentChannel ? _ackBatcher : null;
            if (isCurrentChannel
                && batcher is not null
                && _state == ConsumerState.Started
                && !_pausedForPublishUnavailable
                && !_inFlightToken.IsCancellationRequested)
            {
                _inFlightCount++;
                accepted = true;
                deliveryGen = batcher.BeginDelivery(ea.DeliveryTag);
            }
            else
            {
                accepted = false;
            }
        }

        if (!accepted)
        {
            batcher?.MarkLeftUnacked(ea.DeliveryTag, generation: null);
            // Do NOT nack: while the broker subscription may still be alive a nack(requeue) would be redelivered straight back
            // (hot loop, burning quorum delivery-limit). Leave the delivery unacked; the broker grants no credit beyond prefetch,
            // and closing the channel at the end of Stop/Dispose requeues it exactly once (+1 delivery count).
            LogMessageAbandoned(ea.BasicProperties.MessageId, ea.BasicProperties.Type);

            return;
        }

        var settled = false;
        try
        {
            // Check payload size BEFORE copying body bytes into memory (tech-design-p4-p5 §6.3 S4-N5/N6).
            if (ea.Body.Length > _transport.MaxMessageBytes)
            {
                // Never copy the oversized payload. basic.reject(requeue: false) lets the broker DLX move the ORIGINAL message
                // intact to the dead-letter queue (reason available via x-death), so the payload is never lost.
                if (_logger.IsEnabled(LogLevel.Warning))
                {
                    RabbitMqTransportLog.OversizedMessageRejected(
                        _logger,
                        _transport.TransportName,
                        Endpoint.Name,
                        RabbitMqTransportLog.SanitizeForLog(ea.BasicProperties.MessageId),
                        ea.Body.Length,
                        _transport.MaxMessageBytes);
                }

                var rejected = (batcher is null || batcher.IsGenerationActive(deliveryGen))
                    && await BasicRejectSafeAsync(channel, batcher, deliveryGen, ea.DeliveryTag, requeue: false).ConfigureAwait(false);
                if (rejected)
                {
                    batcher?.MarkSettledNonAck(ea.DeliveryTag, deliveryGen);
                }
                else
                {
                    batcher?.MarkLeftUnacked(ea.DeliveryTag, deliveryGen);
                }

                settled = true;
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
                if (!Endpoint.Temporary && OnPublishConnectionUnavailable("in-flight-publish-unavailable"))
                {
                    batcher?.MarkLeftUnacked(ea.DeliveryTag, deliveryGen);
                    settled = true;
                    return;
                }

                await DeadLetterAndAckAsync(channel, batcher, deliveryGen, ea, bodyCopy, "rejected", ex.GetType().FullName).ConfigureAwait(false);
                settled = true;
                return;
            }

            if (_inFlightToken.IsCancellationRequested)
            {
                batcher?.MarkLeftUnacked(ea.DeliveryTag, deliveryGen);
                settled = true;
                LogMessageAbandoned(transportMessage.Envelope.MessageId, transportMessage.Envelope.MessageType);
                return;
            }

            // Phase 1: Execute handler (faults dead-letter; SimulatedCrash / stop cancellation requeue).
            var handlerSucceeded = false;
            try
            {
                _transport.TestHooks?.BeforeHandlerInvoke?.Invoke(transportMessage);
                await _handler(transportMessage, _inFlightToken).ConfigureAwait(false);
                handlerSucceeded = true;
            }
            catch (SimulatedCrashException)
            {
                // Test-only seam (§6.5): neither ack nor dead-letter; requeue so broker redelivers (skip if channel generation already ended).
                var nacked = (batcher is null || batcher.IsGenerationActive(deliveryGen))
                    && await BasicNackSafeAsync(channel, batcher, deliveryGen, ea.DeliveryTag, requeue: true).ConfigureAwait(false);
                if (nacked)
                {
                    batcher?.MarkSettledNonAck(ea.DeliveryTag, deliveryGen);
                }
                else
                {
                    batcher?.MarkLeftUnacked(ea.DeliveryTag, deliveryGen);
                }

                settled = true;
            }
            catch (OperationCanceledException) when (_inFlightToken.IsCancellationRequested)
            {
                LogMessageAbandoned(transportMessage.Envelope.MessageId, transportMessage.Envelope.MessageType);

                var nacked = (batcher is null || batcher.IsGenerationActive(deliveryGen))
                    && await BasicNackSafeAsync(channel, batcher, deliveryGen, ea.DeliveryTag, requeue: true).ConfigureAwait(false);
                if (nacked)
                {
                    batcher?.MarkSettledNonAck(ea.DeliveryTag, deliveryGen);
                }
                else
                {
                    batcher?.MarkLeftUnacked(ea.DeliveryTag, deliveryGen);
                }

                settled = true;
            }
            catch (Exception ex)
            {
                if (!Endpoint.Temporary && OnPublishConnectionUnavailable("in-flight-publish-unavailable"))
                {
                    batcher?.MarkLeftUnacked(ea.DeliveryTag, deliveryGen);
                    settled = true;
                    LogMessageAbandoned(transportMessage.Envelope.MessageId, transportMessage.Envelope.MessageType);
                }
                else if (!Endpoint.Temporary && _transport.IsOriginatingTransientPublishFailure(ex) && _transport.WasPublishUnavailableRecently())
                {
                    var nacked = (batcher is null || batcher.IsGenerationActive(deliveryGen))
                        && await BasicNackSafeAsync(channel, batcher, deliveryGen, ea.DeliveryTag, requeue: true).ConfigureAwait(false);
                    if (nacked)
                    {
                        batcher?.MarkSettledNonAck(ea.DeliveryTag, deliveryGen);
                    }
                    else
                    {
                        batcher?.MarkLeftUnacked(ea.DeliveryTag, deliveryGen);
                    }

                    settled = true;
                }
                else
                {
                    var dlqReason = ex is MessageRejectedException ? "rejected" : "consumer-faulted";
                    await DeadLetterAndAckAsync(
                        channel, batcher, deliveryGen, ea, bodyCopy, dlqReason, ex.GetType().FullName,
                        transportMessage.Envelope.MessageId, transportMessage.Envelope.MessageType).ConfigureAwait(false);
                    settled = true;
                }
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

                    batcher!.RecordAck(ea.DeliveryTag, deliveryGen, transportMessage.Envelope.MessageId);

                    settled = true;
                }
                catch (SimulatedCrashException)
                {
                    var nacked = (batcher is null || batcher.IsGenerationActive(deliveryGen))
                        && await BasicNackSafeAsync(channel, batcher, deliveryGen, ea.DeliveryTag, requeue: true).ConfigureAwait(false);
                    if (nacked)
                    {
                        batcher?.MarkSettledNonAck(ea.DeliveryTag, deliveryGen);
                    }
                    else
                    {
                        batcher?.MarkLeftUnacked(ea.DeliveryTag, deliveryGen);
                    }

                    settled = true;
                }
                catch (Exception ackEx)
                {
                    batcher?.MarkLeftUnacked(ea.DeliveryTag, deliveryGen);
                    settled = true;
                    if (_logger.IsEnabled(LogLevel.Warning))
                    {
                        var safeMessageId = RabbitMqTransportLog.SanitizeForLog(transportMessage.Envelope.MessageId);
                        RabbitMqTransportLog.MessageAckFailed(
                            _logger,
                            _transport.TransportName,
                            Endpoint.Name,
                            safeMessageId,
                            ackEx.GetType().FullName ?? ackEx.GetType().Name);
                    }
                }
            }
        }
        finally
        {
            if (!settled)
            {
                batcher?.MarkLeftUnacked(ea.DeliveryTag, deliveryGen);
            }

            lock (_gate)
            {
                _inFlightCount--;
                if (_inFlightCount == 0)
                {
                    _drainedTcs?.TrySetResult();
                    _drainedTcs = null;
                }
            }
        }
    }

    private async Task DeadLetterAndAckAsync(
        IChannel channel,
        ChannelAckBatcher? batcher,
        int deliveryGen,
        BasicDeliverEventArgs ea,
        ReadOnlyMemory<byte> body,
        string reason,
        string? exceptionType,
        string? messageId = null,
        string? messageType = null)
    {
        if (batcher is not null && !batcher.IsGenerationActive(deliveryGen))
        {
            // Channel already shut down or detached; broker will redeliver so never touch a stale tag.
            batcher.MarkLeftUnacked(ea.DeliveryTag, deliveryGen);
            return;
        }

        if (!Endpoint.Temporary && OnPublishConnectionUnavailable("dlq-publish-unavailable"))
        {
            batcher?.MarkLeftUnacked(ea.DeliveryTag, deliveryGen);
            return;
        }

        if (_logger.IsEnabled(LogLevel.Warning))
        {
            var safeMessageId = RabbitMqTransportLog.SanitizeForLog(messageId ?? ea.BasicProperties.MessageId);
            var safeMessageType = RabbitMqTransportLog.SanitizeForLog(messageType ?? ea.BasicProperties.Type);
            RabbitMqTransportLog.MessageDeadLettered(
                _logger,
                _transport.TransportName,
                Endpoint.Name,
                safeMessageId,
                safeMessageType,
                reason,
                exceptionType);
        }

        if (Endpoint.Temporary)
        {
            var settled = (batcher is null || batcher.IsGenerationActive(deliveryGen))
                && await BasicRejectSafeAsync(channel, batcher, deliveryGen, ea.DeliveryTag, requeue: false).ConfigureAwait(false);
            if (settled)
            {
                batcher?.MarkSettledNonAck(ea.DeliveryTag, deliveryGen);
            }
            else
            {
                batcher?.MarkLeftUnacked(ea.DeliveryTag, deliveryGen);
            }

            return;
        }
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

            // Confirmed DLQ publish runs on the transport's publish/DLQ connection; only ack consumer delivery afterwards (at-least-once).
            await _transport.PublishDeadLetterAsync(Endpoint.Name, dlqProps, body, CancellationToken.None).ConfigureAwait(false);
            var acked = (batcher is null || batcher.IsGenerationActive(deliveryGen))
                && await BasicAckSafeAsync(channel, batcher, deliveryGen, ea.DeliveryTag).ConfigureAwait(false);
            if (acked)
            {
                batcher?.MarkSettledNonAck(ea.DeliveryTag, deliveryGen);
            }
            else
            {
                batcher?.MarkLeftUnacked(ea.DeliveryTag, deliveryGen);
            }
        }
        catch (Exception dlqEx)
        {
            if (!Endpoint.Temporary && OnPublishConnectionUnavailable("dlq-publish-unavailable"))
            {
                batcher?.MarkLeftUnacked(ea.DeliveryTag, deliveryGen);
                return;
            }

            // Republish to DLQ failed: fall back to BasicReject(requeue: false) so broker DLX dead-letters atomically without hot-loop.
            RabbitMqTransportLog.DeadLetterRepublishFailed(_logger, _transport.TransportName, Endpoint.Name, dlqEx.GetType().FullName);
            var rejected = (batcher is null || batcher.IsGenerationActive(deliveryGen))
                && await BasicRejectSafeAsync(channel, batcher, deliveryGen, ea.DeliveryTag, requeue: false).ConfigureAwait(false);
            if (rejected)
            {
                batcher?.MarkSettledNonAck(ea.DeliveryTag, deliveryGen);
            }
            else
            {
                batcher?.MarkLeftUnacked(ea.DeliveryTag, deliveryGen);
            }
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
            if (shouldRecover)
            {
                _consumerTag = null;
            }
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

        if (Endpoint.Temporary)
        {
            SetAttached(false);
        }

        bool isCurrent;
        bool shouldRecover;
        ChannelAckBatcher? batcher;
        lock (_gate)
        {
            isCurrent = ReferenceEquals(sender, _channel);
            batcher = isCurrent ? _ackBatcher : null;
            shouldRecover = _state == ConsumerState.Started
                && !_transport.IsFaulted
                && isCurrent;
        }

        if (isCurrent)
        {
            _transport.RecordConsumerUnexpectedShutdown();
        }

        batcher?.OnChannelShutdown();

        // If connection itself dropped while AutomaticRecovery is enabled, RabbitMQ.Client auto-recovers
        // connection and OnConnectionRecovered() recreates a fresh IChannel + ChannelAckBatcher (ADR-035 N1).
        // If AutomaticRecovery is disabled and transport is Faulted, do not start consumer recovery.
        if (shouldRecover && _transport.TryGetOpenConsumerConnection() is not null)
        {
            TriggerRecovery($"channel-shutdown:{e.ReplyCode}");
        }

        return Task.CompletedTask;
    }

    internal void TriggerRecovery(string trigger)
    {
        SetAttached(false);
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
        var terminalExit = false;
        try
        {
            while (true)
            {
                var attempt = 0;
                var delay = InitialRecoveryDelay;

                if (IsPausedForPublishUnavailable)
                {
                    await CancelBrokerSubscriptionForPauseAsync().ConfigureAwait(false);
                    await WaitForInFlightDrainForPauseAsync().ConfigureAwait(false);
                }

                await DetachAndCloseChannelAsync(CancellationToken.None).ConfigureAwait(false);
                _transport.InvalidateEndpointTopologyCache(Endpoint.Name);

                var recheckLoop = false;
                lock (_gate)
                {
                    if (_state != ConsumerState.Started || _transport.IsFaulted || _recoveryToken.IsCancellationRequested)
                    {
                        terminalExit = true;
                        return;
                    }

                    if (!Endpoint.Temporary && (_pausedForPublishUnavailable || !_transport.IsPublishConnectionOperational))
                    {
                        SetPausedForPublishUnavailableLocked(true);
                        if (_recoveryPending)
                        {
                            _recoveryPending = false;
                            recheckLoop = true;
                        }
                        else
                        {
                            return;
                        }
                    }
                }

                if (recheckLoop)
                {
                    continue;
                }

                var recovered = false;
                while (!_recoveryToken.IsCancellationRequested)
                {
                    lock (_gate)
                    {
                        if (_state != ConsumerState.Started || _transport.IsFaulted)
                        {
                            terminalExit = true;
                            return;
                        }

                        if (!Endpoint.Temporary && (_pausedForPublishUnavailable || !_transport.IsPublishConnectionOperational))
                        {
                            SetPausedForPublishUnavailableLocked(true);
                            break;
                        }

                        _recoveryPending = false;
                    }

                    attempt++;
                    try
                    {
                        if (_transport.TryGetOpenConsumerConnection() is null)
                        {
                            throw new TransportUnavailableException("Broker consumer connection is not currently open.");
                        }

                        if (!Endpoint.Temporary && !_transport.IsPublishConnectionOperational)
                        {
                            break;
                        }

                        if (!Endpoint.Temporary)
                        {
                            await _transport.EnsureEndpointProvisionedOnBrokerAsync(Endpoint, _recoveryToken).ConfigureAwait(false);
                        }
                        if (await AttachConsumerAsync(_recoveryToken).ConfigureAwait(false))
                        {
                            _transport.RecordConsumerRecovery();
                            RabbitMqTransportLog.ConsumerRecovered(_logger, _transport.TransportName, Endpoint.Name);
                        }
                        recovered = true;
                        break;
                    }
                    catch (MessagingConfigurationException)
                    {
                        terminalExit = true;
                        RabbitMqTransportLog.EndpointConfigurationError(_logger, _transport.TransportName, Endpoint.Name);
                        return;
                    }
                    catch (OperationCanceledException) when (_recoveryToken.IsCancellationRequested)
                    {
                        terminalExit = true;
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
                            terminalExit = true;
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
                        return;
                    }
                }
            }
        }
        finally
        {
            lock (_gate)
            {
                if (!terminalExit
                    && _recoveryPending
                    && _state == ConsumerState.Started
                    && !_transport.IsFaulted
                    && !_recoveryToken.IsCancellationRequested)
                {
                    _recoveryPending = false;
                    _recoveryTask = Task.Run(RecoverConsumerLoopAsync, CancellationToken.None);
                }
                else
                {
                    _recovering = false;
                    _recoveryPending = false;
                }
            }
        }
    }

    private async Task CancelBrokerSubscriptionForPauseAsync()
    {
        IChannel? channel;
        string? consumerTag;
        lock (_gate)
        {
            if (_state != ConsumerState.Started)
            {
                return;
            }

            channel = _channel;
            consumerTag = _consumerTag;
            _consumerTag = null;
        }

        if (channel is not null && !string.IsNullOrEmpty(consumerTag))
        {
            await CancelBrokerConsumerSafeAsync(channel, consumerTag).ConfigureAwait(false);
        }
    }

    private async Task WaitForInFlightDrainForPauseAsync() =>
        await WaitForInFlightDrainWhileStartedAsync(CancellationToken.None).ConfigureAwait(false);

    private async Task WaitForInFlightDrainWhileStartedAsync(CancellationToken cancellationToken)
    {
        Task? drainTask;
        lock (_gate)
        {
            if (_state != ConsumerState.Started || _inFlightCount <= 0)
            {
                return;
            }

            if (_drainedTcs is null || _drainedTcs.Task.IsCompleted)
            {
                _drainedTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            }

            drainTask = _drainedTcs.Task;
        }

        if (!drainTask.IsCompleted)
        {
            using var timeoutCts = cancellationToken.CanBeCanceled
                ? CancellationTokenSource.CreateLinkedTokenSource(_recoveryToken, cancellationToken)
                : CancellationTokenSource.CreateLinkedTokenSource(_recoveryToken);
            timeoutCts.CancelAfter(ChannelCloseTimeout);
            try
            {
                await drainTask.WaitAsync(timeoutCts.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }
        }
    }

    private async Task<bool> BasicAckSafeAsync(IChannel channel, ChannelAckBatcher? batcher, int deliveryGen, ulong deliveryTag)
    {
        if (!channel.IsOpen)
        {
            return false;
        }

        try
        {
            await _channelOpGate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (ObjectDisposedException)
        {
            return false;
        }

        try
        {
            if (batcher is not null && !batcher.IsGenerationActive(deliveryGen))
            {
                return false;
            }

            if (channel.IsOpen)
            {
                await channel.BasicAckAsync(deliveryTag, multiple: false, CancellationToken.None).ConfigureAwait(false);
                return true;
            }

            return false;
        }
        catch (AlreadyClosedException)
        {
            return false;
        }
        catch (ObjectDisposedException)
        {
            return false;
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

    private async Task<bool> BasicNackSafeAsync(IChannel channel, ChannelAckBatcher? batcher, int deliveryGen, ulong deliveryTag, bool requeue)
    {
        if (!channel.IsOpen)
        {
            return false;
        }

        try
        {
            await _channelOpGate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (ObjectDisposedException)
        {
            return false;
        }

        try
        {
            if (batcher is not null && !batcher.IsGenerationActive(deliveryGen))
            {
                return false;
            }

            if (channel.IsOpen)
            {
                await channel.BasicNackAsync(deliveryTag, multiple: false, requeue: requeue, CancellationToken.None).ConfigureAwait(false);
                return true;
            }

            return false;
        }
        catch (AlreadyClosedException)
        {
            return false;
        }
        catch (ObjectDisposedException)
        {
            return false;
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

    private async Task<bool> BasicRejectSafeAsync(IChannel channel, ChannelAckBatcher? batcher, int deliveryGen, ulong deliveryTag, bool requeue)
    {
        if (!channel.IsOpen)
        {
            return false;
        }

        try
        {
            await _channelOpGate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (ObjectDisposedException)
        {
            return false;
        }

        try
        {
            if (batcher is not null && !batcher.IsGenerationActive(deliveryGen))
            {
                return false;
            }

            if (channel.IsOpen)
            {
                await channel.BasicRejectAsync(deliveryTag, requeue: requeue, CancellationToken.None).ConfigureAwait(false);
                return true;
            }

            return false;
        }
        catch (AlreadyClosedException)
        {
            return false;
        }
        catch (ObjectDisposedException)
        {
            return false;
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

        using var timeoutCts = new CancellationTokenSource(BrokerCancelTimeout);
        var cancellationToken = timeoutCts.Token;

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
                // RabbitMQ.Client 7.x sends basic.cancel immediately, then may wait for the consumer work queue to drain
                // before completing BasicCancelAsync (ignoring the token if all dispatch slots are blocked). Run off the
                // caller stack and bound the wait with WaitAsync so Stop(cancelled) cannot hang on a non-cooperative handler.
                var cancelTask = Task.Run(() => BasicCancelCoreAsync(channel, consumerTag), CancellationToken.None);
                try
                {
                    await cancelTask.WaitAsync(BrokerCancelTimeout, CancellationToken.None).ConfigureAwait(false);
                }
                catch (TimeoutException)
                {
                }
            }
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

    private static async Task BasicCancelCoreAsync(IChannel channel, string consumerTag)
    {
        try
        {
            using var timeoutCts = new CancellationTokenSource(BrokerCancelTimeout);
            await channel.BasicCancelAsync(consumerTag, noWait: false, timeoutCts.Token).ConfigureAwait(false);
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
    }

    private async Task DetachAndCloseChannelAsync(CancellationToken cancellationToken)
    {
        SetAttached(false);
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
            ChannelAckBatcher? batcher;
            string? consumerTag;

            lock (_gate)
            {
                channel = _channel;
                consumer = _basicConsumer;
                batcher = _ackBatcher;
                consumerTag = _consumerTag;
                _channel = null;
                _basicConsumer = null;
                _ackBatcher = null;
                _consumerTag = null;
            }

            if (channel is not null && !string.IsNullOrEmpty(consumerTag))
            {
                await CancelBrokerConsumerSafeAsync(channel, consumerTag).ConfigureAwait(false);
            }

            if (consumer is not null)
            {
                consumer.ReceivedAsync -= OnMessageReceivedAsync;
                consumer.UnregisteredAsync -= OnConsumerUnregisteredAsync;
            }

            // Wait for any already-dispatched handlers on this still-open channel before stopping/flushing
            // _ackBatcher (an OnPublishConnectionAvailable race during pause recovery would otherwise drop tail acks).
            if (channel is { IsOpen: true } && !cancellationToken.IsCancellationRequested)
            {
                await WaitForInFlightDrainWhileStartedAsync(cancellationToken).ConfigureAwait(false);
            }

            if (batcher is not null)
            {
                await batcher.FlushAndDisposeAsync(ChannelCloseTimeout).ConfigureAwait(false);
            }

            if (channel is not null)
            {
                channel.ChannelShutdownAsync -= OnChannelShutdownAsync;
                await CloseChannelSafeAsync(channel).ConfigureAwait(false);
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

    private static async Task CloseChannelSafeAsync(IChannel channel)
    {
        // channel.close must reach the broker so unacked (abandoned) deliveries are requeued. RabbitMQ.Client waits for the
        // consumer dispatcher (i.e. still-running handlers that ignore cancellation) while closing/disposing, so run off the
        // caller stack and bound the wait with its own timeout instead of the caller's (possibly already cancelled) token.
        // On timeout the self-contained cleanup keeps running in the background and completes once the handler returns.
        var closeTask = Task.Run(() => CloseAndDisposeChannelCoreAsync(channel), CancellationToken.None);
        try
        {
            await closeTask.WaitAsync(ChannelCloseTimeout, CancellationToken.None).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
        }
    }

    private static async Task CloseAndDisposeChannelCoreAsync(IChannel channel)
    {
        try
        {
            if (channel.IsOpen)
            {
                using var timeoutCts = new CancellationTokenSource(ChannelCloseTimeout);
                await channel.CloseAsync(timeoutCts.Token).ConfigureAwait(false);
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

    private void LogMessageAbandoned(string? messageId, string? messageType)
    {
        if (!_logger.IsEnabled(LogLevel.Information))
        {
            return;
        }

        var abandonedId = RabbitMqTransportLog.SanitizeForLog(messageId);
        var abandonedType = RabbitMqTransportLog.SanitizeForLog(messageType);
        RabbitMqTransportLog.MessageAbandoned(_logger, _transport.TransportName, Endpoint.Name, abandonedId, abandonedType);
    }
}
