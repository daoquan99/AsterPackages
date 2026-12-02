using System.Collections.Concurrent;
using Confluent.Kafka;
using Microsoft.Extensions.Logging;

namespace Aster.Messaging.Transport.Kafka;

internal enum PartitionWorkerState
{
    Idle = 0,
    Processing = 1,
    Paused = 2,
    Blocked = 3,
}

/// <summary>
/// Per-partition sequential execution state machine (tech-design-p6-p9 §3.5, §R1.5 B6/NIT11/Q2.3, §R2 N2, ADR-032).
/// Guarantees strict FIFO processing within one partition, bounded per-partition prefetch queue with high/low-water
/// pause/resume hysteresis + 1 in-flight slot, epoch-guarded <c>StoreOffset</c>, and pause/backoff isolation on
/// dead-letter produce failures.
/// </summary>
internal sealed class PartitionWorker : IDisposable
{
    private static readonly TimeSpan InitialDlqBackoff = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan MaxTransientDlqBackoff = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan MaxBlockedDlqBackoff = TimeSpan.FromMinutes(5);

    private readonly TopicPartition _topicPartition;
    private readonly string _transportName;
    private readonly string _endpointName;
    private readonly TransportMessageHandler _handler;
    private readonly Func<IKafkaProducerPort> _producerProvider;
    private readonly IKafkaAdminPort _admin;
    private readonly SemaphoreSlim _concurrencyGate;
    private readonly bool _createTopics;
    private readonly int _defaultPartitions;
    private readonly short _replicationFactor;
    private readonly int _maxMessageBytes;
    private readonly TimeProvider _timeProvider;
    private readonly ILogger _logger;
    private readonly Action<TopicPartition> _pauseAction;
    private readonly Action<TopicPartition> _resumeAction;
    private readonly Action<TopicPartitionOffset> _seekAction;
    private readonly Action<TopicPartitionOffset, Action?>? _seekWithCompletion;
    private readonly Action<Error>? _recordClientError;
    private readonly Action<long, TopicPartitionOffset> _storeOffsetAction;
    private readonly Action<bool> _blockedChanged;
    private readonly KafkaTestHooks? _testHooks;
    private readonly CancellationToken _transportStopToken;
    private readonly string? _consumerGroup;

    private readonly object _gate = new();
    private readonly object _applyGate = new();
    private readonly ConcurrentDictionary<long, int> _localCrashDeliveryCounts = new();
    private readonly CancellationTokenSource _dlqSleepCts = new();
    private readonly Queue<ConsumeResult<byte[]?, byte[]>> _queue = new();
    private readonly int _queueCapacity;
    private readonly int _highWater;
    private readonly int _lowWater;

    private PartitionWorkerState _state = PartitionWorkerState.Idle;
    private long _epoch;
    private long _activeLoopId;
    private long _seekSequence;
    private long? _pendingSeekSequence;
    private long? _nextExpectedOffset;
    private bool _assigned;
    private bool _revoking;
    private bool _stopRequested;
    private bool _pausedForQueue;
    private bool _pausedForDlq;
    private bool _isBlocked;
    private bool _appliedPaused;
    private bool _reconciling;
    private bool _reconcileNeeded;
    private bool _blockedSeekIssued;
    private bool _overflowSeekIssued;

    private ConsumeResult<byte[]?, byte[]>? _inFlightItem;
    private Task? _inFlightTask;
    private CancellationTokenSource? _itemCts;

    public PartitionWorker(
        TopicPartition topicPartition,
        string transportName,
        string endpointName,
        TransportMessageHandler handler,
        Func<IKafkaProducerPort> producerProvider,
        IKafkaAdminPort admin,
        SemaphoreSlim concurrencyGate,
        bool createTopics,
        TimeProvider timeProvider,
        ILogger logger,
        Action<TopicPartition> pauseAction,
        Action<TopicPartition> resumeAction,
        Action<TopicPartitionOffset> seekAction,
        Action<long, TopicPartitionOffset> storeOffsetAction,
        Action<bool> blockedChanged,
        KafkaTestHooks? testHooks = null,
        string? consumerGroup = null,
        int defaultPartitions = 3,
        short replicationFactor = -1,
        int maxMessageBytes = 4_521_984,
        int queueCapacity = KafkaValidation.DefaultPartitionQueueCapacity,
        Action<TopicPartitionOffset, Action?>? seekWithCompletion = null,
        Action<Error>? recordClientError = null,
        CancellationToken transportStopToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(queueCapacity, KafkaValidation.MinPartitionQueueCapacity);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(queueCapacity, KafkaValidation.MaxPartitionQueueCapacity);

        _topicPartition = topicPartition;
        _transportName = transportName;
        _endpointName = endpointName;
        _handler = handler;
        _producerProvider = producerProvider ?? throw new ArgumentNullException(nameof(producerProvider));
        _admin = admin;
        _concurrencyGate = concurrencyGate;
        _createTopics = createTopics;
        _timeProvider = timeProvider;
        _logger = logger;
        _pauseAction = pauseAction;
        _resumeAction = resumeAction;
        _seekAction = seekAction;
        _seekWithCompletion = seekWithCompletion;
        _recordClientError = recordClientError;
        _storeOffsetAction = storeOffsetAction;
        _blockedChanged = blockedChanged;
        _testHooks = testHooks;
        _transportStopToken = transportStopToken;
        _consumerGroup = consumerGroup;
        _defaultPartitions = defaultPartitions;
        _replicationFactor = replicationFactor;
        _maxMessageBytes = maxMessageBytes;
        _queueCapacity = queueCapacity;
        _highWater = queueCapacity;
        _lowWater = queueCapacity / 2;
    }

    public TopicPartition TopicPartition => _topicPartition;

    public PartitionWorkerState State
    {
        get
        {
            lock (_gate)
            {
                return _state;
            }
        }
    }

    public long Epoch
    {
        get
        {
            lock (_gate)
            {
                return _epoch;
            }
        }
    }

    public bool IsBlocked
    {
        get
        {
            lock (_gate)
            {
                return _isBlocked;
            }
        }
    }

    internal bool IsPausedForDlq
    {
        get
        {
            lock (_gate)
            {
                return _pausedForDlq;
            }
        }
    }

    public void OnAssigned()
    {
        lock (_gate)
        {
            _epoch++;
            _activeLoopId++;
            _assigned = true;
            _revoking = false;
            _queue.Clear();

            // A handler abandoned by a revoke drain timeout may still be unwinding under the previous epoch; it no longer
            // owns the slot (its StoreOffset/Seek are epoch-guarded), so the new assignment starts from a clean state.
            _inFlightItem = null;
            _inFlightTask = null;
            _nextExpectedOffset = null;
            _pendingSeekSequence = null;
            _blockedSeekIssued = false;
            _overflowSeekIssued = false;
            _pausedForQueue = false;
            _pausedForDlq = false;
            _appliedPaused = false;
            _state = PartitionWorkerState.Idle;
        }

        SetBlocked(false);
    }

    public bool TryAccept(ConsumeResult<byte[]?, byte[]> result)
    {
        ArgumentNullException.ThrowIfNull(result);

        var needReconcile = false;
        var accepted = true;
        var startTask = false;
        long epoch = 0;
        long loopId = 0;

        lock (_gate)
        {
            if (!_assigned || _revoking || _stopRequested)
            {
                return false;
            }

            if (_nextExpectedOffset is { } expectedOffset)
            {
                if (result.Offset.Value < expectedOffset)
                {
                    return false;
                }

                if (_pendingSeekSequence is not null && result.Offset.Value > expectedOffset)
                {
                    return false;
                }
            }

            if (_state == PartitionWorkerState.Blocked)
            {
                // A record fetched before the pause took effect must not be skipped: rewind the fetch position to it so
                // it is re-consumed after the dead-letter block clears (at-least-once, §3.5 / §R2 N2).
                // TryAccept runs synchronously on the poll thread where librdkafka's seek barrier purges older records;
                // _blockedSeekIssued only avoids overwriting the initial rewind offset during the same Blocked episode.
                _pausedForDlq = true;
                if (!_blockedSeekIssued)
                {
                    _blockedSeekIssued = TryInvokeSeek(new TopicPartitionOffset(result.TopicPartition, result.Offset), onExecuted: null);
                }

                needReconcile = true;
                accepted = false;
            }
            else
            {
                epoch = _epoch;
                if (_inFlightItem is null)
                {
                    _inFlightItem = result;
                    loopId = ++_activeLoopId;
                    _state = _pausedForDlq || _pausedForQueue ? PartitionWorkerState.Paused : PartitionWorkerState.Processing;
                    _itemCts?.Dispose();
                    _itemCts = CancellationTokenSource.CreateLinkedTokenSource(_transportStopToken);
                    startTask = true;
                }
                else if (_queue.Count < _queueCapacity)
                {
                    _queue.Enqueue(result);
                    if (_queue.Count >= _highWater && !_pausedForQueue)
                    {
                        _pausedForQueue = true;
                        _state = PartitionWorkerState.Paused;
                        needReconcile = true;
                    }
                }
                else
                {
                    // Safety bound if extra records arrive after Pause was requested: rewind fetch position to the overflow offset.
                    _pausedForQueue = true;
                    _state = PartitionWorkerState.Paused;
                    if (!_overflowSeekIssued)
                    {
                        _overflowSeekIssued = TryInvokeSeek(new TopicPartitionOffset(result.TopicPartition, result.Offset), onExecuted: null);
                    }

                    needReconcile = true;
                    accepted = false;
                }
            }
        }

        if (needReconcile)
        {
            ReconcilePause();
        }

        if (startTask)
        {
            lock (_gate)
            {
                if (_epoch == epoch && _activeLoopId == loopId)
                {
                    _inFlightTask = Task.Run(() => RunWorkerLoopAsync(epoch, loopId), CancellationToken.None);
                }
            }
        }

        return accepted;
    }

    public void BeginStopping()
    {
        lock (_gate)
        {
            _stopRequested = true;
        }

        CancelSafe(_dlqSleepCts);
    }

    public void AbortInFlight()
    {
        CancellationTokenSource? cts;
        lock (_gate)
        {
            _stopRequested = true;
            cts = _itemCts;
        }

        CancelSafe(_dlqSleepCts);
        CancelSafe(cts);
    }

    public void Dispose()
    {
        CancellationTokenSource? itemCts;
        lock (_gate)
        {
            itemCts = _itemCts;
            _itemCts = null;
        }

        try
        {
            itemCts?.Dispose();
        }
        catch
        {
        }

        try
        {
            _dlqSleepCts.Dispose();
        }
        catch
        {
        }
    }

    public async Task WaitForInFlightAsync(TimeSpan timeout)
    {
        Task? task;
        lock (_gate)
        {
            task = _inFlightTask;
        }

        if (task is not null && !task.IsCompleted)
        {
            await task.WaitAsync(timeout).ConfigureAwait(false);
        }
    }

    public async Task<bool> OnRevokedAsync(TimeSpan drainTimeout)
    {
        Task? task;
        CancellationTokenSource? ctsToCancel = null;
        var drainedCleanly = true;

        lock (_gate)
        {
            _revoking = true;
            _queue.Clear();
            _overflowSeekIssued = false;
            _pausedForQueue = false;
            task = _inFlightTask;
            if (_state == PartitionWorkerState.Blocked || _pausedForDlq)
            {
                ctsToCancel = _itemCts;
            }
        }

        if (ctsToCancel is not null)
        {
            CancelSafe(ctsToCancel);
        }

        if (task is not null && !task.IsCompleted)
        {
            using var timeoutCts = new CancellationTokenSource();
            var delayTask = Task.Delay(drainTimeout, _timeProvider, timeoutCts.Token);
            var completed = await Task.WhenAny(task, delayTask).ConfigureAwait(false);
            if (completed == task)
            {
                timeoutCts.Cancel();
                try
                {
                    await task.ConfigureAwait(false);
                }
                catch
                {
                    // Worker handles its own exceptions internally; ignore fault propagation during revoke drain.
                }
            }
            else
            {
                drainedCleanly = false;
                CancellationTokenSource? abortCts;
                lock (_gate)
                {
                    // Advance epoch immediately BEFORE the aborted handler could ever finish so late StoreOffset is ignored (NIT11).
                    _epoch++;
                    _assigned = false;
                    _revoking = false;
                    _pausedForDlq = false;
                    _nextExpectedOffset = null;
                    _pendingSeekSequence = null;
                    _blockedSeekIssued = false;
                    _overflowSeekIssued = false;
                    abortCts = _itemCts;
                    _state = PartitionWorkerState.Idle;
                }

                CancelSafe(abortCts);
                SetBlocked(false);
                return drainedCleanly;
            }
        }

        lock (_gate)
        {
            _epoch++;
            _assigned = false;
            _revoking = false;
            _pausedForDlq = false;
            _nextExpectedOffset = null;
            _pendingSeekSequence = null;
            _blockedSeekIssued = false;
            _overflowSeekIssued = false;
            _state = PartitionWorkerState.Idle;
        }

        SetBlocked(false);
        return drainedCleanly;
    }

    public void OnLost()
    {
        CancellationTokenSource? cts;
        lock (_gate)
        {
            _epoch++;
            _assigned = false;
            _revoking = false;
            _queue.Clear();
            _pausedForQueue = false;
            _pausedForDlq = false;
            _nextExpectedOffset = null;
            _pendingSeekSequence = null;
            _blockedSeekIssued = false;
            _overflowSeekIssued = false;
            _state = PartitionWorkerState.Idle;
            cts = _itemCts;
        }

        CancelSafe(cts);
        SetBlocked(false);
    }

    private async Task RunWorkerLoopAsync(long assignedEpoch, long loopId)
    {
        try
        {
            while (true)
            {
                ConsumeResult<byte[]?, byte[]>? currentItem;
                CancellationToken itemToken;
                lock (_gate)
                {
                    if (!_assigned || _epoch != assignedEpoch)
                    {
                        break;
                    }

                    currentItem = _inFlightItem;
                    if (currentItem is null)
                    {
                        break;
                    }

                    itemToken = _itemCts?.Token ?? _transportStopToken;
                }

                var shouldContinue = await ProcessSingleItemAsync(currentItem, assignedEpoch, itemToken).ConfigureAwait(false);

                var needReconcile = false;
                var exitLoop = false;
                var hasNextItem = false;
                ConsumeResult<byte[]?, byte[]>? abandonedQueuedHead = null;
                lock (_gate)
                {
                    if (_epoch != assignedEpoch)
                    {
                        // Stale loop: a newer assignment owns the slot/queue state; do not touch it.
                        exitLoop = true;
                    }
                    else if (!shouldContinue || !_assigned || _epoch != assignedEpoch || _revoking || _stopRequested || _state == PartitionWorkerState.Blocked)
                    {
                        _inFlightItem = null;
                        if (shouldContinue && _assigned && _epoch == assignedEpoch && !_revoking && _queue.Count > 0)
                        {
                            abandonedQueuedHead = _queue.Peek();
                        }

                        _queue.Clear();
                        _overflowSeekIssued = false;
                        if (_state != PartitionWorkerState.Blocked)
                        {
                            _state = PartitionWorkerState.Idle;
                        }

                        if (_pausedForQueue)
                        {
                            _pausedForQueue = false;
                            needReconcile = true;
                        }

                        exitLoop = true;
                    }
                    else if (_queue.TryDequeue(out var nextItem))
                    {
                        _overflowSeekIssued = false;
                        _inFlightItem = nextItem;
                        hasNextItem = true;
                        if (_pausedForQueue && _queue.Count <= _lowWater)
                        {
                            _pausedForQueue = false;
                            needReconcile = true;
                        }

                        _state = _pausedForQueue || _pausedForDlq ? PartitionWorkerState.Paused : PartitionWorkerState.Processing;
                    }
                    else
                    {
                        _inFlightItem = null;
                        _state = PartitionWorkerState.Idle;
                        if (_pausedForQueue)
                        {
                            _pausedForQueue = false;
                            needReconcile = true;
                        }
                    }
                }

                if (abandonedQueuedHead is not null)
                {
                    TryInvokeSeek(new TopicPartitionOffset(abandonedQueuedHead.TopicPartition, abandonedQueuedHead.Offset), onExecuted: null);
                }

                if (needReconcile)
                {
                    ReconcilePause();
                }

                if (exitLoop || !hasNextItem)
                {
                    break;
                }
            }
        }
        finally
        {
            lock (_gate)
            {
                if (_activeLoopId == loopId)
                {
                    _inFlightTask = null;
                }
            }
        }
    }

    private async Task<bool> ProcessSingleItemAsync(
        ConsumeResult<byte[]?, byte[]> item,
        long assignedEpoch,
        CancellationToken itemToken)
    {
        if (!await AcquireConcurrencySlotAsync(assignedEpoch, itemToken).ConfigureAwait(false))
        {
            SeekBackIfActive(assignedEpoch, item);
            return false;
        }

        try
        {
            var deliveryCount = 1 + _localCrashDeliveryCounts.GetValueOrDefault(item.Offset.Value);
            TransportMessage transportMessage;
            try
            {
                transportMessage = KafkaEnvelopeMapper.FromConsumeResult(item, _transportName, _endpointName, deliveryCount);
            }
            catch (MessageRejectedException ex)
            {
                var exType = ex.GetType().FullName;
                KafkaTransportLog.MessageDeadLettered(
                    _logger,
                    _transportName,
                    _endpointName,
                    KafkaLogFilter.SanitizeForLog(TryGetHeaderString(item, KafkaEnvelopeMapper.HeaderMessageId)),
                    KafkaLogFilter.SanitizeForLog(TryGetHeaderString(item, KafkaEnvelopeMapper.HeaderMessageType)),
                    "rejected",
                    exType);

                return await DeadLetterAndStoreOffsetAsync(item, assignedEpoch, "rejected", exType, itemToken).ConfigureAwait(false);
            }

            if (itemToken.IsCancellationRequested)
            {
                LogMessageAbandoned(transportMessage);
                SeekBackIfActive(assignedEpoch, item);
                return false;
            }

            var handlerSucceeded = false;
            try
            {
                using var spanScope = _consumerGroup is not null
                    ? KafkaActivityEnricher.BeginConsumerSpanScope(_consumerGroup, item.Partition.Value)
                    : default;

                await _handler(transportMessage, itemToken).ConfigureAwait(false);
                handlerSucceeded = true;
            }
            catch (Exception ex) when (ex is SimulatedCrashException)
            {
                _localCrashDeliveryCounts.AddOrUpdate(item.Offset.Value, 1, static (_, c) => c + 1);
                LogMessageAbandoned(transportMessage);
                SeekBackIfActive(assignedEpoch, item);
                return false;
            }
            catch (OperationCanceledException) when (itemToken.IsCancellationRequested)
            {
                LogMessageAbandoned(transportMessage);
                SeekBackIfActive(assignedEpoch, item);
                return false;
            }
            catch (MessageRejectedException ex)
            {
                var exType = ex.GetType().FullName;
                KafkaTransportLog.MessageDeadLettered(
                    _logger,
                    _transportName,
                    _endpointName,
                    KafkaLogFilter.SanitizeForLog(transportMessage.Envelope.MessageId),
                    KafkaLogFilter.SanitizeForLog(transportMessage.Envelope.MessageType),
                    "rejected",
                    exType);

                return await DeadLetterAndStoreOffsetAsync(item, assignedEpoch, "rejected", exType, itemToken).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                var exType = ex.GetType().FullName;
                KafkaTransportLog.MessageDeadLettered(
                    _logger,
                    _transportName,
                    _endpointName,
                    KafkaLogFilter.SanitizeForLog(transportMessage.Envelope.MessageId),
                    KafkaLogFilter.SanitizeForLog(transportMessage.Envelope.MessageType),
                    "consumer-faulted",
                    exType);

                return await DeadLetterAndStoreOffsetAsync(item, assignedEpoch, "consumer-faulted", exType, itemToken).ConfigureAwait(false);
            }

            if (handlerSucceeded)
            {
                try
                {
                    if (_testHooks?.AfterHandlerBeforeStoreOffset is { } afterHook)
                    {
                        await afterHook(transportMessage).ConfigureAwait(false);
                    }
                }
                catch (Exception ex) when (ex is SimulatedCrashException)
                {
                    _localCrashDeliveryCounts.AddOrUpdate(item.Offset.Value, 1, static (_, c) => c + 1);
                    SeekBackIfActive(assignedEpoch, item);
                    return false;
                }
                catch (OperationCanceledException) when (itemToken.IsCancellationRequested)
                {
                    SeekBackIfActive(assignedEpoch, item);
                    return false;
                }

                _localCrashDeliveryCounts.TryRemove(item.Offset.Value, out _);
                TryStoreOffset(assignedEpoch, new TopicPartitionOffset(item.TopicPartition, item.Offset + 1));
            }

            return true;
        }
        finally
        {
            _concurrencyGate.Release();
        }
    }

    private async Task<bool> AcquireConcurrencySlotAsync(long assignedEpoch, CancellationToken itemToken)
    {
        if (!_concurrencyGate.Wait(0, CancellationToken.None))
        {
            try
            {
                await _concurrencyGate.WaitAsync(itemToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                return false;
            }
        }

        lock (_gate)
        {
            if (!_assigned || _epoch != assignedEpoch || _revoking || _stopRequested)
            {
                _concurrencyGate.Release();
                return false;
            }
        }

        return true;
    }

    private async Task<bool> DeadLetterAndStoreOffsetAsync(
        ConsumeResult<byte[]?, byte[]> item,
        long assignedEpoch,
        string reason,
        string? exceptionType,
        CancellationToken itemToken)
    {
        var dlqTopic = KafkaValidation.FormatDeadLetterTopicName(_endpointName);
        var messageId = KafkaLogFilter.SanitizeForLog(TryGetHeaderString(item, KafkaEnvelopeMapper.HeaderMessageId));
        var fullCopy = KafkaEnvelopeMapper.CreateDeadLetterMessage(item, _endpointName, reason, exceptionType);
        var useReducedCopy = false;
        var backoff = InitialDlqBackoff;

        while (true)
        {
            if (itemToken.IsCancellationRequested || !IsEpochActive(assignedEpoch))
            {
                SeekBackIfActive(assignedEpoch, item, clearDlqState: true);
                return false;
            }

            var messageToSend = useReducedCopy
                ? KafkaEnvelopeMapper.CreateReducedDeadLetterMessage(item, _endpointName, reason, exceptionType)
                : fullCopy;

            try
            {
                if (_testHooks?.BeforeDeadLetterProduce is { } beforeDlq)
                {
                    await beforeDlq().ConfigureAwait(false);
                }

                var producer = _producerProvider();
                var delivery = await producer.ProduceAsync(dlqTopic, messageToSend, itemToken).ConfigureAwait(false);
                if (delivery.Status != PersistenceStatus.Persisted)
                {
                    throw new ProduceException<byte[]?, byte[]>(
                        new Error(ErrorCode.Local_MsgTimedOut, "DLQ delivery was not persisted."),
                        delivery);
                }

                _localCrashDeliveryCounts.TryRemove(item.Offset.Value, out _);
                ClearDlqPauseAndBlocked(assignedEpoch);
                TryStoreOffset(assignedEpoch, new TopicPartitionOffset(item.TopicPartition, item.Offset + 1));
                return true;
            }
            catch (OperationCanceledException) when (itemToken.IsCancellationRequested)
            {
                SeekBackIfActive(assignedEpoch, item, clearDlqState: true);
                return false;
            }
            catch (Exception ex)
            {
                var error = KafkaErrorMapper.ExtractError(ex);
                var stopping = itemToken.IsCancellationRequested || Volatile.Read(ref _stopRequested);
                var disposition = KafkaErrorMapper.ClassifyDeadLetterProduce(
                    error,
                    _createTopics,
                    stopping);

                if (disposition == DeadLetterProduceDisposition.Abandon)
                {
                    SeekBackIfActive(assignedEpoch, item, clearDlqState: true);
                    return false;
                }

                if (!useReducedCopy && disposition == DeadLetterProduceDisposition.ReducedCopy)
                {
                    KafkaTransportLog.DeadLetterProducingReducedCopy(_logger, _transportName, _endpointName, messageId, error.Code);
                    useReducedCopy = true;
                    backoff = InitialDlqBackoff;
                    continue;
                }

                // Blocked: authorization/configuration errors, or the reduced copy itself failed with a non-retryable
                // (allow-listed size/format) error. A transient failure of the reduced copy keeps retrying it below.
                if (disposition == DeadLetterProduceDisposition.BlockedUnhealthy
                    || (useReducedCopy && disposition == DeadLetterProduceDisposition.ReducedCopy))
                {
                    EnterDlqBlocked(assignedEpoch, error.Code);
                    try
                    {
                        using var waitCts = CancellationTokenSource.CreateLinkedTokenSource(itemToken, _dlqSleepCts.Token);
                        await Task.Delay(backoff, _timeProvider, waitCts.Token).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException)
                    {
                        SeekBackIfActive(assignedEpoch, item, clearDlqState: true);
                        return false;
                    }

                    backoff = NextBackoff(backoff, MaxBlockedDlqBackoff);
                    continue;
                }

                // Transient error: pause partition, optionally recreate missing DLQ topic, backoff 1s -> 30s, retry the same copy
                // (the full copy unless an allow-listed error already switched to the reduced copy).
                EnterDlqTransientPause(assignedEpoch);
                KafkaTransportLog.DeadLetterTransientRetry(
                    _logger,
                    _transportName,
                    _endpointName,
                    messageId,
                    error.Code,
                    backoff.TotalMilliseconds);

                if (error.Code is ErrorCode.UnknownTopicOrPart or ErrorCode.Local_UnknownTopic && _createTopics)
                {
                    await TryEnsureDeadLetterTopicAsync(dlqTopic).ConfigureAwait(false);
                }

                try
                {
                    using var waitCts = CancellationTokenSource.CreateLinkedTokenSource(itemToken, _dlqSleepCts.Token);
                    await Task.Delay(backoff, _timeProvider, waitCts.Token).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    SeekBackIfActive(assignedEpoch, item, clearDlqState: true);
                    return false;
                }

                backoff = NextBackoff(backoff, MaxTransientDlqBackoff);
            }
        }
    }

    private async Task TryEnsureDeadLetterTopicAsync(string dlqTopic)
    {
        try
        {
            await _admin.CreateTopicsAsync(
            [
                new Confluent.Kafka.Admin.TopicSpecification
                {
                    Name = dlqTopic,
                    NumPartitions = _defaultPartitions,
                    ReplicationFactor = _replicationFactor,
                    Configs = new Dictionary<string, string>(StringComparer.Ordinal)
                    {
                        ["max.message.bytes"] = _maxMessageBytes.ToString(System.Globalization.CultureInfo.InvariantCulture),
                    },
                },
            ]).ConfigureAwait(false);
        }
        catch
        {
            // Best-effort recreation before retrying DLQ produce.
        }
    }

    private void EnterDlqTransientPause(long assignedEpoch)
    {
        var needReconcile = false;
        lock (_gate)
        {
            if (_assigned && _epoch == assignedEpoch && !_revoking && !_stopRequested)
            {
                if (_state != PartitionWorkerState.Blocked)
                {
                    _state = PartitionWorkerState.Paused;
                }

                _pausedForDlq = true;
                needReconcile = true;
            }
        }

        if (needReconcile)
        {
            ReconcilePause();
        }
    }

    private void EnterDlqBlocked(long assignedEpoch, ErrorCode errorCode)
    {
        var needReconcile = false;
        var becameBlocked = false;
        lock (_gate)
        {
            if (_assigned && _epoch == assignedEpoch && !_revoking && !_stopRequested)
            {
                _state = PartitionWorkerState.Blocked;
                _pausedForDlq = true;
                needReconcile = true;

                if (!_isBlocked)
                {
                    _isBlocked = true;
                    becameBlocked = true;
                }
            }
        }

        if (needReconcile)
        {
            ReconcilePause();
        }

        if (becameBlocked)
        {
            _blockedChanged(true);
            KafkaTransportLog.DeadLetterBlocked(_logger, _transportName, _endpointName, errorCode);
        }
    }

    private void ClearDlqPauseAndBlocked(long assignedEpoch)
    {
        var needReconcile = false;
        var clearedBlocked = false;
        lock (_gate)
        {
            if (_isBlocked)
            {
                _isBlocked = false;
                clearedBlocked = true;
                needReconcile = true;
            }

            _blockedSeekIssued = false;

            // The in-flight record has now been dead-lettered, so the partition is no longer blocked even when another
            // pause reason (queued read-ahead) keeps it paused; leaving Blocked here would strand the queued records.
            if (_state == PartitionWorkerState.Blocked)
            {
                _state = _pausedForQueue ? PartitionWorkerState.Paused : PartitionWorkerState.Processing;
            }

            if (_pausedForDlq)
            {
                _pausedForDlq = false;
                needReconcile = true;
                if (_assigned && _epoch == assignedEpoch && !_revoking && !_stopRequested && !_pausedForQueue)
                {
                    _state = PartitionWorkerState.Processing;
                }
            }
        }

        if (clearedBlocked)
        {
            _blockedChanged(false);
        }

        if (needReconcile)
        {
            ReconcilePause();
        }
    }

    private bool ComputeDesiredPausedLocked() =>
        _pausedForQueue || _pausedForDlq || _isBlocked;

    private void ReconcilePause()
    {
        lock (_applyGate)
        {
            if (_reconciling)
            {
                _reconcileNeeded = true;
                return;
            }

            _reconciling = true;
        }

        try
        {
            while (true)
            {
                bool shouldAct;
                bool targetPaused;

                lock (_gate)
                {
                    if (!_assigned || _revoking || _stopRequested)
                    {
                        shouldAct = false;
                        targetPaused = false;
                    }
                    else
                    {
                        targetPaused = ComputeDesiredPausedLocked();
                        shouldAct = targetPaused != _appliedPaused;
                    }
                }

                if (shouldAct)
                {
                    if (targetPaused)
                    {
                        _pauseAction(_topicPartition);
                    }
                    else
                    {
                        _resumeAction(_topicPartition);
                    }

                    lock (_gate)
                    {
                        _appliedPaused = targetPaused;
                    }

                    continue;
                }

                lock (_applyGate)
                {
                    if (_reconcileNeeded)
                    {
                        _reconcileNeeded = false;
                        continue;
                    }

                    _reconciling = false;
                    return;
                }
            }
        }
        catch
        {
            lock (_applyGate)
            {
                _reconcileNeeded = false;
                _reconciling = false;
            }

            throw;
        }
    }

    private void SetBlocked(bool blocked)
    {
        var changed = false;
        lock (_gate)
        {
            if (_isBlocked != blocked)
            {
                _isBlocked = blocked;
                changed = true;
            }
        }

        if (changed)
        {
            _blockedChanged(blocked);
        }
    }

    private bool IsEpochActive(long assignedEpoch)
    {
        lock (_gate)
        {
            return _assigned && _epoch == assignedEpoch && !_revoking && !_stopRequested;
        }
    }

    private void TryStoreOffset(long assignedEpoch, TopicPartitionOffset offset)
    {
        lock (_gate)
        {
            if (!_assigned || _epoch != assignedEpoch)
            {
                return;
            }

            _storeOffsetAction(assignedEpoch, offset);
        }
    }

    private void SeekBackIfActive(long assignedEpoch, ConsumeResult<byte[]?, byte[]> item, bool clearDlqState = false)
    {
        ConsumeResult<byte[]?, byte[]>? latestQueued = null;
        var clearedBlocked = false;
        var needReconcile = false;
        var shouldSeek = false;
        long seekSeq = 0;

        lock (_gate)
        {
            if (clearDlqState)
            {
                _blockedSeekIssued = false;
                if (_pausedForDlq)
                {
                    _pausedForDlq = false;
                    needReconcile = true;
                }

                if (_isBlocked)
                {
                    _isBlocked = false;
                    clearedBlocked = true;
                    needReconcile = true;
                }

                if (_state == PartitionWorkerState.Blocked)
                {
                    _state = PartitionWorkerState.Idle;
                }
            }

            if (_assigned && _epoch == assignedEpoch && !_revoking)
            {
                shouldSeek = true;
                seekSeq = ++_seekSequence;
                _pendingSeekSequence = seekSeq;
                _nextExpectedOffset = item.Offset.Value;
                while (_queue.TryDequeue(out var nextQueued))
                {
                    latestQueued = nextQueued;
                }

                _overflowSeekIssued = false;

                if (_pausedForQueue)
                {
                    _pausedForQueue = false;
                    needReconcile = true;
                }
            }
        }

        if (clearedBlocked)
        {
            _blockedChanged(false);
        }

        if (needReconcile)
        {
            ReconcilePause();
        }

        if (shouldSeek)
        {
            // Seek the latest queued item first and the earliest in-flight item last so fetch position rewinds to item.Offset.
            if (latestQueued is not null && latestQueued.Offset.Value > item.Offset.Value)
            {
                TryInvokeSeek(new TopicPartitionOffset(latestQueued.TopicPartition, latestQueued.Offset), onExecuted: null);
            }

            TryInvokeSeek(
                new TopicPartitionOffset(item.TopicPartition, item.Offset),
                onExecuted: () => OnSeekExecuted(assignedEpoch, seekSeq));
        }
    }

    private bool TryInvokeSeek(TopicPartitionOffset tpo, Action? onExecuted)
    {
        if (_seekWithCompletion is not null)
        {
            try
            {
                _seekWithCompletion(tpo, onExecuted);
                return true;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                _recordClientError?.Invoke(KafkaErrorMapper.ExtractError(ex));
                onExecuted?.Invoke();
                return false;
            }
        }

        try
        {
            _seekAction(tpo);
            return true;
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _recordClientError?.Invoke(KafkaErrorMapper.ExtractError(ex));
            return false;
        }
        finally
        {
            onExecuted?.Invoke();
        }
    }

    private void OnSeekExecuted(long assignedEpoch, long seekSequence)
    {
        lock (_gate)
        {
            if (_epoch == assignedEpoch && _pendingSeekSequence == seekSequence)
            {
                _pendingSeekSequence = null;
                _nextExpectedOffset = null;
            }
        }
    }

    private static string? TryGetHeaderString(ConsumeResult<byte[]?, byte[]> item, string key)
    {
        var headers = item.Message?.Headers;
        if (headers is null)
        {
            return null;
        }

        foreach (var h in headers)
        {
            if (string.Equals(h.Key, key, StringComparison.OrdinalIgnoreCase))
            {
                var bytes = h.GetValueBytes();
                if (bytes is null)
                {
                    return null;
                }

                try
                {
                    return System.Text.Encoding.UTF8.GetString(bytes);
                }
                catch
                {
                    return null;
                }
            }
        }

        return null;
    }

    private void LogMessageAbandoned(TransportMessage transportMessage)
    {
        if (!_logger.IsEnabled(LogLevel.Information))
        {
            return;
        }

        var safeId = KafkaLogFilter.SanitizeForLog(transportMessage.Envelope.MessageId);
        var safeType = KafkaLogFilter.SanitizeForLog(transportMessage.Envelope.MessageType);
        KafkaTransportLog.MessageAbandoned(_logger, _transportName, _endpointName, safeId, safeType);
    }

    private static TimeSpan NextBackoff(TimeSpan current, TimeSpan cap)
    {
        var nextTicks = current.Ticks * 2;
        return nextTicks <= 0 || nextTicks > cap.Ticks ? cap : TimeSpan.FromTicks(nextTicks);
    }

    private static void CancelSafe(CancellationTokenSource? cts)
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
}
