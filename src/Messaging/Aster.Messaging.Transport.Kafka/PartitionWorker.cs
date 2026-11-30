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
/// Per-partition sequential execution state machine (tech-design-p6-p9 §3.5, §R1.5 B6/NIT11/Q2.3, §R2 N2).
/// Guarantees strict FIFO processing within one partition, bounded 1-item read-ahead queue + 1 in-flight slot,
/// epoch-guarded <c>StoreOffset</c>, and pause/backoff isolation on dead-letter produce failures.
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
    private readonly Action<long, TopicPartitionOffset> _storeOffsetAction;
    private readonly Action<bool> _blockedChanged;
    private readonly KafkaTestHooks? _testHooks;
    private readonly CancellationToken _transportStopToken;
    private readonly string? _consumerGroup;

    private readonly object _gate = new();
    private readonly ConcurrentDictionary<long, int> _localCrashDeliveryCounts = new();
    private readonly CancellationTokenSource _dlqSleepCts = new();

    private PartitionWorkerState _state = PartitionWorkerState.Idle;
    private long _epoch;
    private bool _assigned;
    private bool _revoking;
    private bool _stopRequested;
    private bool _pausedForQueue;
    private bool _pausedForConcurrency;
    private bool _pausedForDlq;
    private bool _isBlocked;

    private ConsumeResult<byte[]?, byte[]>? _inFlightItem;
    private ConsumeResult<byte[]?, byte[]>? _queuedItem;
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
        CancellationToken transportStopToken = default)
    {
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
        _storeOffsetAction = storeOffsetAction;
        _blockedChanged = blockedChanged;
        _testHooks = testHooks;
        _transportStopToken = transportStopToken;
        _consumerGroup = consumerGroup;
        _defaultPartitions = defaultPartitions;
        _replicationFactor = replicationFactor;
        _maxMessageBytes = maxMessageBytes;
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
            _assigned = true;
            _revoking = false;
            _queuedItem = null;

            // A handler abandoned by a revoke drain timeout may still be unwinding under the previous epoch; it no longer
            // owns the slot (its StoreOffset/Seek are epoch-guarded), so the new assignment starts from a clean state.
            _inFlightItem = null;
            _inFlightTask = null;
            _pausedForQueue = false;
            _pausedForConcurrency = false;
            _pausedForDlq = false;
            _state = PartitionWorkerState.Idle;
        }

        SetBlocked(false);
    }

    public bool TryAccept(ConsumeResult<byte[]?, byte[]> result)
    {
        ArgumentNullException.ThrowIfNull(result);

        var shouldPause = false;
        var startTask = false;
        long epoch;

        lock (_gate)
        {
            if (!_assigned || _revoking || _stopRequested)
            {
                return false;
            }

            if (_state == PartitionWorkerState.Blocked)
            {
                // A record fetched before the pause took effect must not be skipped: rewind the fetch position to it so
                // it is re-consumed after the dead-letter block clears (at-least-once, §3.5 / §R2 N2).
                shouldPause = !_pausedForDlq && !_pausedForQueue;
                _pausedForDlq = true;
                _seekAction(new TopicPartitionOffset(result.TopicPartition, result.Offset));
                if (shouldPause)
                {
                    _pauseAction(_topicPartition);
                }

                return false;
            }

            epoch = _epoch;
            if (_inFlightItem is null)
            {
                _inFlightItem = result;
                _state = PartitionWorkerState.Processing;
                _itemCts?.Dispose();
                _itemCts = CancellationTokenSource.CreateLinkedTokenSource(_transportStopToken);
                startTask = true;
            }
            else if (_queuedItem is null)
            {
                _queuedItem = result;
                _state = PartitionWorkerState.Paused;
                if (!_pausedForQueue)
                {
                    _pausedForQueue = true;
                    shouldPause = true;
                }
            }
            else
            {
                // Bounded 1-item queue already full: seek back so the extra fetched offset will be re-consumed after Resume.
                shouldPause = !_pausedForQueue;
                _pausedForQueue = true;
                _state = PartitionWorkerState.Paused;
                _seekAction(new TopicPartitionOffset(result.TopicPartition, result.Offset));
                if (shouldPause)
                {
                    _pauseAction(_topicPartition);
                }

                return false;
            }
        }

        if (shouldPause)
        {
            _pauseAction(_topicPartition);
        }

        if (startTask)
        {
            lock (_gate)
            {
                _inFlightTask = Task.Run(() => RunWorkerLoopAsync(epoch), CancellationToken.None);
            }
        }

        return true;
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
            _queuedItem = null;
            _pausedForQueue = false;
            _pausedForConcurrency = false;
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
            _queuedItem = null;
            _pausedForQueue = false;
            _pausedForConcurrency = false;
            _pausedForDlq = false;
            _state = PartitionWorkerState.Idle;
            cts = _itemCts;
        }

        CancelSafe(cts);
        SetBlocked(false);
    }

    private async Task RunWorkerLoopAsync(long assignedEpoch)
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

                var shouldResumeForQueue = false;
                var exitLoop = false;
                ConsumeResult<byte[]?, byte[]>? abandonedQueued = null;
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
                        if (shouldContinue && _assigned && _epoch == assignedEpoch && !_revoking && _queuedItem is not null)
                        {
                            abandonedQueued = _queuedItem;
                        }

                        _queuedItem = null;
                        if (_state != PartitionWorkerState.Blocked)
                        {
                            _state = PartitionWorkerState.Idle;
                        }

                        if (_pausedForQueue)
                        {
                            _pausedForQueue = false;
                            if (_assigned && !_revoking && !_stopRequested && _state != PartitionWorkerState.Blocked)
                            {
                                shouldResumeForQueue = true;
                            }
                        }

                        exitLoop = true;
                    }
                    else if (_queuedItem is not null)
                    {
                        _inFlightItem = _queuedItem;
                        _queuedItem = null;
                        _state = PartitionWorkerState.Processing;
                        if (_pausedForQueue)
                        {
                            _pausedForQueue = false;
                            shouldResumeForQueue = true;
                        }
                    }
                    else
                    {
                        _inFlightItem = null;
                        _state = PartitionWorkerState.Idle;
                        if (_pausedForQueue)
                        {
                            _pausedForQueue = false;
                            shouldResumeForQueue = true;
                        }
                    }
                }

                if (abandonedQueued is not null)
                {
                    _seekAction(new TopicPartitionOffset(abandonedQueued.TopicPartition, abandonedQueued.Offset));
                }

                if (shouldResumeForQueue)
                {
                    _resumeAction(_topicPartition);
                }

                if (exitLoop || _inFlightItem is null)
                {
                    break;
                }
            }
        }
        finally
        {
            lock (_gate)
            {
                if (_epoch == assignedEpoch || !_assigned)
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
            var pauseNow = false;
            lock (_gate)
            {
                if (_assigned && _epoch == assignedEpoch && !_revoking && !_stopRequested && !_pausedForConcurrency && !_pausedForQueue && !_pausedForDlq)
                {
                    _pausedForConcurrency = true;
                    _state = PartitionWorkerState.Paused;
                    pauseNow = true;
                }
            }

            if (pauseNow)
            {
                _pauseAction(_topicPartition);
            }

            try
            {
                await _concurrencyGate.WaitAsync(itemToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                return false;
            }
        }

        var resumeNow = false;
        lock (_gate)
        {
            if (!_assigned || _epoch != assignedEpoch || _revoking || _stopRequested)
            {
                _concurrencyGate.Release();
                return false;
            }

            if (_pausedForConcurrency)
            {
                _pausedForConcurrency = false;
                if (!_pausedForQueue && !_pausedForDlq && _state != PartitionWorkerState.Blocked)
                {
                    _state = PartitionWorkerState.Processing;
                    resumeNow = true;
                }
            }
        }

        if (resumeNow)
        {
            _resumeAction(_topicPartition);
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
        var shouldPause = false;
        lock (_gate)
        {
            if (_assigned && _epoch == assignedEpoch && !_revoking && !_stopRequested)
            {
                if (_state != PartitionWorkerState.Blocked)
                {
                    _state = PartitionWorkerState.Paused;
                }

                if (!_pausedForDlq && !_pausedForQueue)
                {
                    _pausedForDlq = true;
                    shouldPause = true;
                }
                else
                {
                    _pausedForDlq = true;
                }
            }
        }

        if (shouldPause)
        {
            _pauseAction(_topicPartition);
        }
    }

    private void EnterDlqBlocked(long assignedEpoch, ErrorCode errorCode)
    {
        var shouldPause = false;
        var becameBlocked = false;
        lock (_gate)
        {
            if (_assigned && _epoch == assignedEpoch && !_revoking && !_stopRequested)
            {
                _state = PartitionWorkerState.Blocked;
                if (!_pausedForDlq && !_pausedForQueue)
                {
                    _pausedForDlq = true;
                    shouldPause = true;
                }
                else
                {
                    _pausedForDlq = true;
                }

                if (!_isBlocked)
                {
                    _isBlocked = true;
                    becameBlocked = true;
                }
            }
        }

        if (shouldPause)
        {
            _pauseAction(_topicPartition);
        }

        if (becameBlocked)
        {
            _blockedChanged(true);
            KafkaTransportLog.DeadLetterBlocked(_logger, _transportName, _endpointName, errorCode);
        }
    }

    private void ClearDlqPauseAndBlocked(long assignedEpoch)
    {
        var shouldResume = false;
        var clearedBlocked = false;
        lock (_gate)
        {
            if (_isBlocked)
            {
                _isBlocked = false;
                clearedBlocked = true;
            }

            // The in-flight record has now been dead-lettered, so the partition is no longer blocked even when another
            // pause reason (queued read-ahead) keeps it paused; leaving Blocked here would strand the queued record.
            if (_state == PartitionWorkerState.Blocked)
            {
                _state = PartitionWorkerState.Processing;
            }

            if (_pausedForDlq)
            {
                _pausedForDlq = false;
                if (_assigned && _epoch == assignedEpoch && !_revoking && !_stopRequested && !_pausedForQueue && !_pausedForConcurrency)
                {
                    _state = PartitionWorkerState.Processing;
                    shouldResume = true;
                }
            }
        }

        if (clearedBlocked)
        {
            _blockedChanged(false);
        }

        if (shouldResume)
        {
            _resumeAction(_topicPartition);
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
        ConsumeResult<byte[]?, byte[]>? queued = null;
        var clearedBlocked = false;
        var shouldResume = false;
        var shouldSeek = false;

        lock (_gate)
        {
            if (clearDlqState)
            {
                _pausedForDlq = false;
                if (_isBlocked)
                {
                    _isBlocked = false;
                    clearedBlocked = true;
                }

                if (_state == PartitionWorkerState.Blocked)
                {
                    _state = PartitionWorkerState.Idle;
                }
            }

            if (_assigned && _epoch == assignedEpoch && !_revoking)
            {
                shouldSeek = true;
                queued = _queuedItem;
                _queuedItem = null;
                if (_pausedForQueue)
                {
                    _pausedForQueue = false;
                    if (!_stopRequested && !_pausedForDlq && !_pausedForConcurrency && _state != PartitionWorkerState.Blocked)
                    {
                        shouldResume = true;
                    }
                }
            }
        }

        if (clearedBlocked)
        {
            _blockedChanged(false);
        }

        if (shouldResume)
        {
            _resumeAction(_topicPartition);
        }

        if (shouldSeek)
        {
            // Seek queued item first and the earlier in-flight item last so consumer fetch position rewinds to the earliest offset.
            if (queued is not null && queued.Offset.Value > item.Offset.Value)
            {
                _seekAction(new TopicPartitionOffset(queued.TopicPartition, queued.Offset));
            }

            _seekAction(new TopicPartitionOffset(item.TopicPartition, item.Offset));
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
