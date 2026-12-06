using System.Diagnostics;
using System.Numerics;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;

namespace Aster.Messaging.Transport.RabbitMQ;

/// <summary>
/// Per-channel cumulative acknowledgement batcher preserving at-least-once delivery.
/// Only advances the <c>multiple: true</c> watermark across contiguous completed delivery tags
/// that were observed via <see cref="BeginDelivery"/> and settled; never acknowledges past
/// unseen, in-flight, nacked/rejected, or left-unacked delivery tags.
/// </summary>
internal sealed class ChannelAckBatcher : IAsyncDisposable
{
    private const byte StateEmpty = 0;
    private const byte StateInFlight = 1;
    private const byte StateReadyToAck = 2;
    private const byte StateSettledNonAck = 3;
    private const byte StateAckedIndividually = 4;
    private const int MaxRingCapacity = 262_144;

    private readonly IChannel _channel;
    private readonly SemaphoreSlim _channelOpGate;
    private readonly int _effectiveBatchSize;
    private readonly TimeSpan _flushInterval;
    private readonly ILogger<RabbitMqTransport> _logger;
    private readonly string _transportName;
    private readonly string _endpointName;
    private readonly Action<bool>? _onAckSent;
    private readonly object _lock = new();
    private readonly SemaphoreSlim _wakeSignal = new(0, 1);
    private readonly CancellationTokenSource _disposeCts = new();
    private readonly CancellationToken _disposeToken;
    private readonly Task _flusherTask;

    private byte[] _ring;
    private string?[] _ringMsgIds;
    private ulong _mask;

    private ulong _contiguousWatermark;
    private ulong _maxRingTag;
    private ulong _ackedOnBrokerWatermark;
    private ulong _pendingBatchAckTag;
    private int _pendingBatchAckCount;
    private string? _pendingBatchRepMessageId;

    private int _aboveWatermarkReadyCount;
    private ulong _readyMinTag;
    private ulong _readyMaxTag;

    private int _generation;
    private bool _permanentlyIndividualAck;
    private bool _hasUnackableGap;
    private ulong _poisonedMinTag;
    private Queue<(ulong DeliveryTag, string MessageId)>? _individualAckQueue;

    private bool _signalPending;
    private bool _flusherTimedWaiting;
    private bool _immediateFlushRequested;
    private bool _stopping;
    private bool _channelDead;
    private int _wakeSignalDisposed;

    public ChannelAckBatcher(
        IChannel channel,
        SemaphoreSlim channelOpGate,
        int batchSize,
        TimeSpan flushInterval,
        int prefetchCount,
        ILogger<RabbitMqTransport> logger,
        string transportName,
        string endpointName,
        Action<bool>? onAckSent = null)
    {
        _channel = channel;
        _channelOpGate = channelOpGate;
        _effectiveBatchSize = Math.Min(batchSize, Math.Max(1, prefetchCount / 2));
        _flushInterval = flushInterval;
        _logger = logger;
        _transportName = transportName;
        _endpointName = endpointName;
        _onAckSent = onAckSent;
        _disposeToken = _disposeCts.Token;

        var initialCapacity = (int)Math.Min(
            131_072u,
            BitOperations.RoundUpToPowerOf2((uint)Math.Max(256, prefetchCount * 2)));
        _ring = new byte[initialCapacity];
        _ringMsgIds = new string?[initialCapacity];
        _mask = (ulong)(initialCapacity - 1);

        _flusherTask = Task.Run(FlushLoopAsync, CancellationToken.None);
    }

    internal int RingCapacity
    {
        get
        {
            lock (_lock)
            {
                return _ring.Length;
            }
        }
    }

    internal bool IsWakeSignalDisposed => Volatile.Read(ref _wakeSignalDisposed) != 0;

    public bool IsGenerationActive(int generation)
    {
        lock (_lock)
        {
            return generation == _generation && !_stopping && !_channelDead;
        }
    }

    public int BeginDelivery(ulong deliveryTag)
    {
        lock (_lock)
        {
            if (!_channelDead
                && !_permanentlyIndividualAck
                && !(_hasUnackableGap && deliveryTag >= _poisonedMinTag)
                && deliveryTag > _contiguousWatermark)
            {
                if (TryEnsureRingCapacityLocked(deliveryTag))
                {
                    var idx = (int)(deliveryTag & _mask);
                    if (_ring[idx] == StateEmpty)
                    {
                        _ring[idx] = StateInFlight;
                        if (deliveryTag > _maxRingTag)
                        {
                            _maxRingTag = deliveryTag;
                        }
                    }
                }
                else
                {
                    SwitchToPermanentIndividualAckLocked();
                }
            }

            return _generation;
        }
    }

    public void RecordAck(ulong deliveryTag, int generation, string messageId)
    {
        var shouldSignal = false;
        lock (_lock)
        {
            if (generation != _generation || _channelDead || _stopping)
            {
                return;
            }

            if (_permanentlyIndividualAck || (_hasUnackableGap && deliveryTag >= _poisonedMinTag))
            {
                (_individualAckQueue ??= new Queue<(ulong, string)>()).Enqueue((deliveryTag, messageId));
                _immediateFlushRequested = true;
                shouldSignal = RequestImmediateSignalLocked();
            }
            else if (deliveryTag > _contiguousWatermark)
            {
                if (!TryEnsureRingCapacityLocked(deliveryTag))
                {
                    SwitchToPermanentIndividualAckLocked();
                    (_individualAckQueue ??= new Queue<(ulong, string)>()).Enqueue((deliveryTag, messageId));
                    _immediateFlushRequested = true;
                    shouldSignal = RequestImmediateSignalLocked();
                }
                else
                {
                    var idx = (int)(deliveryTag & _mask);
                    if (_ring[idx] != StateReadyToAck)
                    {
                        _aboveWatermarkReadyCount++;
                    }

                    _ring[idx] = StateReadyToAck;
                    _ringMsgIds[idx] = messageId;
                    if (deliveryTag > _maxRingTag)
                    {
                        _maxRingTag = deliveryTag;
                    }

                    AdvanceContiguousLocked();

                    if (deliveryTag > _contiguousWatermark)
                    {
                        _readyMinTag = _readyMinTag == 0 ? deliveryTag : Math.Min(_readyMinTag, deliveryTag);
                        _readyMaxTag = Math.Max(_readyMaxTag, deliveryTag);
                    }
                    else if (_aboveWatermarkReadyCount == 0)
                    {
                        _readyMinTag = 0;
                        _readyMaxTag = 0;
                    }

                    shouldSignal = EvaluateFlushSignalLocked();
                }
            }
        }

        if (shouldSignal)
        {
            ReleaseWakeSignalSafe();
        }
    }

    public void MarkSettledNonAck(ulong deliveryTag, int generation)
    {
        var shouldSignal = false;
        lock (_lock)
        {
            if (generation != _generation || _channelDead || _stopping)
            {
                return;
            }

            if (_permanentlyIndividualAck || (_hasUnackableGap && deliveryTag >= _poisonedMinTag))
            {
                return;
            }

            if (deliveryTag <= _contiguousWatermark)
            {
                return;
            }

            if (!TryEnsureRingCapacityLocked(deliveryTag))
            {
                SwitchToPermanentIndividualAckLocked();
                shouldSignal = (_pendingBatchAckCount > 0 || (_individualAckQueue is { Count: > 0 }))
                    && RequestImmediateSignalLocked();
            }
            else
            {
                var idx = (int)(deliveryTag & _mask);
                if (_ring[idx] == StateReadyToAck)
                {
                    _aboveWatermarkReadyCount--;
                }

                _ring[idx] = StateSettledNonAck;
                _ringMsgIds[idx] = null;
                if (deliveryTag > _maxRingTag)
                {
                    _maxRingTag = deliveryTag;
                }

                AdvanceContiguousLocked();
                shouldSignal = EvaluateFlushSignalLocked();
            }
        }

        if (shouldSignal)
        {
            ReleaseWakeSignalSafe();
        }
    }

    public void MarkLeftUnacked(ulong deliveryTag, int? generation)
    {
        var shouldSignal = false;
        lock (_lock)
        {
            if (_channelDead)
            {
                return;
            }

            if (generation.HasValue && generation.Value != _generation)
            {
                return;
            }

            if (_permanentlyIndividualAck)
            {
                return;
            }

            if (deliveryTag <= _contiguousWatermark)
            {
                return;
            }

            if (_hasUnackableGap && deliveryTag >= _poisonedMinTag)
            {
                return;
            }

            _hasUnackableGap = true;
            var oldMaxRingTag = _maxRingTag;
            _poisonedMinTag = _poisonedMinTag == 0 ? deliveryTag : Math.Min(_poisonedMinTag, deliveryTag);

            if (deliveryTag <= oldMaxRingTag)
            {
                var idx = (int)(deliveryTag & _mask);
                if (_ring[idx] == StateReadyToAck)
                {
                    _aboveWatermarkReadyCount--;
                }

                _ring[idx] = StateEmpty;
                _ringMsgIds[idx] = null;
            }

            // Drain any higher tags already recorded as ReadyToAck so they ack individually (multiple: false),
            // and clear all ring slots >= _poisonedMinTag without expanding the ring.
            for (var t = _poisonedMinTag + 1; t <= oldMaxRingTag; t++)
            {
                var tIdx = (int)(t & _mask);
                if (_ring[tIdx] == StateReadyToAck)
                {
                    var msgId = _ringMsgIds[tIdx] ?? string.Empty;
                    _aboveWatermarkReadyCount--;
                    (_individualAckQueue ??= new Queue<(ulong, string)>()).Enqueue((t, msgId));
                }

                _ring[tIdx] = StateEmpty;
                _ringMsgIds[tIdx] = null;
            }

            _maxRingTag = Math.Min(oldMaxRingTag, _poisonedMinTag - 1);
            if (_aboveWatermarkReadyCount == 0)
            {
                _readyMinTag = 0;
                _readyMaxTag = 0;
            }
            else
            {
                _readyMaxTag = Math.Min(_readyMaxTag, _poisonedMinTag - 1);
            }

            if (_pendingBatchAckCount > 0 || (_individualAckQueue is { Count: > 0 }))
            {
                _immediateFlushRequested = true;
                shouldSignal = RequestImmediateSignalLocked();
            }
        }

        if (shouldSignal)
        {
            ReleaseWakeSignalSafe();
        }
    }

    public void OnChannelShutdown()
    {
        lock (_lock)
        {
            _generation++;
            _permanentlyIndividualAck = true;
            _pendingBatchAckTag = 0;
            _pendingBatchAckCount = 0;
            _pendingBatchRepMessageId = null;
            _maxRingTag = _contiguousWatermark;
            _aboveWatermarkReadyCount = 0;
            _readyMinTag = 0;
            _readyMaxTag = 0;
            _hasUnackableGap = false;
            _poisonedMinTag = 0;
            _immediateFlushRequested = false;
            _individualAckQueue?.Clear();
            Array.Clear(_ring);
            Array.Clear(_ringMsgIds);
        }
    }

    public async Task FlushAndDisposeAsync(TimeSpan timeout)
    {
        var shouldSignal = false;
        lock (_lock)
        {
            if (!_stopping)
            {
                _stopping = true;
                _immediateFlushRequested = true;
                shouldSignal = RequestImmediateSignalLocked();
            }
        }

        if (shouldSignal)
        {
            ReleaseWakeSignalSafe();
        }

        try
        {
            await _flusherTask.WaitAsync(timeout, CancellationToken.None).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
            lock (_lock)
            {
                _channelDead = true;
            }

            try
            {
                _disposeCts.Cancel();
            }
            catch (ObjectDisposedException)
            {
            }

            ReleaseWakeSignalSafe();
        }
        finally
        {
            if (Interlocked.Exchange(ref _wakeSignalDisposed, 1) == 0)
            {
                _wakeSignal.Dispose();
                _disposeCts.Dispose();
            }
        }
    }

    public ValueTask DisposeAsync() => new(FlushAndDisposeAsync(TimeSpan.FromSeconds(2)));

    private void ReleaseWakeSignalSafe()
    {
        try
        {
            _wakeSignal.Release();
        }
        catch (ObjectDisposedException)
        {
        }
        catch (SemaphoreFullException)
        {
        }
    }

    private void AdvanceContiguousLocked()
    {
        while (true)
        {
            var next = _contiguousWatermark + 1;
            if (_hasUnackableGap && next >= _poisonedMinTag)
            {
                break;
            }

            if (next > _maxRingTag)
            {
                break;
            }

            var idx = (int)(next & _mask);
            var state = _ring[idx];
            if (state == StateReadyToAck)
            {
                var msgId = _ringMsgIds[idx];
                _ring[idx] = StateEmpty;
                _ringMsgIds[idx] = null;
                _contiguousWatermark = next;
                _aboveWatermarkReadyCount--;
                _pendingBatchAckTag = next;
                _pendingBatchAckCount++;
                _pendingBatchRepMessageId = msgId;
            }
            else if (state is StateSettledNonAck or StateAckedIndividually)
            {
                _ring[idx] = StateEmpty;
                _ringMsgIds[idx] = null;
                _contiguousWatermark = next;
            }
            else
            {
                break;
            }
        }

        if (_aboveWatermarkReadyCount == 0)
        {
            _readyMinTag = 0;
            _readyMaxTag = 0;
        }
        else if (_readyMinTag <= _contiguousWatermark)
        {
            _readyMinTag = _contiguousWatermark + 1;
        }
    }

    private void DrainAboveWatermarkReadyToAckLocked()
    {
        if (_aboveWatermarkReadyCount <= 0)
        {
            _aboveWatermarkReadyCount = 0;
            _readyMinTag = 0;
            _readyMaxTag = 0;
            return;
        }

        var start = Math.Max(_contiguousWatermark + 1, _readyMinTag);
        var end = Math.Min(_maxRingTag, _readyMaxTag);
        if (_hasUnackableGap)
        {
            end = Math.Min(end, _poisonedMinTag - 1);
        }

        var expectedCount = _aboveWatermarkReadyCount;
        var drained = 0;
        if (start <= end)
        {
            for (var t = start; t <= end; t++)
            {
                var idx = (int)(t & _mask);
                if (_ring[idx] == StateReadyToAck)
                {
                    var msgId = _ringMsgIds[idx] ?? string.Empty;
                    _ring[idx] = StateAckedIndividually;
                    _ringMsgIds[idx] = null;
                    drained++;
                    (_individualAckQueue ??= new Queue<(ulong, string)>()).Enqueue((t, msgId));
                }
            }
        }

        if (drained != expectedCount)
        {
            Debug.Assert(
                drained == expectedCount,
                $"ChannelAckBatcher above-watermark ready counter drifted: expected {expectedCount}, drained {drained}.");
            if (_logger.IsEnabled(LogLevel.Debug))
            {
                RabbitMqTransportLog.AckBatcherCounterDrift(_logger, _transportName, _endpointName, expectedCount, drained);
            }
        }

        // Every StateReadyToAck slot in [start..end] has now been transitioned to StateAckedIndividually;
        // reconcile _aboveWatermarkReadyCount and ready tag bounds to 0 even if counter drift occurred.
        _aboveWatermarkReadyCount = 0;
        _readyMinTag = 0;
        _readyMaxTag = 0;
    }

    private void SwitchToPermanentIndividualAckLocked()
    {
        _permanentlyIndividualAck = true;
        if (_aboveWatermarkReadyCount > 0)
        {
            var start = Math.Max(_contiguousWatermark + 1, _readyMinTag);
            var end = Math.Min(_maxRingTag, _readyMaxTag);
            if (_hasUnackableGap)
            {
                end = Math.Min(end, _poisonedMinTag - 1);
            }

            for (var t = start; t <= end; t++)
            {
                var idx = (int)(t & _mask);
                if (_ring[idx] == StateReadyToAck)
                {
                    var msgId = _ringMsgIds[idx] ?? string.Empty;
                    _aboveWatermarkReadyCount--;
                    (_individualAckQueue ??= new Queue<(ulong, string)>()).Enqueue((t, msgId));
                }
            }
        }

        _aboveWatermarkReadyCount = 0;
        _readyMinTag = 0;
        _readyMaxTag = 0;
        _maxRingTag = _contiguousWatermark;
        Array.Clear(_ring);
        Array.Clear(_ringMsgIds);
        if (_pendingBatchAckCount > 0 || (_individualAckQueue is { Count: > 0 }))
        {
            _immediateFlushRequested = true;
        }
    }

    private bool EvaluateFlushSignalLocked()
    {
        if (_pendingBatchAckCount >= _effectiveBatchSize
            || _aboveWatermarkReadyCount >= _effectiveBatchSize
            || (_pendingBatchAckCount > 0 && _hasUnackableGap)
            || (_individualAckQueue is { Count: > 0 }))
        {
            _immediateFlushRequested = true;
            return RequestImmediateSignalLocked();
        }

        if ((_pendingBatchAckCount > 0 || _aboveWatermarkReadyCount > 0) && !_flusherTimedWaiting)
        {
            return RequestImmediateSignalLocked();
        }

        return false;
    }

    private bool TryEnsureRingCapacityLocked(ulong deliveryTag)
    {
        var needed = deliveryTag - _contiguousWatermark;
        if (needed < (ulong)_ring.Length)
        {
            return true;
        }

        if (needed >= MaxRingCapacity)
        {
            return false;
        }

        var newCap = _ring.Length;
        while ((ulong)newCap <= needed)
        {
            newCap *= 2;
        }

        if (newCap > MaxRingCapacity)
        {
            return false;
        }

        var newRing = new byte[newCap];
        var newMsgIds = new string?[newCap];
        var newMask = (ulong)(newCap - 1);

        for (var t = _contiguousWatermark + 1; t <= _maxRingTag; t++)
        {
            var oldIdx = (int)(t & _mask);
            var newIdx = (int)(t & newMask);
            newRing[newIdx] = _ring[oldIdx];
            newMsgIds[newIdx] = _ringMsgIds[oldIdx];
        }

        _ring = newRing;
        _ringMsgIds = newMsgIds;
        _mask = newMask;
        return true;
    }

    private bool RequestImmediateSignalLocked()
    {
        if (_signalPending)
        {
            return false;
        }

        _signalPending = true;
        return true;
    }

    private async Task FlushLoopAsync()
    {
        var flushPartial = false;

        while (true)
        {
            ulong batchTag = 0;
            var ackGen = 0;
            string? batchRepMsgId = null;
            (ulong DeliveryTag, string MessageId) singleAck = default;
            var hasSingleAck = false;
            var waitTimed = false;
            var shouldExit = false;

            lock (_lock)
            {
                if (_channelDead)
                {
                    shouldExit = true;
                }
                else if (_individualAckQueue is { Count: > 0 })
                {
                    singleAck = _individualAckQueue.Dequeue();
                    ackGen = _generation;
                    hasSingleAck = true;
                    if (_individualAckQueue.Count == 0 && _pendingBatchAckCount == 0)
                    {
                        _immediateFlushRequested = false;
                    }
                }
                else if (_pendingBatchAckCount >= _effectiveBatchSize
                         || (_pendingBatchAckCount > 0 && (flushPartial || _immediateFlushRequested || _stopping || _hasUnackableGap || _aboveWatermarkReadyCount >= _effectiveBatchSize)))
                {
                    batchTag = _pendingBatchAckTag;
                    ackGen = _generation;
                    batchRepMsgId = _pendingBatchRepMessageId ?? string.Empty;
                    _pendingBatchAckCount = 0;
                    _pendingBatchRepMessageId = null;

                    if (_aboveWatermarkReadyCount > 0 && (flushPartial || _stopping || _aboveWatermarkReadyCount >= _effectiveBatchSize))
                    {
                        DrainAboveWatermarkReadyToAckLocked();
                    }

                    _immediateFlushRequested = false;
                    flushPartial = false;
                }
                else if (_aboveWatermarkReadyCount >= _effectiveBatchSize
                         || (_aboveWatermarkReadyCount > 0 && (flushPartial || _stopping)))
                {
                    DrainAboveWatermarkReadyToAckLocked();
                    _immediateFlushRequested = false;
                    flushPartial = false;
                    if (_individualAckQueue is { Count: > 0 })
                    {
                        singleAck = _individualAckQueue.Dequeue();
                        ackGen = _generation;
                        hasSingleAck = true;
                    }
                    else
                    {
                        _flusherTimedWaiting = false;
                        if (_stopping)
                        {
                            shouldExit = true;
                        }
                    }
                }
                else if (_stopping)
                {
                    shouldExit = true;
                }
                else if (_pendingBatchAckCount > 0 || _aboveWatermarkReadyCount > 0)
                {
                    waitTimed = true;
                    _flusherTimedWaiting = true;
                }
                else
                {
                    _flusherTimedWaiting = false;
                    _immediateFlushRequested = false;
                    flushPartial = false;
                }
            }

            if (shouldExit)
            {
                return;
            }

            if (hasSingleAck)
            {
                await SendAckSafeAsync(singleAck.DeliveryTag, multiple: false, ackGen, isBatch: false, singleAck.MessageId ?? string.Empty).ConfigureAwait(false);
                continue;
            }

            if (batchTag > 0)
            {
                await SendAckSafeAsync(batchTag, multiple: true, ackGen, isBatch: true, batchRepMsgId ?? string.Empty).ConfigureAwait(false);
                continue;
            }

            try
            {
                if (waitTimed)
                {
                    var signaled = await _wakeSignal.WaitAsync(_flushInterval, _disposeToken).ConfigureAwait(false);
                    lock (_lock)
                    {
                        _flusherTimedWaiting = false;
                        if (signaled)
                        {
                            _signalPending = false;
                        }
                        else
                        {
                            flushPartial = true;
                        }
                    }
                }
                else
                {
                    await _wakeSignal.WaitAsync(_disposeToken).ConfigureAwait(false);
                    lock (_lock)
                    {
                        _signalPending = false;
                    }
                }
            }
            catch (OperationCanceledException)
            {
                return;
            }
            catch (ObjectDisposedException)
            {
                return;
            }
        }
    }

    private async Task SendAckSafeAsync(ulong deliveryTag, bool multiple, int expectedGen, bool isBatch, string messageId)
    {
        if (!_channel.IsOpen)
        {
            lock (_lock)
            {
                if (_stopping)
                {
                    _channelDead = true;
                }
            }

            return;
        }

        try
        {
            await _channelOpGate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (ObjectDisposedException)
        {
            lock (_lock)
            {
                _channelDead = true;
            }

            return;
        }

        try
        {
            lock (_lock)
            {
                if (expectedGen != _generation || _channelDead)
                {
                    return;
                }
            }

            if (!_channel.IsOpen)
            {
                lock (_lock)
                {
                    if (_stopping)
                    {
                        _channelDead = true;
                    }
                }

                return;
            }

            await _channel.BasicAckAsync(deliveryTag, multiple, CancellationToken.None).ConfigureAwait(false);
            _onAckSent?.Invoke(multiple);

            if (isBatch)
            {
                lock (_lock)
                {
                    if (expectedGen == _generation && deliveryTag > _ackedOnBrokerWatermark)
                    {
                        _ackedOnBrokerWatermark = deliveryTag;
                    }
                }
            }
        }
        catch (AlreadyClosedException)
        {
            lock (_lock)
            {
                if (_stopping)
                {
                    _channelDead = true;
                }
            }
        }
        catch (ObjectDisposedException)
        {
            lock (_lock)
            {
                _channelDead = true;
            }
        }
        catch (Exception ackEx)
        {
            if (_logger.IsEnabled(LogLevel.Warning))
            {
                var safeMessageId = RabbitMqTransportLog.SanitizeForLog(messageId);
                RabbitMqTransportLog.MessageAckFailed(
                    _logger,
                    _transportName,
                    _endpointName,
                    safeMessageId,
                    ackEx.GetType().FullName ?? ackEx.GetType().Name);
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
}
