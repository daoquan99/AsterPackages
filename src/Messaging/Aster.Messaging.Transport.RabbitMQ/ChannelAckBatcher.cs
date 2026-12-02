using System.Numerics;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Exceptions;

namespace Aster.Messaging.Transport.RabbitMQ;

/// <summary>
/// Per-channel cumulative acknowledgement batcher preserving at-least-once delivery.
/// Only advances the <c>multiple: true</c> watermark across contiguous completed delivery tags;
/// never acknowledges past in-flight, nacked/rejected, or left-unacked delivery tags.
/// </summary>
internal sealed class ChannelAckBatcher : IAsyncDisposable
{
    private const byte StateEmpty = 0;
    private const byte StateReadyToAck = 1;
    private const byte StateSettledNonAck = 2;
    private const byte StateLeftUnacked = 3;

    private readonly IChannel _channel;
    private readonly SemaphoreSlim _channelOpGate;
    private readonly int _effectiveBatchSize;
    private readonly TimeSpan _flushInterval;
    private readonly ILogger<RabbitMqTransport> _logger;
    private readonly string _transportName;
    private readonly string _endpointName;
    private readonly object _lock = new();
    private readonly SemaphoreSlim _wakeSignal = new(0, 1);
    private readonly Task _flusherTask;

    private byte[] _ring;
    private string?[] _ringMsgIds;
    private ulong _mask;

    private ulong _contiguousWatermark;
    private ulong _maxRingTag;
    private ulong _maxSeenTag;
    private ulong _ackedOnBrokerWatermark;
    private ulong _pendingBatchAckTag;
    private int _pendingBatchAckCount;
    private string? _pendingBatchRepMessageId;

    private int _generation;
    private int _inFlightInGen;
    private bool _resyncPending;
    private bool _hasUnackableGap;
    private ulong _poisonedMinTag;
    private Queue<(ulong DeliveryTag, string MessageId)>? _individualAckQueue;

    private bool _signalPending;
    private bool _flusherTimedWaiting;
    private bool _immediateFlushRequested;
    private bool _stopping;
    private bool _channelDead;

    public ChannelAckBatcher(
        IChannel channel,
        SemaphoreSlim channelOpGate,
        int batchSize,
        TimeSpan flushInterval,
        int prefetchCount,
        ILogger<RabbitMqTransport> logger,
        string transportName,
        string endpointName)
    {
        _channel = channel;
        _channelOpGate = channelOpGate;
        _effectiveBatchSize = Math.Min(batchSize, Math.Max(1, prefetchCount / 2));
        _flushInterval = flushInterval;
        _logger = logger;
        _transportName = transportName;
        _endpointName = endpointName;

        var initialCapacity = (int)Math.Min(
            131_072u,
            BitOperations.RoundUpToPowerOf2((uint)Math.Max(256, prefetchCount * 2)));
        _ring = new byte[initialCapacity];
        _ringMsgIds = new string?[initialCapacity];
        _mask = (ulong)(initialCapacity - 1);

        _flusherTask = Task.Run(FlushLoopAsync, CancellationToken.None);
    }

    public int BeginDelivery(ulong deliveryTag)
    {
        lock (_lock)
        {
            if (deliveryTag > _maxSeenTag)
            {
                _maxSeenTag = deliveryTag;
            }

            _inFlightInGen++;
            return _generation;
        }
    }

    public void RecordAck(ulong deliveryTag, int generation, string messageId)
    {
        var shouldSignal = false;
        lock (_lock)
        {
            if (generation != _generation || _channelDead)
            {
                return;
            }

            if (_inFlightInGen > 0)
            {
                _inFlightInGen--;
            }

            if (_resyncPending)
            {
                (_individualAckQueue ??= new Queue<(ulong, string)>()).Enqueue((deliveryTag, messageId));
                if (_inFlightInGen == 0)
                {
                    CompleteResyncLocked();
                }

                shouldSignal = RequestImmediateSignalLocked();
            }
            else if (_hasUnackableGap && deliveryTag >= _poisonedMinTag)
            {
                (_individualAckQueue ??= new Queue<(ulong, string)>()).Enqueue((deliveryTag, messageId));
                shouldSignal = RequestImmediateSignalLocked();
            }
            else if (deliveryTag > _contiguousWatermark)
            {
                EnsureRingCapacityLocked(deliveryTag);
                var idx = (int)(deliveryTag & _mask);
                _ring[idx] = StateReadyToAck;
                _ringMsgIds[idx] = messageId;
                if (deliveryTag > _maxRingTag)
                {
                    _maxRingTag = deliveryTag;
                }

                AdvanceContiguousLocked();

                if (_pendingBatchAckCount >= _effectiveBatchSize || (_pendingBatchAckCount > 0 && _hasUnackableGap))
                {
                    _immediateFlushRequested = true;
                    shouldSignal = RequestImmediateSignalLocked();
                }
                else if (_pendingBatchAckCount > 0 && !_flusherTimedWaiting)
                {
                    shouldSignal = RequestImmediateSignalLocked();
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
            if (generation != _generation || _channelDead)
            {
                return;
            }

            if (_inFlightInGen > 0)
            {
                _inFlightInGen--;
            }

            if (_resyncPending)
            {
                if (_inFlightInGen == 0)
                {
                    CompleteResyncLocked();
                }

                return;
            }

            if (_hasUnackableGap && deliveryTag >= _poisonedMinTag)
            {
                return;
            }

            if (deliveryTag <= _contiguousWatermark)
            {
                return;
            }

            EnsureRingCapacityLocked(deliveryTag);
            var idx = (int)(deliveryTag & _mask);
            _ring[idx] = StateSettledNonAck;
            _ringMsgIds[idx] = null;
            if (deliveryTag > _maxRingTag)
            {
                _maxRingTag = deliveryTag;
            }

            AdvanceContiguousLocked();

            if (_pendingBatchAckCount >= _effectiveBatchSize || (_pendingBatchAckCount > 0 && _hasUnackableGap))
            {
                _immediateFlushRequested = true;
                shouldSignal = RequestImmediateSignalLocked();
            }
            else if (_pendingBatchAckCount > 0 && !_flusherTimedWaiting)
            {
                shouldSignal = RequestImmediateSignalLocked();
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

            if (generation.HasValue)
            {
                if (generation.Value != _generation)
                {
                    return;
                }

                if (_inFlightInGen > 0)
                {
                    _inFlightInGen--;
                }
            }
            else if (deliveryTag > _maxSeenTag)
            {
                _maxSeenTag = deliveryTag;
            }

            if (_resyncPending)
            {
                if (generation.HasValue && _inFlightInGen == 0)
                {
                    CompleteResyncLocked();
                }

                return;
            }

            if (deliveryTag <= _contiguousWatermark)
            {
                return;
            }

            _hasUnackableGap = true;
            _poisonedMinTag = _poisonedMinTag == 0 ? deliveryTag : Math.Min(_poisonedMinTag, deliveryTag);

            EnsureRingCapacityLocked(deliveryTag);
            var idx = (int)(deliveryTag & _mask);
            _ring[idx] = StateLeftUnacked;
            _ringMsgIds[idx] = null;
            if (deliveryTag > _maxRingTag)
            {
                _maxRingTag = deliveryTag;
            }

            // Drain any higher tags that already completed as ReadyToAck so they ack individually (multiple: false).
            for (var t = _poisonedMinTag + 1; t <= _maxRingTag; t++)
            {
                var tIdx = (int)(t & _mask);
                if (_ring[tIdx] == StateReadyToAck)
                {
                    var msgId = _ringMsgIds[tIdx] ?? string.Empty;
                    _ring[tIdx] = StateEmpty;
                    _ringMsgIds[tIdx] = null;
                    (_individualAckQueue ??= new Queue<(ulong, string)>()).Enqueue((t, msgId));
                }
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
            _inFlightInGen = 0;
            _resyncPending = true;
            _contiguousWatermark = _maxSeenTag;
            _ackedOnBrokerWatermark = _maxSeenTag;
            _pendingBatchAckTag = _maxSeenTag;
            _pendingBatchAckCount = 0;
            _pendingBatchRepMessageId = null;
            _maxRingTag = _maxSeenTag;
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
            _wakeSignal.Dispose();
        }
        catch (TimeoutException)
        {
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
    }

    private void CompleteResyncLocked()
    {
        _resyncPending = false;
        _contiguousWatermark = _maxSeenTag;
        _ackedOnBrokerWatermark = _maxSeenTag;
        _pendingBatchAckTag = _maxSeenTag;
        _pendingBatchAckCount = 0;
        _pendingBatchRepMessageId = null;
        _maxRingTag = _maxSeenTag;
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

            var idx = (int)(next & _mask);
            var state = _ring[idx];
            if (state is not (StateReadyToAck or StateSettledNonAck))
            {
                break;
            }

            var msgId = _ringMsgIds[idx];
            _ring[idx] = StateEmpty;
            _ringMsgIds[idx] = null;
            _contiguousWatermark = next;

            if (state == StateReadyToAck)
            {
                _pendingBatchAckTag = next;
                _pendingBatchAckCount++;
                _pendingBatchRepMessageId = msgId;
            }
        }
    }

    private void EnsureRingCapacityLocked(ulong deliveryTag)
    {
        var needed = deliveryTag - _contiguousWatermark;
        if (needed < (ulong)_ring.Length)
        {
            return;
        }

        var newCap = _ring.Length;
        while ((ulong)newCap <= needed)
        {
            newCap *= 2;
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
            var batchGen = 0;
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
                    hasSingleAck = true;
                }
                else if (_pendingBatchAckCount >= _effectiveBatchSize
                         || (_pendingBatchAckCount > 0 && (flushPartial || _immediateFlushRequested || _stopping || _hasUnackableGap)))
                {
                    batchTag = _pendingBatchAckTag;
                    batchGen = _generation;
                    batchRepMsgId = _pendingBatchRepMessageId ?? string.Empty;
                    _pendingBatchAckCount = 0;
                    _pendingBatchRepMessageId = null;
                    _immediateFlushRequested = false;
                    flushPartial = false;
                }
                else if (_stopping)
                {
                    shouldExit = true;
                }
                else if (_pendingBatchAckCount > 0)
                {
                    waitTimed = true;
                    _flusherTimedWaiting = true;
                }
                else
                {
                    _flusherTimedWaiting = false;
                    flushPartial = false;
                }
            }

            if (shouldExit)
            {
                return;
            }

            if (hasSingleAck)
            {
                await SendAckSafeAsync(singleAck.DeliveryTag, multiple: false, batchGen: null, singleAck.MessageId ?? string.Empty).ConfigureAwait(false);
                continue;
            }

            if (batchTag > 0)
            {
                await SendAckSafeAsync(batchTag, multiple: true, batchGen: batchGen, batchRepMsgId ?? string.Empty).ConfigureAwait(false);
                continue;
            }

            if (waitTimed)
            {
                var signaled = await _wakeSignal.WaitAsync(_flushInterval, CancellationToken.None).ConfigureAwait(false);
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
                await _wakeSignal.WaitAsync(CancellationToken.None).ConfigureAwait(false);
                lock (_lock)
                {
                    _signalPending = false;
                }
            }
        }
    }

    private async Task SendAckSafeAsync(ulong deliveryTag, bool multiple, int? batchGen, string messageId)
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

            if (batchGen.HasValue)
            {
                lock (_lock)
                {
                    if (batchGen.Value == _generation && deliveryTag > _ackedOnBrokerWatermark)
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
            RabbitMqTransportLog.MessageAckFailed(
                _logger,
                _transportName,
                _endpointName,
                messageId,
                ackEx.GetType().FullName ?? ackEx.GetType().Name);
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
