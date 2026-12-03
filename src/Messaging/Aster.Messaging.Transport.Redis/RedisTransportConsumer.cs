using System.Collections.Concurrent;
using System.Threading.Channels;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;

namespace Aster.Messaging.Transport.Redis;

internal sealed class RedisTransportConsumer : ITransportConsumer
{
    private const int DefaultPrefetchCount = 16;

    private readonly RedisTransport _transport;
    private readonly TransportMessageHandler _handler;
    private readonly ILogger<RedisTransport> _logger;
    private readonly TimeProvider _timeProvider;
    private readonly IReadOnlyList<string> _streamKeys;
    private readonly string _endpointStreamKey;
    private readonly string _deadLetterStreamKey;
    private readonly int _prefetchCount;
    private readonly int _concurrencyLimit;

    // Limits how many unread/uncompleted items XREADGROUP can buffer ahead per endpoint.
    private readonly SemaphoreSlim _prefetchSlots;
    private readonly SemaphoreSlim _concurrencyGate;
    private readonly Channel<WorkItem> _workChannel;
    private readonly Channel<WorkItem> _reclaimChannel;
    private readonly ConcurrentDictionary<(string StreamKey, string EntryId), byte> _ownedPendingIds = new();
    private readonly ConcurrentDictionary<Task, byte> _inFlightTasks = new();
    private readonly object _lifecycleLock = new();

    private CancellationTokenSource? _pollCts;
    private CancellationTokenSource? _inFlightCts;
    private Task? _pollTask;
    private Task? _dispatchTask;
    private int _state; // 0 = Created, 1 = Started, 2 = Stopping, 3 = Stopped

    public RedisTransportConsumer(
        RedisTransport transport,
        EndpointDefinition endpoint,
        TransportMessageHandler handler,
        string consumerName,
        IReadOnlyList<string> streamKeys,
        string endpointStreamKey,
        string deadLetterStreamKey,
        ILogger<RedisTransport> logger,
        TimeProvider timeProvider)
    {
        _transport = transport;
        Endpoint = endpoint;
        _handler = handler;
        ConsumerName = consumerName;
        _streamKeys = streamKeys;
        _endpointStreamKey = endpointStreamKey;
        _deadLetterStreamKey = deadLetterStreamKey;
        _logger = logger;
        _timeProvider = timeProvider;

        _prefetchCount = endpoint.PrefetchCount ?? DefaultPrefetchCount;
        _concurrencyLimit = endpoint.ConcurrentMessageLimit ?? 1;
        _prefetchSlots = new SemaphoreSlim(_prefetchCount, _prefetchCount);
        _concurrencyGate = new SemaphoreSlim(_concurrencyLimit, _concurrencyLimit);
        _workChannel = Channel.CreateUnbounded<WorkItem>(new UnboundedChannelOptions
        {
            SingleWriter = true,
            SingleReader = true,
        });
        _reclaimChannel = Channel.CreateUnbounded<WorkItem>(new UnboundedChannelOptions
        {
            SingleWriter = false,
            SingleReader = true,
        });
    }

    public EndpointDefinition Endpoint { get; }

    internal string ConsumerName { get; }

    internal IReadOnlyList<string> StreamKeys => _streamKeys;

    internal bool IsRunning => Volatile.Read(ref _state) == 1;

    public async Task Start(CancellationToken cancellationToken = default)
    {
        _transport.EnsureStartedOrThrow();

        lock (_lifecycleLock)
        {
            if (_state != 0)
            {
                throw new InvalidOperationException("Consumer has already been started or stopped.");
            }

            _state = 1;
            _pollCts = new CancellationTokenSource();
            _inFlightCts = new CancellationTokenSource();
        }

        // Provisioning is idempotent; ensure groups exist before XREADGROUP begins polling.
        await _transport.EnsureEndpointGroupsAsync(Endpoint, cancellationToken).ConfigureAwait(false);

        _pollTask = Task.Run(() => PollLoopAsync(_pollCts!.Token), CancellationToken.None);
        _dispatchTask = Task.Run(() => DispatchLoopAsync(_pollCts!.Token), CancellationToken.None);
    }

    public async Task Stop(CancellationToken cancellationToken = default)
    {
        Task? pollTask;
        Task? dispatchTask;
        CancellationTokenSource? pollCts;
        CancellationTokenSource? inFlightCts;

        lock (_lifecycleLock)
        {
            if (_state >= 2)
            {
                return;
            }

            if (_state == 0)
            {
                _state = 3;
                return;
            }

            _state = 2;
            pollTask = _pollTask;
            dispatchTask = _dispatchTask;
            pollCts = _pollCts;
            inFlightCts = _inFlightCts;
        }

        try
        {
            // Stop polling & prevent unstarted buffered items from beginning execution.
            pollCts?.Cancel();
            inFlightCts?.Cancel();
            _workChannel.Writer.TryComplete();
            _reclaimChannel.Writer.TryComplete();

            if (pollTask is not null)
            {
                await WaitTaskQuietlyAsync(pollTask, cancellationToken).ConfigureAwait(false);
            }

            if (dispatchTask is not null)
            {
                await WaitTaskQuietlyAsync(dispatchTask, cancellationToken).ConfigureAwait(false);
            }

            // Wait for any executing in-flight handler tasks (including async finally cleanup), respecting caller cancellationToken.
            var activeTasks = _inFlightTasks.Keys.ToArray();
            if (activeTasks.Length > 0)
            {
                await WaitTaskQuietlyAsync(Task.WhenAll(activeTasks), cancellationToken).ConfigureAwait(false);
            }
        }
        finally
        {
            // Drop any buffered unstarted items from heartbeat tracking without ACKing so PEL reclaims cleanly.
            _ownedPendingIds.Clear();
            lock (_lifecycleLock)
            {
                _state = 3;
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        await Stop().ConfigureAwait(false);
        _pollCts?.Dispose();
        _inFlightCts?.Dispose();
        _prefetchSlots.Dispose();
        _concurrencyGate.Dispose();
        _transport.UnregisterConsumer(this);
    }

    internal IReadOnlyDictionary<string, List<RedisValue>> SnapshotOwnedIdsByStream()
    {
        if (_ownedPendingIds.IsEmpty)
        {
            return new Dictionary<string, List<RedisValue>>();
        }

        var map = new Dictionary<string, List<RedisValue>>(StringComparer.Ordinal);
        foreach (var pair in _ownedPendingIds.Keys)
        {
            if (!map.TryGetValue(pair.StreamKey, out var list))
            {
                list = [];
                map[pair.StreamKey] = list;
            }

            list.Add(pair.EntryId);
        }

        return map;
    }

    internal void DropOwnedIds(string streamKey, IReadOnlyCollection<RedisValue> deletedOrLostIds)
    {
        foreach (var id in deletedOrLostIds)
        {
            _ownedPendingIds.TryRemove((streamKey, id.ToString()), out _);
        }
    }

    internal bool TryEnqueueReclaimed(
        string streamKey,
        StreamEntry entry,
        int deliveryCount,
        string? deadLetterReason = null)
    {
        if (Volatile.Read(ref _state) != 1)
        {
            return false;
        }

        var entryId = entry.Id.ToString();
        if (!_ownedPendingIds.TryAdd((streamKey, entryId), 0))
        {
            return false;
        }

        if (!_reclaimChannel.Writer.TryWrite(new WorkItem(streamKey, entry, deliveryCount, HoldsPrefetchSlot: false, deadLetterReason)))
        {
            _ownedPendingIds.TryRemove((streamKey, entryId), out _);
            return false;
        }

        return true;
    }

    private async Task PollLoopAsync(CancellationToken pollCt)
    {
        var backoffMs = 0;

        while (!pollCt.IsCancellationRequested)
        {
            if (!_transport.TryGetDatabase(out var db) || db is null)
            {
                await DelaySafeAsync(TimeSpan.FromMilliseconds(50), pollCt).ConfigureAwait(false);
                continue;
            }

            var receivedAny = false;

            for (var i = 0; i < _streamKeys.Count && !pollCt.IsCancellationRequested; i++)
            {
                var streamKey = _streamKeys[i];
                var acquired = 0;

                try
                {
                    await _prefetchSlots.WaitAsync(pollCt).ConfigureAwait(false);
                    acquired = 1;

                    while (acquired < _prefetchCount && _prefetchSlots.Wait(0, pollCt))
                    {
                        acquired++;
                    }
                }
                catch (OperationCanceledException) when (pollCt.IsCancellationRequested)
                {
                    if (acquired > 0)
                    {
                        _prefetchSlots.Release(acquired);
                    }

                    return;
                }

                StreamEntry[] entries = [];
                try
                {
                    entries = await db.StreamReadGroupAsync(
                            streamKey,
                            Endpoint.Name,
                            ConsumerName,
                            StreamPosition.NewMessages,
                            acquired)
                        .ConfigureAwait(false);
                    _transport.ClearConsumerGroupMissing(streamKey, Endpoint.Name);
                }
                catch (OperationCanceledException) when (pollCt.IsCancellationRequested)
                {
                    _prefetchSlots.Release(acquired);
                    return;
                }
                catch (RedisServerException ex) when (StackExchangeRedisDatabasePort.IsNoGroupOrNoKey(ex))
                {
                    _prefetchSlots.Release(acquired);
                    if (_transport.ShouldLogConsumerGroupMissing(streamKey, Endpoint.Name))
                    {
                        RedisTransportLog.ConsumerGroupMissing(_logger, _transport.TransportName, Endpoint.Name);
                    }

                    _transport.ReportConsumerGroupMissing(streamKey, Endpoint.Name);
                    await _transport.TryRecreateConsumerGroupAsync(Endpoint, streamKey, pollCt).ConfigureAwait(false);
                    await DelaySafeAsync(TimeSpan.FromMilliseconds(100), pollCt).ConfigureAwait(false);
                    continue;
                }
                catch (Exception ex) when (ex is RedisConnectionException or RedisTimeoutException or RedisCommandException or RedisException)
                {
                    _prefetchSlots.Release(acquired);
                    RedisTransportLog.ConsumerLoopError(
                        _logger,
                        _transport.TransportName,
                        Endpoint.Name,
                        ex.GetType().FullName ?? ex.GetType().Name);
                    await DelaySafeAsync(TimeSpan.FromMilliseconds(100), pollCt).ConfigureAwait(false);
                    continue;
                }

                var unused = acquired - entries.Length;
                if (unused > 0)
                {
                    _prefetchSlots.Release(unused);
                }

                if (entries.Length > 0)
                {
                    receivedAny = true;
                    for (var j = 0; j < entries.Length; j++)
                    {
                        var entry = entries[j];
                        var entryId = entry.Id.ToString();
                        if (!_ownedPendingIds.TryAdd((streamKey, entryId), 0))
                        {
                            _prefetchSlots.Release();
                            continue;
                        }

                        if (pollCt.IsCancellationRequested ||
                            !_workChannel.Writer.TryWrite(new WorkItem(streamKey, entry, DeliveryCount: 1, HoldsPrefetchSlot: true)))
                        {
                            _ownedPendingIds.TryRemove((streamKey, entryId), out _);
                            _prefetchSlots.Release();
                        }
                    }
                }
            }

            if (receivedAny)
            {
                backoffMs = 0;
                continue;
            }

            backoffMs = backoffMs == 0
                ? 1
                : Math.Min(backoffMs * 2, (int)Math.Max(1, _transport.MaxPollInterval.TotalMilliseconds));

            await DelaySafeAsync(TimeSpan.FromMilliseconds(backoffMs), pollCt).ConfigureAwait(false);
        }
    }

    private async Task DispatchLoopAsync(CancellationToken pollCt)
    {
        var inFlightCt = _inFlightCts!.Token;

        try
        {
            while (!pollCt.IsCancellationRequested)
            {
                WorkItem item;

                if (_reclaimChannel.Reader.TryRead(out var reclaimed))
                {
                    item = reclaimed;
                }
                else if (_workChannel.Reader.TryRead(out var polled))
                {
                    item = polled;
                }
                else
                {
                    // Wait until either channel yields an entry.
                    var readReclaim = _reclaimChannel.Reader.WaitToReadAsync(pollCt).AsTask();
                    var readWork = _workChannel.Reader.WaitToReadAsync(pollCt).AsTask();
                    await Task.WhenAny(readReclaim, readWork).ConfigureAwait(false);
                    continue;
                }

                await _concurrencyGate.WaitAsync(pollCt).ConfigureAwait(false);

                if (pollCt.IsCancellationRequested)
                {
                    _concurrencyGate.Release();
                    break;
                }

                if (_concurrencyLimit == 1)
                {
                    // Preserve strict FIFO execution sequentially without extra Task dispatch overhead.
                    var executionTask = ProcessItemAsync(item, inFlightCt);
                    _inFlightTasks.TryAdd(executionTask, 0);
                    try
                    {
                        await executionTask.ConfigureAwait(false);
                    }
                    finally
                    {
                        _inFlightTasks.TryRemove(executionTask, out _);
                    }
                }
                else
                {
                    _ = SpawnTrackedItem(item, inFlightCt);
                }
            }
        }
        catch (OperationCanceledException) when (pollCt.IsCancellationRequested)
        {
            // Normal shutdown transition.
        }
    }

    private Task SpawnTrackedItem(WorkItem item, CancellationToken inFlightCt)
    {
        Task? tracked = null;
        tracked = Task.Run(async () =>
        {
            try
            {
                await ProcessItemAsync(item, inFlightCt).ConfigureAwait(false);
            }
            finally
            {
                if (tracked is not null)
                {
                    _inFlightTasks.TryRemove(tracked, out _);
                }
            }
        }, CancellationToken.None);

        _inFlightTasks.TryAdd(tracked, 0);
        return tracked;
    }

    private async Task ProcessItemAsync(WorkItem item, CancellationToken inFlightCt)
    {
        var entryId = item.Entry.Id.ToString();
        var settled = false;
        var abandoned = false;
        var messageIdForLog = ExtractMessageIdForLog(item.Entry);

        try
        {
            if (inFlightCt.IsCancellationRequested)
            {
                abandoned = true;
                RedisTransportLog.MessageAbandoned(_logger, _transport.TransportName, Endpoint.Name, messageIdForLog, "stopping");
                return;
            }

            if (!_ownedPendingIds.ContainsKey((item.StreamKey, entryId)))
            {
                abandoned = true;
                RedisTransportLog.MessageAbandoned(_logger, _transport.TransportName, Endpoint.Name, messageIdForLog, "ownership-lost");
                return;
            }

            if (item.DeadLetterReason is { } deadLetterReason)
            {
                await DeadLetterAndAckAsync(
                        item.StreamKey,
                        item.Entry,
                        messageIdForLog,
                        deadLetterReason,
                        exceptionType: null,
                        inFlightCt)
                    .ConfigureAwait(false);
                settled = true;
                return;
            }

            TransportMessage transportMessage;
            try
            {
                var mapped = RedisEnvelopeMapper.FromStreamEntry(item.Entry, _transport.MaxMessageBytes);
                messageIdForLog = RedisTransportLog.SanitizeForLog(mapped.Envelope.MessageId);
                transportMessage = new TransportMessage(
                    mapped.Envelope,
                    _transport.TransportName,
                    Endpoint.Name,
                    item.DeliveryCount)
                {
                    ReplyTo = mapped.ReplyTo,
                    InReplyTo = mapped.InReplyTo,
                };
            }
            catch (MessageRejectedException ex)
            {
                await DeadLetterAndAckAsync(
                        item.StreamKey,
                        item.Entry,
                        messageIdForLog,
                        "rejected",
                        ex.GetType().FullName,
                        inFlightCt)
                    .ConfigureAwait(false);
                settled = true;
                return;
            }

            try
            {
                await _handler(transportMessage, inFlightCt).ConfigureAwait(false);

                if (_transport.TestHooks?.BeforeAck is { } beforeAck)
                {
                    await beforeAck(transportMessage.Envelope.MessageId).ConfigureAwait(false);
                }

                await AckMessageAsync(item.StreamKey, item.Entry.Id, messageIdForLog).ConfigureAwait(false);
                settled = true;
            }
            catch (SimulatedCrashException)
            {
                abandoned = true;
                RedisTransportLog.MessageAbandoned(_logger, _transport.TransportName, Endpoint.Name, messageIdForLog, "simulated-crash");
            }
            catch (OperationCanceledException) when (inFlightCt.IsCancellationRequested)
            {
                abandoned = true;
                RedisTransportLog.MessageAbandoned(_logger, _transport.TransportName, Endpoint.Name, messageIdForLog, "stop-cancelled");
            }
            catch (MessageRejectedException ex)
            {
                await DeadLetterAndAckAsync(
                        item.StreamKey,
                        item.Entry,
                        messageIdForLog,
                        "rejected",
                        ex.GetType().FullName,
                        inFlightCt)
                    .ConfigureAwait(false);
                settled = true;
            }
            catch (Exception ex)
            {
                await DeadLetterAndAckAsync(
                        item.StreamKey,
                        item.Entry,
                        messageIdForLog,
                        "consumer-faulted",
                        ex.GetType().FullName,
                        inFlightCt)
                    .ConfigureAwait(false);
                settled = true;
            }
        }
        catch (SimulatedCrashException)
        {
            abandoned = true;
            RedisTransportLog.MessageAbandoned(_logger, _transport.TransportName, Endpoint.Name, messageIdForLog, "simulated-crash");
        }
        catch (OperationCanceledException) when (inFlightCt.IsCancellationRequested)
        {
            abandoned = true;
            RedisTransportLog.MessageAbandoned(_logger, _transport.TransportName, Endpoint.Name, messageIdForLog, "stop-cancelled");
        }
        finally
        {
            if (settled || abandoned)
            {
                _ownedPendingIds.TryRemove((item.StreamKey, entryId), out _);
            }

            if (settled)
            {
                _transport.ClearKnownDeliveryCount(item.StreamKey, entryId);
            }

            if (item.HoldsPrefetchSlot)
            {
                try
                {
                    _prefetchSlots.Release();
                }
                catch (ObjectDisposedException)
                {
                    // Consumer was disposed after Stop(cancellationToken) timed out on an uncooperative handler.
                }
            }

            try
            {
                _concurrencyGate.Release();
            }
            catch (ObjectDisposedException)
            {
                // Consumer was disposed after Stop(cancellationToken) timed out on an uncooperative handler.
            }
        }
    }

    private async Task AckMessageAsync(string streamKey, RedisValue entryId, string messageIdForLog)
    {
        if (!_transport.TryGetDatabase(out var db) || db is null)
        {
            return;
        }

        try
        {
            await db.StreamAcknowledgeAsync(streamKey, Endpoint.Name, entryId).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            RedisTransportLog.AckFailed(
                _logger,
                _transport.TransportName,
                Endpoint.Name,
                messageIdForLog,
                ex.GetType().FullName ?? ex.GetType().Name);
        }
    }

    private async Task DeadLetterAndAckAsync(
        string streamKey,
        StreamEntry entry,
        string messageIdForLog,
        string reason,
        string? exceptionType,
        CancellationToken inFlightCt)
    {
        var dlqEntries = RedisEnvelopeMapper.CreateDeadLetterEntries(
            entry,
            reason,
            exceptionType,
            streamKey,
            entry.Id.ToString());

        var delayMs = 1_000;
        var markedBlocked = false;

        try
        {
            while (true)
            {
                inFlightCt.ThrowIfCancellationRequested();

                if (!_transport.TryGetDatabase(out var db) || db is null)
                {
                    if (!markedBlocked)
                    {
                        _transport.IncrementDlqBlocked();
                        markedBlocked = true;
                    }

                    await Task.Delay(TimeSpan.FromMilliseconds(delayMs), _timeProvider, inFlightCt).ConfigureAwait(false);
                    delayMs = Math.Min(delayMs * 2, 30_000);
                    continue;
                }

                try
                {
                    if (_transport.TestHooks?.BeforeDeadLetterAdd is { } beforeDlq)
                    {
                        await beforeDlq().ConfigureAwait(false);
                    }

                    await db.StreamAddAsync(_deadLetterStreamKey, dlqEntries).ConfigureAwait(false);
                    if (_transport.DeadLetterMaxLength is { } maxDlq)
                    {
                        try
                        {
                            await db.StreamTrimAsync(_deadLetterStreamKey, maxDlq, useApproximateMaxLength: true)
                                .ConfigureAwait(false);
                        }
                        catch (OperationCanceledException) when (inFlightCt.IsCancellationRequested)
                        {
                            throw;
                        }
                        catch (Exception trimEx)
                        {
                            // XADD already succeeded; never retry XADD (which would duplicate DLQ entry) when best-effort XTRIM fails.
                            RedisTransportLog.DeadLetterTrimFailed(
                                _logger,
                                _transport.TransportName,
                                Endpoint.Name,
                                trimEx.GetType().FullName ?? trimEx.GetType().Name);
                        }
                    }

                    if (markedBlocked)
                    {
                        _transport.DecrementDlqBlocked();
                        markedBlocked = false;
                    }

                    RedisTransportLog.MessageDeadLettered(
                        _logger,
                        _transport.TransportName,
                        Endpoint.Name,
                        messageIdForLog,
                        reason,
                        exceptionType);

                    break;
                }
                catch (SimulatedCrashException)
                {
                    throw;
                }
                catch (OperationCanceledException) when (inFlightCt.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    if (!markedBlocked)
                    {
                        _transport.IncrementDlqBlocked();
                        markedBlocked = true;
                    }

                    RedisTransportLog.DeadLetterWriteFailed(
                        _logger,
                        _transport.TransportName,
                        Endpoint.Name,
                        messageIdForLog,
                        ex.GetType().FullName ?? ex.GetType().Name);

                    await Task.Delay(TimeSpan.FromMilliseconds(delayMs), _timeProvider, inFlightCt).ConfigureAwait(false);
                    delayMs = Math.Min(delayMs * 2, 30_000);
                }
            }
        }
        finally
        {
            if (markedBlocked)
            {
                _transport.DecrementDlqBlocked();
            }
        }

        if (_transport.TestHooks?.BeforeAck is { } beforeAck)
        {
            await beforeAck(messageIdForLog).ConfigureAwait(false);
        }

        await AckMessageAsync(streamKey, entry.Id, messageIdForLog).ConfigureAwait(false);
    }

    private async Task DelaySafeAsync(TimeSpan delay, CancellationToken ct)
    {
        try
        {
            await Task.Delay(delay, _timeProvider, ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Expected on Stop.
        }
    }

    private static async Task WaitTaskQuietlyAsync(Task task, CancellationToken ct)
    {
        try
        {
            if (ct.CanBeCanceled)
            {
                await task.WaitAsync(ct).ConfigureAwait(false);
            }
            else
            {
                await task.ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
            // Expected during cancellation.
        }
    }

    private static string ExtractMessageIdForLog(StreamEntry entry)
    {
        var values = entry.Values;
        if (values is not null)
        {
            for (var i = 0; i < values.Length; i++)
            {
                if (values[i].Name == "id" && !values[i].Value.IsNull)
                {
                    return RedisTransportLog.SanitizeForLog(values[i].Value.ToString());
                }
            }
        }

        return RedisTransportLog.SanitizeForLog(entry.Id.ToString());
    }

    private readonly record struct WorkItem(
        string StreamKey,
        StreamEntry Entry,
        int DeliveryCount,
        bool HoldsPrefetchSlot,
        string? DeadLetterReason = null);
}
