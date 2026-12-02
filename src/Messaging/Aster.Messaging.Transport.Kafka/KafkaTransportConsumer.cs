using System.Collections.Concurrent;
using Confluent.Kafka;
using Microsoft.Extensions.Logging;

namespace Aster.Messaging.Transport.Kafka;

/// <summary>
/// Per-endpoint Kafka consumer running a dedicated long-running poll thread, dispatching per-partition
/// workers with bounded concurrency, cooperative-sticky rebalance handling, and explicit at-least-once offset commits.
/// </summary>
internal sealed class KafkaTransportConsumer : ITransportConsumer
{
    private enum ConsumerState
    {
        Created = 0,
        Started = 1,
        Stopping = 2,
        Stopped = 3,
        Disposed = 4,
    }

    private static readonly TimeSpan PollTimeout = TimeSpan.FromMilliseconds(50);
    private static readonly TimeSpan RevokeDrainTimeout = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan CommitStopTimeout = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan InitialRecoveryBackoff = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan MaxRecoveryBackoff = TimeSpan.FromSeconds(30);

    private readonly KafkaTransport _transport;
    private readonly TransportMessageHandler _handler;
    private readonly ILogger<KafkaTransport> _logger;
    private readonly string _consumerGroupId;
    private readonly string[] _subscribedTopics;
    private readonly SemaphoreSlim _concurrencyGate;
    private readonly ConcurrentDictionary<TopicPartition, PartitionWorker> _workers = new();
    private readonly ConcurrentQueue<Action<IKafkaConsumerPort>> _pollCommands = new();
    private readonly KafkaConsumerDiagnostics _diagnostics = new();
    private readonly object _gate = new();
    private readonly object _commitGate = new();
    private readonly CancellationTokenSource _pollCts = new();
    private readonly CancellationTokenSource _inFlightCts = new();

    private ConsumerState _state = ConsumerState.Created;
    private IKafkaConsumerPort? _consumerPort;
    private Task? _pollTask;
    private int _blockedPartitionCount;
    private bool _consumerFatalFaulted;
    private long _pollThreadId = -1;

    public KafkaTransportConsumer(
        KafkaTransport transport,
        EndpointDefinition endpoint,
        TransportMessageHandler handler,
        ILogger<KafkaTransport> logger)
    {
        _transport = transport;
        Endpoint = endpoint;
        _handler = handler;
        _logger = logger;
        _consumerGroupId = KafkaValidation.FormatConsumerGroupId(transport.ConsumerGroupPrefix, endpoint.Name);
        _concurrencyGate = new SemaphoreSlim(endpoint.ConcurrentMessageLimit ?? 1, endpoint.ConcurrentMessageLimit ?? 1);

        var topics = new HashSet<string>(StringComparer.Ordinal) { endpoint.Name };
        foreach (var contract in endpoint.MessageTypes)
        {
            topics.Add(KafkaValidation.FormatContractTopicName(contract.Name, contract.Version));
        }

        _subscribedTopics = topics.ToArray();
    }

    public EndpointDefinition Endpoint { get; }

    public bool HasBlockedPartitions => Volatile.Read(ref _blockedPartitionCount) > 0;

    public bool IsFatalFaulted => Volatile.Read(ref _consumerFatalFaulted);

    internal long PollThreadIdForTest => Interlocked.Read(ref _pollThreadId);

    public Task Start(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();

        lock (_gate)
        {
            if (_state != ConsumerState.Created)
            {
                throw new InvalidOperationException($"Consumer for endpoint '{Endpoint.Name}' has already been started or stopped.");
            }

            _state = ConsumerState.Started;

            // In Background startup mode before initial metadata succeeds, OnBrokerConnected() will attach and start polling.
            if (!_transport.IsMetadataReady)
            {
                return Task.CompletedTask;
            }

            StartPollingLocked();
        }

        return Task.CompletedTask;
    }

    internal void OnBrokerConnected()
    {
        lock (_gate)
        {
            if (_state != ConsumerState.Started || _pollTask is not null)
            {
                return;
            }

            StartPollingLocked();
        }
    }

    internal void BeginStopping()
    {
        lock (_gate)
        {
            if (_state == ConsumerState.Created)
            {
                _state = ConsumerState.Stopped;
                return;
            }

            if (_state == ConsumerState.Started)
            {
                _state = ConsumerState.Stopping;
            }
        }

        foreach (var worker in _workers.Values)
        {
            worker.BeginStopping();
        }

        CancelSafe(_pollCts);
    }

    /// <summary>
    /// Cancels the token of every in-flight handler (transport dispose path); the handlers are abandoned, so their
    /// offsets are never stored and the records are redelivered after restart.
    /// </summary>
    internal void AbortInFlight()
    {
        CancelSafe(_inFlightCts);
        foreach (var worker in _workers.Values)
        {
            worker.AbortInFlight();
        }
    }

    internal Task CommitNowAsync()
    {
        IKafkaConsumerPort? port;
        lock (_gate)
        {
            if (_state != ConsumerState.Started || _consumerPort is null)
            {
                return Task.CompletedTask;
            }

            port = _consumerPort;
        }

        var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        _pollCommands.Enqueue(c =>
        {
            try
            {
                List<TopicPartitionOffset> committed;
                lock (_commitGate)
                {
                    committed = c.Commit();
                }

                NotifySyncCommitted(committed);
                tcs.TrySetResult();
            }
            catch (KafkaException ex) when (ex.Error.Code == ErrorCode.Local_NoOffset)
            {
                tcs.TrySetResult();
            }
            catch (Exception ex)
            {
                tcs.TrySetException(ex);
            }
        });

        // If called from outside the poll loop, wait for the poll iteration to execute Commit().
        if (Environment.CurrentManagedThreadId == Interlocked.Read(ref _pollThreadId))
        {
            lock (_commitGate)
            {
                try
                {
                    NotifySyncCommitted(port.Commit());
                }
                catch (KafkaException ex) when (ex.Error.Code == ErrorCode.Local_NoOffset)
                {
                }
            }

            tcs.TrySetResult();
        }

        return tcs.Task.WaitAsync(CommitStopTimeout);
    }

    public async Task Stop(CancellationToken cancellationToken = default)
    {
        Task? pollTask;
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
            pollTask = _pollTask;
        }

        foreach (var worker in _workers.Values)
        {
            worker.BeginStopping();
        }

        CancelSafe(_pollCts);

        if (pollTask is not null)
        {
            try
            {
                await pollTask.ConfigureAwait(false);
            }
            catch
            {
                // Poll loop handles shutdown cancellation internally.
            }
        }

        await DrainWorkersAsync(forceCancelImmediately: false, cancellationToken).ConfigureAwait(false);

        var skipCommit = _transport.TestHooks?.SkipFinalCommit == true;
        CloseAndDisposeConsumerPort(commitBeforeClose: !skipCommit, closeCleanly: !skipCommit);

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
        Task? pollTask;
        bool shouldTearDown;
        lock (_gate)
        {
            if (_state == ConsumerState.Disposed)
            {
                return;
            }

            shouldTearDown = _state is ConsumerState.Started or ConsumerState.Stopping;
            _state = ConsumerState.Disposed;
            pollTask = _pollTask;
        }

        if (shouldTearDown)
        {
            foreach (var worker in _workers.Values)
            {
                worker.BeginStopping();
            }

            CancelSafe(_pollCts);

            if (pollTask is not null)
            {
                try
                {
                    await pollTask.ConfigureAwait(false);
                }
                catch
                {
                }
            }

            // Dispose aborts in-flight handlers immediately while waiting for async finally cleanup (§8.3).
            await DrainWorkersAsync(forceCancelImmediately: true, CancellationToken.None).ConfigureAwait(false);

            var skipCommit = _transport.TestHooks?.SkipFinalCommit == true;
            CloseAndDisposeConsumerPort(commitBeforeClose: false, closeCleanly: !skipCommit);
        }

        foreach (var worker in _workers.Values)
        {
            worker.Dispose();
        }

        _pollCts.Dispose();
        _inFlightCts.Dispose();
        _concurrencyGate.Dispose();
    }

    private void StartPollingLocked()
    {
        _consumerPort = CreateConsumerPort();
        _consumerPort.Subscribe(_subscribedTopics);
        _pollTask = Task.Factory.StartNew(
            PollLoopEntry,
            CancellationToken.None,
            TaskCreationOptions.LongRunning,
            TaskScheduler.Default);
    }

    private IKafkaConsumerPort CreateConsumerPort()
    {
        var config = _transport.BuildEndpointConsumerConfig(_consumerGroupId);
        return _transport.PortFactory.CreateConsumer(
            config,
            error => HandleConsumerError(error),
            log => _transport.HandleClientLog(log),
            OnPartitionsAssigned,
            OnPartitionsRevoked,
            OnPartitionsLost,
            OnOffsetsCommitted);
    }

    private void PollLoopEntry()
    {
        Interlocked.Exchange(ref _pollThreadId, Environment.CurrentManagedThreadId);
        var backoff = InitialRecoveryBackoff;
        var diagInterval = TimeSpan.FromSeconds(5);
        var lastDiagTimestamp = _transport.TimeProvider.GetTimestamp();

        try
        {
            while (!_pollCts.IsCancellationRequested)
            {
                if (_logger.IsEnabled(LogLevel.Debug)
                    && _transport.TimeProvider.GetElapsedTime(lastDiagTimestamp) >= diagInterval)
                {
                    lastDiagTimestamp = _transport.TimeProvider.GetTimestamp();
                    EmitConsumerDiagnostics();
                }

                IKafkaConsumerPort? port;
                lock (_gate)
                {
                    if (_state != ConsumerState.Started)
                    {
                        break;
                    }

                    port = _consumerPort;
                }

                if (port is null)
                {
                    if (!TryRecreateConsumerPort(ref backoff))
                    {
                        break;
                    }

                    continue;
                }

                DrainPollCommands(port);

                ConsumeResult<byte[]?, byte[]>? result;
                try
                {
                    result = port.Consume(PollTimeout);
                }
                catch (OperationCanceledException) when (_pollCts.IsCancellationRequested)
                {
                    break;
                }
                catch (ConsumeException ex)
                {
                    _transport.RecordClientError("consumer:" + Endpoint.Name, ex.Error);
                    if (ex.Error.IsFatal)
                    {
                        Volatile.Write(ref _consumerFatalFaulted, true);
                        ResetBrokenConsumerPort(port);
                        if (!TryRecreateConsumerPort(ref backoff))
                        {
                            break;
                        }
                    }

                    continue;
                }
                catch (KafkaException ex)
                {
                    _transport.RecordClientError("consumer:" + Endpoint.Name, ex.Error);
                    if (ex.Error.IsFatal)
                    {
                        Volatile.Write(ref _consumerFatalFaulted, true);
                        ResetBrokenConsumerPort(port);
                        if (!TryRecreateConsumerPort(ref backoff))
                        {
                            break;
                        }
                    }

                    continue;
                }
                catch (ObjectDisposedException)
                {
                    break;
                }

                if (Volatile.Read(ref _consumerFatalFaulted))
                {
                    Volatile.Write(ref _consumerFatalFaulted, false);
                    backoff = InitialRecoveryBackoff;
                }

                if (result is null)
                {
                    _diagnostics.RecordEmptyPoll();
                    continue;
                }

                if (result.IsPartitionEOF)
                {
                    _diagnostics.RecordEofPoll();
                    continue;
                }

                _diagnostics.RecordConsumed();
                _transport.RecordHealthyTraffic();
                DispatchResult(result);
            }
        }
        finally
        {
            Interlocked.Exchange(ref _pollThreadId, -1);
            if (_logger.IsEnabled(LogLevel.Debug))
            {
                try
                {
                    EmitConsumerDiagnostics();
                }
                catch
                {
                    // Best-effort diagnostics on poll loop exit.
                }
            }
        }
    }

    private void EmitConsumerDiagnostics()
    {
        var snap = _diagnostics.GetSnapshot();
        KafkaTransportLog.ConsumerDiagnostics(
            _logger,
            _transport.TransportName,
            Endpoint.Name,
            snap.Consumed,
            snap.EmptyPolls,
            snap.EofPolls,
            snap.Accepted,
            snap.Rejected,
            snap.RejectGuard,
            snap.RejectBlocked,
            snap.RejectOverflow,
            snap.RejectInactive,
            snap.SeekAttempts,
            snap.SeekSuccesses,
            snap.SeekFailures,
            snap.NativePauses,
            snap.PollPauses,
            snap.ReconcilePauses,
            snap.NativeResumes,
            snap.AssignedResumes,
            snap.ReconcileResumes,
            snap.StoredOffsets);
    }

    private void DrainPollCommands(IKafkaConsumerPort port)
    {
        while (_pollCommands.TryDequeue(out var cmd))
        {
            try
            {
                cmd(port);
            }
            catch
            {
                // Individual commands handle/propagate their own exceptions or log on commit/seek failure.
            }
        }
    }

    private bool TryRecreateConsumerPort(ref TimeSpan backoff)
    {
        while (!_pollCts.IsCancellationRequested)
        {
            try
            {
                Task.Delay(backoff, _transport.TimeProvider, _pollCts.Token).GetAwaiter().GetResult();
            }
            catch (OperationCanceledException)
            {
                return false;
            }

            if (_pollCts.IsCancellationRequested)
            {
                return false;
            }

            try
            {
                var nextPort = CreateConsumerPort();
                nextPort.Subscribe(_subscribedTopics);
                lock (_gate)
                {
                    if (_state != ConsumerState.Started)
                    {
                        nextPort.Dispose();
                        return false;
                    }

                    _consumerPort = nextPort;
                }

                Volatile.Write(ref _consumerFatalFaulted, false);
                KafkaTransportLog.ConsumerRecovered(_logger, _transport.TransportName, Endpoint.Name);
                backoff = InitialRecoveryBackoff;
                return true;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                backoff = NextBackoff(backoff, MaxRecoveryBackoff);
            }
        }

        return false;
    }

    private void ResetBrokenConsumerPort(IKafkaConsumerPort broken)
    {
        lock (_gate)
        {
            if (ReferenceEquals(_consumerPort, broken))
            {
                _consumerPort = null;
            }
        }

        foreach (var worker in _workers.Values)
        {
            worker.OnLost();
        }

        try
        {
            broken.Dispose();
        }
        catch
        {
        }
    }

    private void DispatchResult(ConsumeResult<byte[]?, byte[]> result)
    {
        if (_pollCts.IsCancellationRequested)
        {
            return;
        }

        var worker = GetOrCreateWorker(result.TopicPartition);
        worker.TryAccept(result);
    }

    private PartitionWorker GetOrCreateWorker(TopicPartition tp) =>
        _workers.GetOrAdd(tp, key => new PartitionWorker(
            key,
            _transport.TransportName,
            Endpoint.Name,
            _handler,
            _transport.GetProducerPort,
            _transport.GetAdminPort(),
            _concurrencyGate,
            _transport.CreateTopics,
            _transport.TimeProvider,
            _logger,
            EnqueuePause,
            EnqueueResume,
            EnqueueSeek,
            StoreOffsetDirect,
            OnWorkerBlockedChanged,
            _transport.TestHooks,
            _consumerGroupId,
            _transport.DefaultPartitionCount,
            _transport.ReplicationFactor,
            _transport.MaxMessageBytes,
            _transport.PartitionQueueCapacity,
            seekWithCompletion: ExecuteSeek,
            recordClientError: RecordConsumerClientError,
            diagnostics: _diagnostics,
            transportStopToken: _inFlightCts.Token));

    private void EnqueuePause(TopicPartition tp) => TryOnCurrentPort(p =>
    {
        _diagnostics.RecordNativePause();
        p.Pause([tp]);
    });

    private void EnqueueResume(TopicPartition tp) => TryOnCurrentPort(p =>
    {
        _diagnostics.RecordNativeResume();
        p.Resume([tp]);
    });

    private void EnqueueSeek(TopicPartitionOffset tpo) => ExecuteSeek(tpo, onExecuted: null);

    private void ExecuteSeek(TopicPartitionOffset tpo, Action<bool>? onExecuted)
    {
        if (Environment.CurrentManagedThreadId == Interlocked.Read(ref _pollThreadId))
        {
            TrySeekOnCurrentPort(tpo, onExecuted);
            return;
        }

        _pollCommands.Enqueue(p =>
        {
            _diagnostics.RecordSeekAttempt();
            var succeeded = false;
            try
            {
                p.Seek(tpo);
                succeeded = true;
                _diagnostics.RecordSeekSuccess();
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                _diagnostics.RecordSeekFailure();
                RecordConsumerClientError(KafkaErrorMapper.ExtractError(ex));
            }
            finally
            {
                onExecuted?.Invoke(succeeded);
            }
        });
    }

    private void TrySeekOnCurrentPort(TopicPartitionOffset tpo, Action<bool>? onExecuted)
    {
        _diagnostics.RecordSeekAttempt();
        IKafkaConsumerPort? port;
        lock (_gate)
        {
            port = _consumerPort;
        }

        if (port is null)
        {
            _diagnostics.RecordSeekFailure();
            RecordConsumerClientError(new Error(ErrorCode.Local_State));
            onExecuted?.Invoke(false);
            return;
        }

        var succeeded = false;
        try
        {
            port.Seek(tpo);
            succeeded = true;
            _diagnostics.RecordSeekSuccess();
        }
        catch (Exception ex) when (ex is not OperationCanceledException)
        {
            _diagnostics.RecordSeekFailure();
            RecordConsumerClientError(KafkaErrorMapper.ExtractError(ex));
        }
        finally
        {
            onExecuted?.Invoke(succeeded);
        }
    }

    private void RecordConsumerClientError(Error error) =>
        _transport.RecordClientError("consumer:" + Endpoint.Name, error);

    private void StoreOffsetDirect(long epoch, TopicPartitionOffset tpo)
    {
        _ = epoch;
        IKafkaConsumerPort? port;
        lock (_gate)
        {
            port = _consumerPort;
        }

        if (port is null)
        {
            return;
        }

        lock (_commitGate)
        {
            try
            {
                port.StoreOffset(tpo);
                _diagnostics.RecordStoreOffset();
            }
            catch (ObjectDisposedException)
            {
            }
            catch (KafkaException)
            {
            }
        }
    }

    private void TryOnCurrentPort(Action<IKafkaConsumerPort> action)
    {
        IKafkaConsumerPort? port;
        lock (_gate)
        {
            port = _consumerPort;
        }

        if (port is null)
        {
            return;
        }

        try
        {
            action(port);
        }
        catch
        {
        }
    }

    private void OnWorkerBlockedChanged(bool blocked)
    {
        if (blocked)
        {
            Interlocked.Increment(ref _blockedPartitionCount);
        }
        else
        {
            var current = Interlocked.Decrement(ref _blockedPartitionCount);
            if (current < 0)
            {
                Interlocked.Exchange(ref _blockedPartitionCount, 0);
            }
        }
    }

    private void OnPartitionsAssigned(List<TopicPartition> partitions)
    {
        foreach (var tp in partitions)
        {
            var worker = GetOrCreateWorker(tp);
            worker.OnAssigned();
        }

        if (partitions.Count > 0)
        {
            TryOnCurrentPort(p =>
            {
                _diagnostics.RecordAssignedResume();
                _diagnostics.RecordNativeResume();
                p.Resume(partitions);
            });
        }

        var pairs = partitions.Select(p => (p.Topic, p.Partition.Value)).ToArray();
        KafkaTransportLog.RebalanceEvent(_logger, _transport.TransportName, Endpoint.Name, "assigned", pairs.Length);
        _transport.TestHooks?.OnRebalance?.Invoke(new KafkaRebalanceEvent("assigned", pairs));
    }

    private void OnPartitionsRevoked(List<TopicPartitionOffset> partitions)
    {
        var pairs = partitions.Select(p => (p.Topic, p.Partition.Value)).ToArray();
        KafkaTransportLog.RebalanceEvent(_logger, _transport.TransportName, Endpoint.Name, "revoked", pairs.Length);
        // Raise OnRebalance BEFORE waiting so tests can observe revocation while holding in-flight handlers (§R1.5 Q2.3).
        _transport.TestHooks?.OnRebalance?.Invoke(new KafkaRebalanceEvent("revoked", pairs));

        var workers = new List<PartitionWorker>(partitions.Count);
        foreach (var tpo in partitions)
        {
            if (_workers.TryGetValue(tpo.TopicPartition, out var worker))
            {
                workers.Add(worker);
            }
        }

        var timedOutCount = 0;
        if (workers.Count > 0)
        {
            var drainTasks = new Task<bool>[workers.Count];
            for (var i = 0; i < workers.Count; i++)
            {
                drainTasks[i] = workers[i].OnRevokedAsync(RevokeDrainTimeout);
            }

            var results = Task.WhenAll(drainTasks).GetAwaiter().GetResult();
            for (var i = 0; i < results.Length; i++)
            {
                if (!results[i])
                {
                    timedOutCount++;
                }
            }
        }

        if (timedOutCount > 0)
        {
            KafkaTransportLog.RebalanceRevokeDrainTimedOut(_logger, _transport.TransportName, Endpoint.Name, timedOutCount);
        }

        if (_transport.TestHooks?.SkipFinalCommit != true && _consumerPort is { } port)
        {
            CommitStoredOffsetsSafe(port);
        }
    }

    private void OnPartitionsLost(List<TopicPartitionOffset> partitions)
    {
        var pairs = partitions.Select(p => (p.Topic, p.Partition.Value)).ToArray();
        KafkaTransportLog.RebalanceEvent(_logger, _transport.TransportName, Endpoint.Name, "lost", pairs.Length);

        foreach (var tpo in partitions)
        {
            if (_workers.TryGetValue(tpo.TopicPartition, out var worker))
            {
                worker.OnLost();
            }
        }

        _transport.TestHooks?.OnRebalance?.Invoke(new KafkaRebalanceEvent("lost", pairs));
    }

    private void OnOffsetsCommitted(CommittedOffsets committed)
    {
        if (committed.Error is not null && committed.Error.Code != ErrorCode.NoError)
        {
            if (committed.Error.Code != ErrorCode.Local_NoOffset)
            {
                KafkaTransportLog.OffsetCommitFailed(_logger, _transport.TransportName, Endpoint.Name, committed.Error.Code);
            }

            return;
        }

        if (_transport.TestHooks?.OnOffsetsCommitted is { } hook && committed.Offsets is { Count: > 0 })
        {
            var list = committed.Offsets
                .Where(o => o.Error is null || o.Error.Code == ErrorCode.NoError)
                .Where(o => o.Offset.Value >= 0)
                .Select(o => (o.Topic, o.Partition.Value, o.Offset.Value))
                .ToArray();

            if (list.Length > 0)
            {
                hook(list);
            }
        }
    }

    /// <summary>
    /// librdkafka raises the offset-commit callback only for automatic/async commits; a synchronous <c>Commit()</c>
    /// returns the committed offsets instead, so the test hook is raised here for those.
    /// </summary>
    private void NotifySyncCommitted(List<TopicPartitionOffset>? committed)
    {
        if (_transport.TestHooks?.OnOffsetsCommitted is not { } hook || committed is null || committed.Count == 0)
        {
            return;
        }

        var list = committed
            .Where(static o => o.Offset.Value >= 0)
            .Select(static o => (o.Topic, o.Partition.Value, o.Offset.Value))
            .ToArray();

        if (list.Length > 0)
        {
            hook(list);
        }
    }

    private void HandleConsumerError(Error error)
    {
        _transport.RecordClientError("consumer:" + Endpoint.Name, error);
        if (error.IsFatal)
        {
            Volatile.Write(ref _consumerFatalFaulted, true);
        }
    }

    private async Task DrainWorkersAsync(bool forceCancelImmediately, CancellationToken cancellationToken)
    {
        var workers = _workers.Values.ToArray();
        if (workers.Length == 0)
        {
            return;
        }

        if (forceCancelImmediately)
        {
            CancelSafe(_inFlightCts);
            foreach (var w in workers)
            {
                w.AbortInFlight();
            }
        }

        var drainTasks = workers.Select(w => w.WaitForInFlightAsync(TimeSpan.FromMinutes(1))).ToArray();
        var all = Task.WhenAll(drainTasks);
        if (all.IsCompleted)
        {
            return;
        }

        if (!forceCancelImmediately && cancellationToken.CanBeCanceled)
        {
            using var reg = cancellationToken.Register(static state =>
            {
                var self = (KafkaTransportConsumer)state!;
                CancelSafe(self._inFlightCts);
                foreach (var w in self._workers.Values)
                {
                    w.AbortInFlight();
                }
            }, this);
        }

        try
        {
            await all.ConfigureAwait(false);
        }
        catch
        {
            // Workers log and absorb internal shutdown exceptions cleanly.
        }
    }

    private void CommitStoredOffsetsSafe(IKafkaConsumerPort port)
    {
        lock (_commitGate)
        {
            try
            {
                var commitTask = Task.Run(() => port.Commit(), CancellationToken.None);
                NotifySyncCommitted(commitTask.WaitAsync(CommitStopTimeout).GetAwaiter().GetResult());
            }
            catch (KafkaException ex) when (ex.Error.Code == ErrorCode.Local_NoOffset)
            {
            }
            catch (KafkaException ex)
            {
                KafkaTransportLog.OffsetCommitFailed(_logger, _transport.TransportName, Endpoint.Name, ex.Error.Code);
            }
            catch (TimeoutException)
            {
                KafkaTransportLog.OffsetCommitFailed(_logger, _transport.TransportName, Endpoint.Name, ErrorCode.Local_TimedOut);
            }
            catch
            {
            }
        }
    }

    private void CloseAndDisposeConsumerPort(bool commitBeforeClose, bool closeCleanly)
    {
        IKafkaConsumerPort? port;
        lock (_gate)
        {
            port = _consumerPort;
            _consumerPort = null;
        }

        if (port is null)
        {
            return;
        }

        if (commitBeforeClose)
        {
            CommitStoredOffsetsSafe(port);
        }

        if (closeCleanly)
        {
            try
            {
                var closeTask = Task.Run(() => port.Close(), CancellationToken.None);
                closeTask.WaitAsync(CommitStopTimeout).GetAwaiter().GetResult();
            }
            catch
            {
            }
        }

        try
        {
            port.Dispose();
        }
        catch
        {
        }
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
