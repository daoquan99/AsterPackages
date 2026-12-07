using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Data.Common;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.IO;
using System.Net.Sockets;
using System.Reflection;
using Aster.Messaging.Transport;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace Aster.Messaging.Persistence.EntityFrameworkCore;

internal sealed class OutboxDispatcherTestHooks
{
    public Func<ClaimedOutboxDelivery, CancellationToken, Task>? BeforeMarkPublished { get; set; }

    public Func<IReadOnlyList<OutboxLeaseRef>, Task>? BeforeBatchMark { get; set; }

    public Action<Guid>? OnItemStarted { get; set; }

    public Func<ClaimedOutboxDelivery, CancellationToken, Task>? BeforePermitAcquire { get; set; }

    public int? BatchMarkFlushThreshold { get; set; }
}

internal sealed class OutboxDispatcher : BackgroundService
{
    private const int MaxErrorLength = 4000;
    private const int BatchMarkFlushThreshold = 100;
    private const int MaxAtomicBatchMarkChunkSize = 500;

    private static readonly TimeSpan ShutdownReleaseTimeout = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan CompletionTimeout = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan MarkInitialRetryDelay = TimeSpan.FromMilliseconds(100);
    private static readonly TimeSpan MarkMaxRetryDelay = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan MinMarkAttemptTimeout = TimeSpan.FromMilliseconds(250);
    private const double MarkRetryJitterFactor = 0.2;
    private static readonly TimeSpan CircuitInitialBackoff = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan CircuitMaxBackoff = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan DefaultLeaseSafetyMargin = TimeSpan.FromSeconds(2);
    private static readonly TimeSpan MinBatchLeaseSafetyMargin = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan MinStatisticsInterval = TimeSpan.FromSeconds(5);

    /// <summary>
    /// Upper bound for one statistics refresh query (same default as <c>AsterOutboxHealthCheckOptions.QueryTimeout</c>);
    /// never exceeds the minimum <see cref="OutboxDispatcherOptions.StatisticsInterval"/>.
    /// </summary>
    internal static readonly TimeSpan StatisticsRefreshTimeout = TimeSpan.FromSeconds(5);

    private readonly IOutboxStore _store;
    private readonly ITransportEnvelopePublisher _publisher;
    private readonly IMessagingTopology _topology;
    private readonly IMessageBusState _busState;
    private readonly OutboxDispatcherOptions _options;
    private readonly ILogger<OutboxDispatcher> _logger;
    private readonly TimeProvider _timeProvider;
    private readonly OutboxDispatcherTestHooks? _testHooks;
    private readonly IMessageContractRegistry? _contractRegistry;
    private readonly IOutboxAdmin? _outboxAdmin;
    private readonly OutboxDispatcherTelemetry _telemetry;
    private readonly bool _ownsTelemetry;
    private readonly HashSet<string> _knownTransports;
    private readonly FrozenSet<string> _endpointNames;
    private readonly FrozenSet<Assembly> _userAssemblies;
    private readonly ConcurrentDictionary<string, string?> _messagingSystems = new(StringComparer.OrdinalIgnoreCase);

    private volatile StatisticsSnapshot? _statisticsSnapshot;
    private bool _lastRunHitTransportUnavailable;
    private bool _capabilitiesValidated;
    private int _loggedMissingBatchStore;
    private long _passNumber;

    public OutboxDispatcher(
        IOutboxStore store,
        ITransportEnvelopePublisher publisher,
        IMessagingTopology topology,
        IMessageBusState busState,
        IOptions<OutboxDispatcherOptions> options,
        ILogger<OutboxDispatcher>? logger = null,
        TimeProvider? timeProvider = null,
        OutboxDispatcherTestHooks? testHooks = null,
        IMessageContractRegistry? contractRegistry = null,
        IOutboxAdmin? outboxAdmin = null,
        OutboxDispatcherTelemetry? telemetry = null)
    {
        ArgumentNullException.ThrowIfNull(store);
        ArgumentNullException.ThrowIfNull(publisher);
        ArgumentNullException.ThrowIfNull(topology);
        ArgumentNullException.ThrowIfNull(busState);
        ArgumentNullException.ThrowIfNull(options);

        _store = store;
        _publisher = publisher;
        _topology = topology;
        _busState = busState;
        _options = options.Value;
        _logger = logger ?? NullLogger<OutboxDispatcher>.Instance;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _testHooks = testHooks;
        _contractRegistry = contractRegistry;
        _outboxAdmin = outboxAdmin ?? (store as IOutboxAdmin);
        if (telemetry is not null)
        {
            _telemetry = telemetry;
            _ownsTelemetry = false;
        }
        else
        {
            _telemetry = new OutboxDispatcherTelemetry();
            _ownsTelemetry = true;
        }

        _telemetry.RegisterStatisticsProvider(GetStatisticsSnapshotForGauge);

        _knownTransports = new HashSet<string>(topology.Transports, StringComparer.OrdinalIgnoreCase);
        _endpointNames = topology.Endpoints.Select(e => e.Name).ToFrozenSet(StringComparer.Ordinal);
        _userAssemblies = topology.EndpointConsumers.Values.Select(t => t.Assembly).ToFrozenSet();
    }

    internal Func<ClaimedOutboxDelivery, CancellationToken, Task>? BeforeMarkPublished { get; set; }

    internal bool LastRunHitTransportUnavailable => _lastRunHitTransportUnavailable;

    public override Task StartAsync(CancellationToken cancellationToken)
    {
        ValidateOptions(_options);
        if (_options.Enabled && _busState.IsStarted)
        {
            ValidateTransportCapabilities();
        }

        return base.StartAsync(cancellationToken);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!_options.Enabled)
        {
            OutboxDispatcherLog.DispatcherDisabled(_logger);
            return;
        }

        try
        {
            await _busState.WhenStarted(stoppingToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            return;
        }

        ValidateTransportCapabilities();

        if (_options.MaxPublishConcurrency > 1 && _store is IOutboxBatchStore)
        {
            OutboxDispatcherLog.PublishConcurrencyEnabled(_logger, _options.MaxPublishConcurrency);
        }

        var circuitBackoff = CircuitInitialBackoff;
        var storeBackoff = CircuitInitialBackoff;
        var hasRefreshedStats = false;
        var lastStatsRefresh = _timeProvider.GetTimestamp();

        while (!stoppingToken.IsCancellationRequested)
        {
            if (_options.StatisticsInterval > TimeSpan.Zero
                && _outboxAdmin is not null
                && (!hasRefreshedStats || _timeProvider.GetElapsedTime(lastStatsRefresh) >= _options.StatisticsInterval))
            {
                await RefreshStatisticsAsync(stoppingToken).ConfigureAwait(false);
                hasRefreshedStats = true;
                lastStatsRefresh = _timeProvider.GetTimestamp();
            }

            int processed;
            try
            {
                _lastRunHitTransportUnavailable = false;
                processed = await RunOnceAsync(stoppingToken).ConfigureAwait(false);
                storeBackoff = CircuitInitialBackoff;
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                var delay = storeBackoff;
                storeBackoff = NextBackoff(storeBackoff);
                OutboxDispatcherLog.StoreError(_logger, FormatSafeError(ex), (long)delay.TotalMilliseconds);

                if (!await DelaySafeAsync(delay, stoppingToken).ConfigureAwait(false))
                {
                    break;
                }

                continue;
            }

            if (_lastRunHitTransportUnavailable)
            {
                var delay = circuitBackoff;
                circuitBackoff = NextBackoff(circuitBackoff);
                if (!await DelaySafeAsync(delay, stoppingToken).ConfigureAwait(false))
                {
                    break;
                }

                continue;
            }

            circuitBackoff = CircuitInitialBackoff;

            if (processed == 0)
            {
                if (!await DelaySafeAsync(_options.PollInterval, stoppingToken).ConfigureAwait(false))
                {
                    break;
                }
            }
        }
    }

    internal async Task<int> RunOnceAsync(CancellationToken cancellationToken)
    {
        _lastRunHitTransportUnavailable = false;

        if (!_busState.IsStarted)
        {
            _lastRunHitTransportUnavailable = true;
            return 0;
        }

        ValidateTransportCapabilities();

        var transports = _topology.Transports;
        if (transports.Count == 0)
        {
            return 0;
        }

        var batchStartTimestamp = _timeProvider.GetTimestamp();
        var passNumber = Interlocked.Increment(ref _passNumber);

        if (_options.MaxPublishConcurrency > 1)
        {
            if (_store is IOutboxBatchStore batchStore)
            {
                return await RunConcurrentOnceAsync(batchStore, transports, batchStartTimestamp, passNumber, cancellationToken).ConfigureAwait(false);
            }

            if (Interlocked.Exchange(ref _loggedMissingBatchStore, 1) == 0)
            {
                OutboxDispatcherLog.MissingBatchStoreFallback(_logger, _options.MaxPublishConcurrency);
            }
        }

        var claimStart = _timeProvider.GetTimestamp();
        var batch = await _store.Claim(_options.BatchSize, _options.LeaseDuration, transports, cancellationToken).ConfigureAwait(false);
        var claimTicks = _timeProvider.GetTimestamp() - claimStart;
        if (batch.Count == 0)
        {
            return 0;
        }

        return await RunSequentialOnceAsync(batch, batchStartTimestamp, claimTicks, passNumber, cancellationToken).ConfigureAwait(false);
    }

    private async Task<int> RunSequentialOnceAsync(
        IReadOnlyList<ClaimedOutboxDelivery> batch,
        long batchStartTimestamp,
        long claimTicks,
        long passNumber,
        CancellationToken cancellationToken)
    {

        var safetyMargin = ComputeLeaseSafetyMargin(_options.LeaseDuration, _options.PublishTimeout);
        var processed = 0;
        var nextUnprocessedIndex = 0;
        long publishTicks = 0;
        long markTicks = 0;
        long releaseTicks = 0;
        var publishCalls = 0;

        try
        {
            for (var i = 0; i < batch.Count; i++)
            {
                var delivery = batch[i];

                if (cancellationToken.IsCancellationRequested)
                {
                    break;
                }

                var elapsed = _timeProvider.GetElapsedTime(batchStartTimestamp);
                if (elapsed + _options.PublishTimeout >= _options.LeaseDuration - safetyMargin)
                {
                    OutboxDispatcherLog.LeaseBudgetExhausted(_logger, (long)elapsed.TotalMilliseconds, batch.Count - i);
                    break;
                }

                if (!_knownTransports.Contains(delivery.TransportName))
                {
                    // Foreign transport: never dead-letter, just release lease without attempt penalty.
                    nextUnprocessedIndex = i + 1;
                    using var releaseCts = new CancellationTokenSource(CompletionTimeout);
                    var (releaseOutcome, releaseError) = await ReleaseSingleSafeAsync(delivery, releaseCts.Token).ConfigureAwait(false);
                    var foreignTags = BuildTelemetryTags(delivery, isParsed: false, isSend: false, targetEndpoint: null, validEnvelope: false);
                    RecordDispatchedOutcome(releaseOutcome, foreignTags, releaseError);
                    continue;
                }

                var isParsed = TryParseDestination(delivery.Destination, out var isSend, out var targetEndpoint);
                var validEnvelope = IsStructurallyValidEnvelope(delivery.Envelope);
                var tags = BuildTelemetryTags(delivery, isParsed, isSend, targetEndpoint, validEnvelope);

                using var dispatchScope = _telemetry.StartDispatch(
                    delivery,
                    tags.TransportTag,
                    tags.DestinationTag,
                    tags.ContractTag,
                    tags.EndpointTag,
                    tags.MessagingSystem);

                if (delivery.AttemptCount > _options.MaxAttempts)
                {
                    nextUnprocessedIndex = i + 1;
                    OutboxDispatcherTelemetry.SetError(dispatchScope.Activity);
                    await RecordDeadLetterOutcomeAsync(delivery, "max-attempts-exceeded", tags, publishError: null, cancellationToken).ConfigureAwait(false);
                    processed++;
                    continue;
                }

                if (!isParsed || !validEnvelope)
                {
                    nextUnprocessedIndex = i + 1;
                    OutboxDispatcherTelemetry.SetError(dispatchScope.Activity);
                    await RecordDeadLetterOutcomeAsync(delivery, "invalid-envelope", tags, publishError: null, cancellationToken).ConfigureAwait(false);
                    processed++;
                    continue;
                }

                TransportPublishResult result;
                using var timeoutCts = new CancellationTokenSource(_options.PublishTimeout, _timeProvider);
                using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCts.Token);

                try
                {
                    publishCalls++;
                    var pubStart = _timeProvider.GetTimestamp();
                    try
                    {
                        result = isSend
                            ? await _publisher.Send(delivery.TransportName, targetEndpoint!, delivery.Envelope, linkedCts.Token).ConfigureAwait(false)
                            : await _publisher.Publish(delivery.TransportName, delivery.Envelope, linkedCts.Token).ConfigureAwait(false);
                    }
                    finally
                    {
                        publishTicks += _timeProvider.GetTimestamp() - pubStart;
                    }
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    break;
                }
                catch (OperationCanceledException ex) when (timeoutCts.IsCancellationRequested)
                {
                    _lastRunHitTransportUnavailable = true;
                    OutboxDispatcherTelemetry.SetError(dispatchScope.Activity, ex);
                    OutboxDispatcherLog.TransportUnavailable(_logger, delivery.TransportName, "PublishTimeout", batch.Count - i, (long)CircuitInitialBackoff.TotalMilliseconds);
                    break;
                }
                catch (ArgumentException ex)
                {
                    nextUnprocessedIndex = i + 1;
                    OutboxDispatcherTelemetry.SetError(dispatchScope.Activity, ex);
                    await RecordDeadLetterOutcomeAsync(delivery, FormatSafeError(ex), tags, ex, cancellationToken).ConfigureAwait(false);
                    processed++;
                    continue;
                }
                catch (MessageRejectedException ex)
                {
                    nextUnprocessedIndex = i + 1;
                    OutboxDispatcherTelemetry.SetError(dispatchScope.Activity, ex);
                    await RecordDeadLetterOutcomeAsync(delivery, FormatSafeError(ex), tags, ex, cancellationToken).ConfigureAwait(false);
                    processed++;
                    continue;
                }
                catch (Exception ex) when (IsTransportUnavailable(ex))
                {
                    _lastRunHitTransportUnavailable = true;
                    OutboxDispatcherTelemetry.SetError(dispatchScope.Activity, ex);
                    OutboxDispatcherLog.TransportUnavailable(_logger, delivery.TransportName, FormatSafeError(ex), batch.Count - i, (long)CircuitInitialBackoff.TotalMilliseconds);
                    break;
                }
                catch (Exception ex)
                {
                    nextUnprocessedIndex = i + 1;
                    OutboxDispatcherTelemetry.SetError(dispatchScope.Activity, ex);
                    await RecordFailureOutcomeAsync(delivery, FormatSafeError(ex), tags, ex, cancellationToken).ConfigureAwait(false);
                    processed++;
                    continue;
                }

                nextUnprocessedIndex = i + 1;

                if (result.Confirmed && result.Routed)
                {
                    var beforeMark = BeforeMarkPublished ?? _testHooks?.BeforeMarkPublished;
                    if (beforeMark is not null)
                    {
                        await beforeMark(delivery, cancellationToken).ConfigureAwait(false);
                    }

                    var (succeeded, marked, failureReason, failureException, elapsedMarkTicks, hadUnknownOutcome) = await ExecuteMarkWithRetryAsync(
                        batchStartTimestamp,
                        safetyMargin,
                        kind: "single",
                        ct => _store.MarkPublished(delivery.DeliveryId, delivery.LeaseToken, ct),
                        cancellationToken).ConfigureAwait(false);
                    markTicks += elapsedMarkTicks;

                    if (succeeded)
                    {
                        if (!marked)
                        {
                            if (hadUnknownOutcome)
                            {
                                OutboxDispatcherLog.MarkOutcomeUnknown(_logger, delivery.DeliveryId, delivery.TransportName, nameof(IOutboxStore.MarkPublished));
                                RecordDispatchedOutcome("mark_outcome_unknown", tags, error: null);
                            }
                            else
                            {
                                OutboxDispatcherLog.LeaseLost(_logger, delivery.DeliveryId, delivery.TransportName, nameof(IOutboxStore.MarkPublished));
                                RecordDispatchedOutcome("lease_lost", tags, error: null);
                            }
                        }
                        else
                        {
                            RecordDispatchedOutcome("published", tags, error: null);
                        }
                    }
                    else
                    {
                        // Confirmed by transport; never Reschedule on SQL failure. Let lease expire (at-least-once duplicate, never loss).
                        OutboxDispatcherLog.MarkPublishedFailed(_logger, delivery.DeliveryId, delivery.TransportName, failureReason!, FormatSafeError(failureException!));
                        OutboxDispatcherTelemetry.SetError(dispatchScope.Activity, failureException);
                        RecordDispatchedOutcome("completion_failed", tags, failureException);
                    }

                    processed++;
                }
                else if (!result.Routed)
                {
                    OutboxDispatcherTelemetry.SetError(dispatchScope.Activity);
                    await RecordFailureOutcomeAsync(delivery, "TransportPublishResult:Unroutable", tags, publishError: null, cancellationToken).ConfigureAwait(false);
                    processed++;
                }
                else
                {
                    OutboxDispatcherTelemetry.SetError(dispatchScope.Activity);
                    await RecordFailureOutcomeAsync(delivery, "TransportPublishResult:NotConfirmed", tags, publishError: null, cancellationToken).ConfigureAwait(false);
                    processed++;
                }
            }
        }
        finally
        {
            if (nextUnprocessedIndex < batch.Count)
            {
                var releaseStart = _timeProvider.GetTimestamp();
                await ReleaseRemainingAsync(batch, nextUnprocessedIndex).ConfigureAwait(false);
                releaseTicks = _timeProvider.GetTimestamp() - releaseStart;
            }

            if (_logger.IsEnabled(LogLevel.Debug))
            {
                LogPassDiagnostics(passNumber, 1, batch.Count, processed, publishCalls, claimTicks, publishTicks, markTicks, releaseTicks, _timeProvider.GetTimestamp() - batchStartTimestamp);
            }
        }

        return processed;
    }

    private async Task<int> RunConcurrentOnceAsync(
        IOutboxBatchStore batchStore,
        IReadOnlyList<string> transports,
        long batchStartTimestamp,
        long passNumber,
        CancellationToken cancellationToken)
    {
        var claimStart = _timeProvider.GetTimestamp();
        var batch = await _store.Claim(_options.BatchSize, _options.LeaseDuration, transports, cancellationToken).ConfigureAwait(false);
        var claimTicks = _timeProvider.GetTimestamp() - claimStart;
        if (batch.Count == 0)
        {
            return 0;
        }

        var safetyMargin = ComputeBatchLeaseSafetyMargin(_options.LeaseDuration);
        var entries = new DeliveryEntry[batch.Count];
        var itemStates = new int[batch.Count]; // 0 = Unstarted/NeedsRelease, 1 = Completed/AlreadyHandled
        var publishableByTransport = new Dictionary<string, List<DeliveryEntry>>(StringComparer.OrdinalIgnoreCase);
        var processed = 0;
        long releaseTicks = 0;
        ConcurrentRunContext? diagCtx = null;

        try
        {
            // Step 2 (§4.3): Sequential scan in claim order for foreign transports, exceeded attempts, and malformed items.
            for (var i = 0; i < batch.Count; i++)
            {
                if (cancellationToken.IsCancellationRequested)
                {
                    break;
                }

                var delivery = batch[i];
                if (!_knownTransports.Contains(delivery.TransportName))
                {
                    itemStates[i] = 1;
                    using var releaseCts = new CancellationTokenSource(CompletionTimeout);
                    var (releaseOutcome, releaseError) = await ReleaseSingleSafeAsync(delivery, releaseCts.Token).ConfigureAwait(false);
                    var foreignTags = BuildTelemetryTags(delivery, isParsed: false, isSend: false, targetEndpoint: null, validEnvelope: false);
                    RecordDispatchedOutcome(releaseOutcome, foreignTags, releaseError);
                    continue;
                }

                var isParsed = TryParseDestination(delivery.Destination, out var isSend, out var targetEndpoint);
                var validEnvelope = IsStructurallyValidEnvelope(delivery.Envelope);
                var tags = BuildTelemetryTags(delivery, isParsed, isSend, targetEndpoint, validEnvelope);

                if (delivery.AttemptCount > _options.MaxAttempts)
                {
                    itemStates[i] = 1;
                    using var scope = _telemetry.StartDispatch(delivery, tags.TransportTag, tags.DestinationTag, tags.ContractTag, tags.EndpointTag, tags.MessagingSystem);
                    OutboxDispatcherTelemetry.SetError(scope.Activity);
                    await RecordDeadLetterOutcomeAsync(delivery, "max-attempts-exceeded", tags, publishError: null, cancellationToken).ConfigureAwait(false);
                    processed++;
                    continue;
                }

                if (!isParsed || !validEnvelope)
                {
                    itemStates[i] = 1;
                    using var scope = _telemetry.StartDispatch(delivery, tags.TransportTag, tags.DestinationTag, tags.ContractTag, tags.EndpointTag, tags.MessagingSystem);
                    OutboxDispatcherTelemetry.SetError(scope.Activity);
                    await RecordDeadLetterOutcomeAsync(delivery, "invalid-envelope", tags, publishError: null, cancellationToken).ConfigureAwait(false);
                    processed++;
                    continue;
                }

                var entry = new DeliveryEntry(i, delivery, isSend, targetEndpoint, tags);
                entries[i] = entry;
                if (!publishableByTransport.TryGetValue(delivery.TransportName, out var list))
                {
                    list = [];
                    publishableByTransport[delivery.TransportName] = list;
                }

                list.Add(entry);
            }

            if (publishableByTransport.Count > 0 && !cancellationToken.IsCancellationRequested)
            {
                var concurrency = _options.MaxPublishConcurrency;
                var batchPublisher = _publisher as ITransportEnvelopeBatchPublisher;
                using var permitReservationGate = new SemaphoreSlim(1, 1);
                using var inFlightPermits = new SemaphoreSlim(concurrency, concurrency);
                using var haltCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                using var markGate = new SemaphoreSlim(1, 1);
                var ctx = new ConcurrentRunContext(
                    batchStore,
                    concurrency,
                    permitReservationGate,
                    inFlightPermits,
                    haltCts,
                    batchStartTimestamp,
                    safetyMargin,
                    itemStates,
                    markGate,
                    [],
                    cancellationToken);
                diagCtx = ctx;

                try
                {
                    var workers = new List<Task>();
                    foreach (var kvp in publishableByTransport)
                    {
                        var transportName = kvp.Key;
                        var items = kvp.Value;

                        if (batchPublisher is not null && batchPublisher.SupportsNativeBatch(transportName))
                        {
                            workers.Add(Task.Run(() => RunNativeBatchTransportAsync(transportName, items, batchPublisher, ctx), CancellationToken.None));
                        }
                        else
                        {
                            var lanes = GroupIntoLanes(items);
                            var workerCount = Math.Min(concurrency, lanes.Count);
                            var nextLaneIndex = -1;
                            for (var w = 0; w < workerCount; w++)
                            {
                                workers.Add(Task.Run(async () =>
                                {
                                    while (!ctx.HaltCts.IsCancellationRequested)
                                    {
                                        var idx = Interlocked.Increment(ref nextLaneIndex);
                                        if (idx >= lanes.Count)
                                        {
                                            break;
                                        }

                                        await RunKeyLaneAsync(lanes[idx], ctx).ConfigureAwait(false);
                                    }
                                }, CancellationToken.None));
                            }
                        }
                    }

                    await Task.WhenAll(workers).ConfigureAwait(false);
                }
                finally
                {
                    await FlushMarkBufferAsync(ctx).ConfigureAwait(false);
                }

                // Count completed processed outcomes accurately (all items marked 1 during step 3, including flushed/lost/failed).
                processed = CountProcessedPublishable(entries, itemStates, processed);
            }
        }
        finally
        {
            var releaseStart = _timeProvider.GetTimestamp();
            await ReleaseRemainingMarkedZeroAsync(batch, entries, itemStates).ConfigureAwait(false);
            releaseTicks = _timeProvider.GetTimestamp() - releaseStart;

            if (_logger.IsEnabled(LogLevel.Debug))
            {
                LogPassDiagnostics(
                    passNumber,
                    _options.MaxPublishConcurrency,
                    batch.Count,
                    processed,
                    diagCtx?.ChunkCount ?? 0,
                    claimTicks,
                    diagCtx?.PublishTicks ?? 0,
                    diagCtx?.MarkTicks ?? 0,
                    releaseTicks,
                    _timeProvider.GetTimestamp() - batchStartTimestamp);
            }
        }

        return processed;
    }

    private async Task RunNativeBatchTransportAsync(
        string transportName,
        List<DeliveryEntry> items,
        ITransportEnvelopeBatchPublisher batchPublisher,
        ConcurrentRunContext ctx)
    {
        // Do not cap native batch chunks by MaxPublishConcurrency (a batch of 100 would fracture into 13 sequential round-trips);
        // cap at TransportBatch.MaxItems and clamp permit reservation to Concurrency so large chunks never deadlock on C permits.
        const int chunkLimit = TransportBatch.MaxItems;
        var failedKeys = new HashSet<string>(StringComparer.Ordinal);
        var offset = 0;

        try
        {
            while (offset < items.Count && !ctx.HaltCts.IsCancellationRequested)
            {
                var chunk = new List<DeliveryEntry>(Math.Min(chunkLimit, items.Count - offset));
                while (offset < items.Count && chunk.Count < chunkLimit)
                {
                    var candidate = items[offset++];
                    if (candidate.Delivery.Envelope.PartitionKey is { } pk && failedKeys.Contains(pk))
                    {
                        // Prior item on this PartitionKey failed; leave subsequent ones unstarted to be released cleanly (R10-1).
                        continue;
                    }

                    chunk.Add(candidate);
                }

                if (chunk.Count == 0)
                {
                    continue;
                }

                if (_testHooks?.BeforePermitAcquire is { } beforeAcquire)
                {
                    try
                    {
                        await beforeAcquire(chunk[0].Delivery, ctx.HaltCts.Token).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (ctx.HaltCts.IsCancellationRequested)
                    {
                        break;
                    }
                }

                var permitsNeeded = Math.Min(chunk.Count, ctx.Concurrency);
                var permitsAcquired = await TryAcquirePermitsAsync(permitsNeeded, ctx.PermitReservationGate, ctx.InFlightPermits, ctx.HaltCts.Token).ConfigureAwait(false);
                if (permitsAcquired == 0)
                {
                    break;
                }

                List<List<ConfirmedMarkEntry>>? pendingFlushes = null;
                List<DeferredFailureAction>? pendingFailures = null;
                var permitsReleased = false;
                try
                {
                    try
                    {
                        if (ctx.HaltCts.IsCancellationRequested)
                        {
                            break;
                        }

                        var elapsed = _timeProvider.GetElapsedTime(ctx.BatchStartTimestamp);
                        if (elapsed + _options.PublishTimeout >= _options.LeaseDuration - ctx.SafetyMargin)
                        {
                            ctx.LogLeaseBudgetExhaustedOnce(_logger, (long)elapsed.TotalMilliseconds, items.Count - offset + chunk.Count);
                            CancelHaltSafe(ctx.HaltCts);
                            break;
                        }

                        var transportItems = new TransportBatchItem[chunk.Count];
                        var scopes = new OutboxDispatcherTelemetry.DispatchActivityScope[chunk.Count];
                        var scopeDisposeStartIndex = 0;

                        try
                        {
                            for (var k = 0; k < chunk.Count; k++)
                            {
                                var entry = chunk[k];
                                _testHooks?.OnItemStarted?.Invoke(entry.Delivery.DeliveryId);
                                transportItems[k] = new TransportBatchItem(entry.Delivery.Envelope, entry.IsSend ? entry.TargetEndpoint : null);

                                var prevActivity = Activity.Current;
                                if (prevActivity is not null)
                                {
                                    Activity.Current = null;
                                }

                                try
                                {
                                    scopes[k] = _telemetry.StartDispatch(
                                        entry.Delivery,
                                        entry.Tags.TransportTag,
                                        entry.Tags.DestinationTag,
                                        entry.Tags.ContractTag,
                                        entry.Tags.EndpointTag,
                                        entry.Tags.MessagingSystem);
                                }
                                finally
                                {
                                    if (prevActivity is not null)
                                    {
                                        Activity.Current = prevActivity;
                                    }
                                }
                            }

                            IReadOnlyList<TransportBatchResult>? batchResults = null;
                            Exception? batchFailure = null;
                            var cancelledByHost = false;
                            var timedOut = false;

                            using var timeoutCts = new CancellationTokenSource(_options.PublishTimeout, _timeProvider);
                            using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(ctx.HostCancellationToken, timeoutCts.Token);
                            try
                            {
                                ctx.IncrementChunkCount();
                                var pubStart = _timeProvider.GetTimestamp();
                                try
                                {
                                    batchResults = await batchPublisher.PublishBatch(transportName, transportItems, linkedCts.Token).ConfigureAwait(false);
                                }
                                finally
                                {
                                    ctx.AddPublishTicks(_timeProvider.GetTimestamp() - pubStart);
                                }
                            }
                            catch (OperationCanceledException) when (ctx.HostCancellationToken.IsCancellationRequested)
                            {
                                cancelledByHost = true;
                            }
                            catch (OperationCanceledException ex) when (timeoutCts.IsCancellationRequested)
                            {
                                timedOut = true;
                                batchFailure = ex;
                            }
                            catch (Exception ex)
                            {
                                batchFailure = ex;
                            }
                            finally
                            {
                                _telemetry.RecordBatchSize(chunk.Count, chunk[0].Tags.TransportTag, chunk[0].Tags.MessagingSystem);
                            }

                            if (cancelledByHost)
                            {
                                CancelHaltSafe(ctx.HaltCts);
                                break;
                            }

                            if (timedOut || (batchFailure is not null && IsTransportUnavailableError(batchFailure)))
                            {
                                _lastRunHitTransportUnavailable = true;
                                CancelHaltSafe(ctx.HaltCts);
                                var errorCode = timedOut ? "PublishTimeout" : FormatSafeError(batchFailure!);
                                OutboxDispatcherLog.TransportUnavailable(_logger, transportName, errorCode, items.Count - offset + chunk.Count, (long)CircuitInitialBackoff.TotalMilliseconds);
                                for (var k = 0; k < scopes.Length; k++)
                                {
                                    OutboxDispatcherTelemetry.SetError(scopes[k].Activity, batchFailure);
                                }

                                break;
                            }

                            if (batchFailure is not null)
                            {
                                for (var k = 0; k < chunk.Count; k++)
                                {
                                    using var scope = scopes[k];
                                    scopeDisposeStartIndex = k + 1;
                                    var classified = await HandleClassifiedOutcomeAsync(chunk[k], result: null, error: batchFailure, scope, ctx, failedKeys).ConfigureAwait(false);
                                    if (classified.PendingFlush is not null)
                                    {
                                        (pendingFlushes ??= []).Add(classified.PendingFlush);
                                    }

                                    if (classified.Failure.Kind != DeferredFailureKind.None)
                                    {
                                        (pendingFailures ??= []).Add(classified.Failure);
                                    }
                                }
                            }
                            else
                            {
                                var actualCount = batchResults?.Count ?? 0;
                                if (actualCount != chunk.Count)
                                {
                                    _lastRunHitTransportUnavailable = true;
                                    CancelHaltSafe(ctx.HaltCts);
                                    OutboxDispatcherLog.BatchResultCountMismatch(_logger, transportName, chunk.Count, actualCount);
                                    for (var k = 0; k < scopes.Length; k++)
                                    {
                                        OutboxDispatcherTelemetry.SetError(scopes[k].Activity);
                                    }

                                    break;
                                }

                                string? chunkUnavailableErrorCode = null;
                                var chunkUnavailableCount = 0;
                                for (var k = 0; k < actualCount; k++)
                                {
                                    var candidate = batchResults![k];
                                    if (candidate is null)
                                    {
                                        chunkUnavailableCount++;
                                        chunkUnavailableErrorCode ??= typeof(TransportUnavailableException).FullName!;
                                    }
                                    else if (candidate.Error is { } itemErr && IsTransportUnavailableError(itemErr))
                                    {
                                        chunkUnavailableCount++;
                                        chunkUnavailableErrorCode ??= itemErr is TimeoutException or OperationCanceledException
                                            ? "PublishTimeout"
                                            : FormatSafeError(itemErr);
                                    }
                                }

                                if (chunkUnavailableCount > 0)
                                {
                                    _lastRunHitTransportUnavailable = true;
                                    CancelHaltSafe(ctx.HaltCts);
                                    OutboxDispatcherLog.TransportUnavailable(
                                        _logger,
                                        transportName,
                                        chunkUnavailableErrorCode!,
                                        chunkUnavailableCount + (items.Count - offset),
                                        (long)CircuitInitialBackoff.TotalMilliseconds);
                                }

                                for (var k = 0; k < chunk.Count; k++)
                                {
                                    using var scope = scopes[k];
                                    scopeDisposeStartIndex = k + 1;
                                    var itemResult = batchResults![k];
                                    if (itemResult is null)
                                    {
                                        OutboxDispatcherTelemetry.SetError(scope.Activity);
                                        RecordFailedKey(failedKeys, chunk[k].Delivery);
                                        continue;
                                    }

                                    var classified = await HandleClassifiedOutcomeAsync(
                                        chunk[k],
                                        itemResult.Result,
                                        itemResult.Error,
                                        scope,
                                        ctx,
                                        failedKeys,
                                        suppressTransportUnavailableLog: true).ConfigureAwait(false);
                                    if (classified.PendingFlush is not null)
                                    {
                                        (pendingFlushes ??= []).Add(classified.PendingFlush);
                                    }

                                    if (classified.Failure.Kind != DeferredFailureKind.None)
                                    {
                                        (pendingFailures ??= []).Add(classified.Failure);
                                    }
                                }
                            }
                        }
                        finally
                        {
                            for (var s = scopeDisposeStartIndex; s < scopes.Length; s++)
                            {
                                scopes[s].Dispose();
                            }
                        }
                    }
                    finally
                    {
                        // Release publish permits before any DB completion I/O (mark flush, reschedule, or dead-letter)
                        // so unrelated transports and lanes never suffer head-of-line stalling behind SQL retries.
                        ctx.InFlightPermits.Release(permitsAcquired);
                        permitsReleased = true;
                    }

                    if (pendingFlushes is not null)
                    {
                        var flushesToRun = pendingFlushes;
                        pendingFlushes = null;
                        await FlushPendingMarkBatchesAsync(ctx.BatchStore, flushesToRun, ctx).ConfigureAwait(false);
                    }

                    if (pendingFailures is not null)
                    {
                        var failuresToRun = pendingFailures;
                        pendingFailures = null;
                        await FlushPendingFailuresAsync(failuresToRun, ctx).ConfigureAwait(false);
                    }
                }
                finally
                {
                    if (!permitsReleased)
                    {
                        ctx.InFlightPermits.Release(permitsAcquired);
                    }

                    // Guarantee confirmed batches already popped from ctx.MarkBuffer are never orphaned
                    // even if a subsequent item inside the same chunk threw an unhandled exception.
                    if (pendingFlushes is not null)
                    {
                        await FlushPendingMarkBatchesAsync(ctx.BatchStore, pendingFlushes, ctx).ConfigureAwait(false);
                    }

                    // Ensure already-attempted failed items in the same chunk still record their failure
                    // (Reschedule / MarkDeadLettered) rather than falling back to ReleaseLease without attempt accounting.
                    // On host shutdown (HostCancellationToken cancelled), skip failure persistence so shutdown is not
                    // stalled on store writes; ItemStates[index] is already 1, so failed items are left to lease expiry
                    // (preserving AttemptCount rather than releasing their lease).
                    if (pendingFailures is not null && !ctx.HostCancellationToken.IsCancellationRequested)
                    {
                        await FlushPendingFailuresAsync(pendingFailures, ctx, calledFromFinally: true).ConfigureAwait(false);
                    }
                }
            }
        }
        catch
        {
            CancelHaltSafe(ctx.HaltCts);
            throw;
        }
    }

    private async Task RunKeyLaneAsync(List<DeliveryEntry> lane, ConcurrentRunContext ctx)
    {
        try
        {
            for (var i = 0; i < lane.Count; i++)
            {
                if (ctx.HaltCts.IsCancellationRequested)
                {
                    break;
                }

                if (_testHooks?.BeforePermitAcquire is { } beforeAcquire)
                {
                    try
                    {
                        await beforeAcquire(lane[i].Delivery, ctx.HaltCts.Token).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (ctx.HaltCts.IsCancellationRequested)
                    {
                        break;
                    }
                }

                var permitsAcquired = await TryAcquirePermitsAsync(1, ctx.PermitReservationGate, ctx.InFlightPermits, ctx.HaltCts.Token).ConfigureAwait(false);
                if (permitsAcquired == 0)
                {
                    break;
                }

                var keepLaneGoing = false;
                List<ConfirmedMarkEntry>? pendingFlush = null;
                DeferredFailureAction pendingFailure = default;
                var permitsReleased = false;
                try
                {
                    try
                    {
                        if (ctx.HaltCts.IsCancellationRequested)
                        {
                            break;
                        }

                        var entry = lane[i];
                        var elapsed = _timeProvider.GetElapsedTime(ctx.BatchStartTimestamp);
                        if (elapsed + _options.PublishTimeout >= _options.LeaseDuration - ctx.SafetyMargin)
                        {
                            ctx.LogLeaseBudgetExhaustedOnce(_logger, (long)elapsed.TotalMilliseconds, lane.Count - i);
                            CancelHaltSafe(ctx.HaltCts);
                            break;
                        }

                        _testHooks?.OnItemStarted?.Invoke(entry.Delivery.DeliveryId);

                        using var scope = _telemetry.StartDispatch(
                            entry.Delivery,
                            entry.Tags.TransportTag,
                            entry.Tags.DestinationTag,
                            entry.Tags.ContractTag,
                            entry.Tags.EndpointTag,
                            entry.Tags.MessagingSystem);

                        using var timeoutCts = new CancellationTokenSource(_options.PublishTimeout, _timeProvider);
                        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(ctx.HostCancellationToken, timeoutCts.Token);

                        TransportPublishResult? result = null;
                        Exception? failure = null;
                        var cancelledByHost = false;
                        var timedOut = false;

                        try
                        {
                            ctx.IncrementChunkCount();
                            var pubStart = _timeProvider.GetTimestamp();
                            try
                            {
                                result = entry.IsSend
                                    ? await _publisher.Send(entry.Delivery.TransportName, entry.TargetEndpoint!, entry.Delivery.Envelope, linkedCts.Token).ConfigureAwait(false)
                                    : await _publisher.Publish(entry.Delivery.TransportName, entry.Delivery.Envelope, linkedCts.Token).ConfigureAwait(false);
                            }
                            finally
                            {
                                ctx.AddPublishTicks(_timeProvider.GetTimestamp() - pubStart);
                            }
                        }
                        catch (OperationCanceledException) when (ctx.HostCancellationToken.IsCancellationRequested)
                        {
                            cancelledByHost = true;
                        }
                        catch (OperationCanceledException ex) when (timeoutCts.IsCancellationRequested)
                        {
                            timedOut = true;
                            failure = ex;
                        }
                        catch (Exception ex)
                        {
                            failure = ex;
                        }

                        if (cancelledByHost)
                        {
                            CancelHaltSafe(ctx.HaltCts);
                            break;
                        }

                        if (timedOut)
                        {
                            _lastRunHitTransportUnavailable = true;
                            CancelHaltSafe(ctx.HaltCts);
                            OutboxDispatcherTelemetry.SetError(scope.Activity, failure);
                            OutboxDispatcherLog.TransportUnavailable(_logger, entry.Delivery.TransportName, "PublishTimeout", lane.Count - i, (long)CircuitInitialBackoff.TotalMilliseconds);
                            break;
                        }

                        var classified = await HandleClassifiedOutcomeAsync(entry, result, failure, scope, ctx, failedKeys: null).ConfigureAwait(false);
                        keepLaneGoing = classified.KeepGoing;
                        pendingFlush = classified.PendingFlush;
                        pendingFailure = classified.Failure;
                    }
                    finally
                    {
                        ctx.InFlightPermits.Release(permitsAcquired);
                        permitsReleased = true;
                    }

                    if (pendingFlush is not null)
                    {
                        var flush = pendingFlush;
                        pendingFlush = null;
                        await ExecuteBatchMarkFlushAsync(ctx.BatchStore, flush, ctx).ConfigureAwait(false);
                    }

                    if (pendingFailure.Kind != DeferredFailureKind.None)
                    {
                        var failureToRun = pendingFailure;
                        pendingFailure = default;
                        await ExecuteDeferredFailureIsolatedAsync(failureToRun, ctx, rethrowHostShutdown: true).ConfigureAwait(false);
                    }
                }
                finally
                {
                    if (!permitsReleased)
                    {
                        ctx.InFlightPermits.Release(permitsAcquired);
                    }

                    if (pendingFlush is not null)
                    {
                        await ExecuteBatchMarkFlushAsync(ctx.BatchStore, pendingFlush, ctx).ConfigureAwait(false);
                    }

                    if (pendingFailure.Kind != DeferredFailureKind.None)
                    {
                        await ExecuteDeferredFailureIsolatedAsync(pendingFailure, ctx, rethrowHostShutdown: false).ConfigureAwait(false);
                    }
                }

                if (!keepLaneGoing)
                {
                    // R10-1: Mid-lane failure stops advancing the lane so remaining unstarted items for this key are released without attempt penalty.
                    break;
                }
            }
        }
        catch
        {
            CancelHaltSafe(ctx.HaltCts);
            throw;
        }
    }

    private enum DeferredFailureKind : byte
    {
        None = 0,
        DeadLetter = 1,
        RescheduleOrMaxAttempts = 2,
    }

    private readonly record struct DeferredFailureAction(
        DeferredFailureKind Kind,
        DeliveryEntry Entry,
        string ErrorCode,
        Exception? Error);

    private readonly record struct ClassifiedOutcome(
        bool KeepGoing,
        List<ConfirmedMarkEntry>? PendingFlush = null,
        DeferredFailureAction Failure = default);

    private async Task<ClassifiedOutcome> HandleClassifiedOutcomeAsync(
        DeliveryEntry entry,
        TransportPublishResult? result,
        Exception? error,
        OutboxDispatcherTelemetry.DispatchActivityScope scope,
        ConcurrentRunContext ctx,
        HashSet<string>? failedKeys,
        bool suppressTransportUnavailableLog = false)
    {
        var delivery = entry.Delivery;

        if (error is not null)
        {
            if (IsTransportUnavailableError(error))
            {
                _lastRunHitTransportUnavailable = true;
                CancelHaltSafe(ctx.HaltCts);
                OutboxDispatcherTelemetry.SetError(scope.Activity, error);
                if (!suppressTransportUnavailableLog)
                {
                    var code = error is TimeoutException or OperationCanceledException ? "PublishTimeout" : FormatSafeError(error);
                    OutboxDispatcherLog.TransportUnavailable(_logger, delivery.TransportName, code, 1, (long)CircuitInitialBackoff.TotalMilliseconds);
                }

                RecordFailedKey(failedKeys, delivery);
                return new ClassifiedOutcome(KeepGoing: false);
            }

            // Mark state = 1 immediately upon classifying a definitive failure so already-attempted deliveries
            // are never passed to ReleaseLease (which decrements AttemptCount), even if a later item throws
            // or a deferred DB completion fails.
            ctx.ItemStates[entry.Index] = 1;
            OutboxDispatcherTelemetry.SetError(scope.Activity, error);
            RecordFailedKey(failedKeys, delivery);

            var actionKind = error is ArgumentException or MessageRejectedException
                ? DeferredFailureKind.DeadLetter
                : DeferredFailureKind.RescheduleOrMaxAttempts;
            return new ClassifiedOutcome(
                KeepGoing: false,
                Failure: new DeferredFailureAction(actionKind, entry, FormatSafeError(error), error));
        }

        if (result is { Confirmed: true, Routed: true })
        {
            ctx.ItemStates[entry.Index] = 1;
            var beforeMark = BeforeMarkPublished ?? _testHooks?.BeforeMarkPublished;
            if (beforeMark is not null)
            {
                await beforeMark(delivery, CancellationToken.None).ConfigureAwait(false);
            }

            var flushThreshold = _testHooks?.BatchMarkFlushThreshold is > 0
                ? _testHooks.BatchMarkFlushThreshold.Value
                : BatchMarkFlushThreshold;
            List<ConfirmedMarkEntry>? toFlush = null;
            await ctx.MarkGate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
            try
            {
                ctx.MarkBuffer.Add(new ConfirmedMarkEntry(delivery, entry.Tags));
                if (ctx.MarkBuffer.Count >= flushThreshold)
                {
                    toFlush = [.. ctx.MarkBuffer];
                    ctx.MarkBuffer.Clear();
                }
            }
            finally
            {
                ctx.MarkGate.Release();
            }

            return new ClassifiedOutcome(KeepGoing: true, PendingFlush: toFlush);
        }

        ctx.ItemStates[entry.Index] = 1;
        OutboxDispatcherTelemetry.SetError(scope.Activity);
        RecordFailedKey(failedKeys, delivery);

        var reason = result is { Routed: false }
            ? "TransportPublishResult:Unroutable"
            : "TransportPublishResult:NotConfirmed";
        return new ClassifiedOutcome(
            KeepGoing: false,
            Failure: new DeferredFailureAction(DeferredFailureKind.RescheduleOrMaxAttempts, entry, reason, null));
    }

    private async Task FlushPendingFailuresAsync(
        List<DeferredFailureAction> pendingFailures,
        ConcurrentRunContext ctx,
        bool calledFromFinally = false)
    {
        for (var f = 0; f < pendingFailures.Count; f++)
        {
            if (ctx.HostCancellationToken.IsCancellationRequested)
            {
                // Host shutdown started; failed items already have ItemStates[index] == 1 so they stay leased
                // until expiry rather than stalling shutdown for up to CompletionTimeout per item.
                break;
            }

            await ExecuteDeferredFailureIsolatedAsync(
                pendingFailures[f],
                ctx,
                rethrowHostShutdown: !calledFromFinally).ConfigureAwait(false);
        }
    }

    private async Task ExecuteDeferredFailureIsolatedAsync(
        DeferredFailureAction action,
        ConcurrentRunContext ctx,
        bool rethrowHostShutdown)
    {
        if (ctx.HostCancellationToken.IsCancellationRequested)
        {
            // Host shutdown started; failed items retain ItemStates[index] == 1 / completed lane status
            // so they expire naturally rather than stalling shutdown on store writes.
            return;
        }

        try
        {
            await ExecuteDeferredFailureAsync(action, ctx).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (ctx.HostCancellationToken.IsCancellationRequested)
        {
            if (rethrowHostShutdown)
            {
                throw;
            }
        }
        catch (Exception ex)
        {
            // Continue flushing remaining failed items / lanes and never mask an earlier exception when called from finally;
            // the failed item stays leased (ItemStates[index] == 1) and expires naturally without decrementing AttemptCount.
            OutboxDispatcherLog.DeferredFailureFlushFailed(
                _logger,
                action.Entry.Delivery.DeliveryId,
                action.Entry.Delivery.TransportName,
                action.Kind.ToString(),
                FormatSafeError(ex));
            RecordDispatchedOutcome("completion_failed", action.Entry.Tags, ex);
        }
    }

    private async Task ExecuteDeferredFailureAsync(DeferredFailureAction action, ConcurrentRunContext ctx)
    {
        if (action.Kind == DeferredFailureKind.DeadLetter)
        {
            var deadLettered = await MarkDeadLetteredSafeAsync(action.Entry.Delivery, action.ErrorCode).ConfigureAwait(false);
            RecordDispatchedOutcome(deadLettered ? "dead_lettered" : "lease_lost", action.Entry.Tags, action.Error);
            return;
        }

        if (action.Kind == DeferredFailureKind.RescheduleOrMaxAttempts)
        {
            var outcome = await HandleMessageFailureAsync(action.Entry.Delivery, action.ErrorCode).ConfigureAwait(false);
            RecordDispatchedOutcome(outcome, action.Entry.Tags, action.Error);
        }
    }

    private async Task FlushPendingMarkBatchesAsync(
        IOutboxBatchStore batchStore,
        List<List<ConfirmedMarkEntry>> pendingFlushes,
        ConcurrentRunContext ctx)
    {
        for (var f = 0; f < pendingFlushes.Count; f++)
        {
            await ExecuteBatchMarkFlushAsync(batchStore, pendingFlushes[f], ctx).ConfigureAwait(false);
        }
    }

    private async Task FlushMarkBufferAsync(ConcurrentRunContext ctx)
    {
        List<ConfirmedMarkEntry>? snapshot = null;
        await ctx.MarkGate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
        try
        {
            if (ctx.MarkBuffer.Count > 0)
            {
                snapshot = [.. ctx.MarkBuffer];
                ctx.MarkBuffer.Clear();
            }
        }
        finally
        {
            ctx.MarkGate.Release();
        }

        if (snapshot is not null)
        {
            await ExecuteBatchMarkFlushAsync(ctx.BatchStore, snapshot, ctx).ConfigureAwait(false);
        }
    }

    private async Task ExecuteBatchMarkFlushAsync(
        IOutboxBatchStore batchStore,
        List<ConfirmedMarkEntry> batchToFlush,
        ConcurrentRunContext ctx)
    {
        var refs = new OutboxLeaseRef[batchToFlush.Count];
        for (var i = 0; i < batchToFlush.Count; i++)
        {
            refs[i] = new OutboxLeaseRef(batchToFlush[i].Delivery.DeliveryId, batchToFlush[i].Delivery.LeaseToken);
        }

        var beforeBatchMark = _testHooks?.BeforeBatchMark;
        if (beforeBatchMark is not null)
        {
            try
            {
                await beforeBatchMark(refs).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                _telemetry.RecordMarkFailure("batch", "non_transient_error", ex, _userAssemblies);
                OutboxDispatcherLog.BatchMarkFailed(_logger, "non_transient_error", FormatSafeError(ex));
                foreach (var item in batchToFlush)
                {
                    RecordDispatchedOutcome("completion_failed", item.Tags, ex);
                }

                return;
            }
        }

        var isMultiChunkBatch = refs.Length > MaxAtomicBatchMarkChunkSize;
        var (succeeded, lostIds, failureReason, failureException, elapsedMarkTicks, hadUnknownOutcome) = await ExecuteMarkWithRetryAsync(
            ctx.BatchStartTimestamp,
            ctx.SafetyMargin,
            kind: "batch",
            ct => batchStore.MarkPublishedBatch(refs, ct),
            ctx.HostCancellationToken,
            isMultiChunkBatch).ConfigureAwait(false);
        ctx.AddMarkTicks(elapsedMarkTicks);

        if (!succeeded)
        {
            // Confirmed by transport; never Reschedule on SQL failure. Let lease expire (at-least-once duplicate, never loss).
            OutboxDispatcherLog.BatchMarkFailed(_logger, failureReason!, FormatSafeError(failureException!));
            foreach (var item in batchToFlush)
            {
                RecordDispatchedOutcome("completion_failed", item.Tags, failureException);
            }

            return;
        }

        if (lostIds!.Count == 0)
        {
            foreach (var item in batchToFlush)
            {
                RecordDispatchedOutcome("published", item.Tags, error: null);
            }

            return;
        }

        var lostSet = lostIds as HashSet<Guid> ?? [.. lostIds];
        if (hadUnknownOutcome)
        {
            OutboxDispatcherLog.BatchMarkOutcomeUnknown(_logger, lostSet.Count);
            foreach (var item in batchToFlush)
            {
                var outcome = lostSet.Contains(item.Delivery.DeliveryId) ? "mark_outcome_unknown" : "published";
                RecordDispatchedOutcome(outcome, item.Tags, error: null);
            }
        }
        else
        {
            OutboxDispatcherLog.BatchMarkLeaseLost(_logger, lostSet.Count);
            foreach (var item in batchToFlush)
            {
                var outcome = lostSet.Contains(item.Delivery.DeliveryId) ? "lease_lost" : "published";
                RecordDispatchedOutcome(outcome, item.Tags, error: null);
            }
        }
    }

    private async Task<(bool Succeeded, TResult? Result, string? FailureReason, Exception? FailureException, long MarkTicks, bool HadUnknownOutcomeAttempt)> ExecuteMarkWithRetryAsync<TResult>(
        long batchStartTimestamp,
        TimeSpan safetyMargin,
        string kind,
        Func<CancellationToken, Task<TResult>> operation,
        CancellationToken hostCancellationToken,
        bool isMultiChunkBatch = false)
    {
        long totalMarkTicks = 0;
        var hadUnknownOutcomeAttempt = false;

        for (var retryIndex = 0; ; retryIndex++)
        {
            Exception attemptError;
            var markStart = _timeProvider.GetTimestamp();
            try
            {
                // Always grant the full CompletionTimeout (5s) per mark attempt so slow updates near the end of the
                // lease budget still complete instead of causing unnecessary duplicates; the budget only bounds retries.
                using var markCts = new CancellationTokenSource(CompletionTimeout, _timeProvider);
                var result = await operation(markCts.Token).ConfigureAwait(false);
                totalMarkTicks += _timeProvider.GetTimestamp() - markStart;
                return (true, result, null, null, totalMarkTicks, hadUnknownOutcomeAttempt);
            }
            catch (Exception ex)
            {
                totalMarkTicks += _timeProvider.GetTimestamp() - markStart;
                attemptError = ex;
            }

            // Batch stores commit in 500-row chunks without a spanning transaction, so any exception from a
            // multi-chunk batch call (> 500 items) may follow committed earlier chunks; subsequent retries must
            // classify not-owned IDs as mark_outcome_unknown rather than lease_lost.
            hadUnknownOutcomeAttempt |= isMultiChunkBatch || IsUnknownMarkOutcome(attemptError, hostCancellationToken);

            string? stopReason = null;
            if (hostCancellationToken.IsCancellationRequested)
            {
                stopReason = "shutdown_cancelled";
            }
            else if (!IsTransientMarkFailure(attemptError, hostCancellationToken))
            {
                stopReason = "non_transient_error";
            }

            if (stopReason is null)
            {
                var remainingAfterFailure = (_options.LeaseDuration - _timeProvider.GetElapsedTime(batchStartTimestamp)) - safetyMargin;
                var backoff = ComputeMarkRetryDelay(retryIndex + 1, Random.Shared.NextDouble());
                if (remainingAfterFailure <= MinMarkAttemptTimeout || remainingAfterFailure - backoff < MinMarkAttemptTimeout)
                {
                    stopReason = "lease_budget_exhausted";
                }
                else
                {
                    try
                    {
                        await Task.Delay(backoff, _timeProvider, hostCancellationToken).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (hostCancellationToken.IsCancellationRequested)
                    {
                        stopReason = "shutdown_cancelled";
                    }
                }
            }

            if (stopReason is not null)
            {
                _telemetry.RecordMarkFailure(kind, stopReason, attemptError, _userAssemblies);
                return (false, default, stopReason, attemptError, totalMarkTicks, hadUnknownOutcomeAttempt);
            }

            _telemetry.RecordMarkRetry(kind, "transient_error", attemptError, _userAssemblies);
        }
    }

    private static TimeSpan ComputeMarkRetryDelay(int retryAttempt, double jitterSample)
    {
        var clampedAttempt = Math.Max(1, retryAttempt);
        var clampedSample = Math.Clamp(jitterSample, 0.0, 1.0);
        var exponent = Math.Min(clampedAttempt - 1, 16);
        var rawMs = MarkInitialRetryDelay.TotalMilliseconds * Math.Pow(2.0, exponent);
        var baseMs = Math.Min(MarkMaxRetryDelay.TotalMilliseconds, rawMs);
        var offset = (clampedSample * 2.0 - 1.0) * MarkRetryJitterFactor;
        return TimeSpan.FromMilliseconds(Math.Max(1.0, baseMs * (1.0 + offset)));
    }

    private static readonly ConcurrentDictionary<Type, PropertyInfo?> SqlNumberPropertyCache = new();

    // Bare IOException (with no transient inner exception) is intentionally NOT matched directly so
    // the frozen Phase 3-5 contract (OutboxDispatcherTests.Dispatcher_MarkPublishedThrows_LeavesRowLeasedAndDoesNotReschedule)
    // stays single-shot; stream/socket IOExceptions wrapping SocketException/TimeoutException and EndOfStreamException still match.
    private static bool IsTransientMarkFailure(Exception exception, CancellationToken hostCancellationToken) =>
        MatchesExceptionTree(exception, static (current, ct) =>
        {
            if (current is OperationCanceledException)
            {
                return !ct.IsCancellationRequested;
            }

            if (current is TimeoutException or SocketException or EndOfStreamException)
            {
                return true;
            }

            if (current is DbException dbEx)
            {
                return dbEx.IsTransient || IsKnownTransientSqlException(dbEx) || IsKnownTransientPostgresException(dbEx);
            }

            if (current is MessagingException && current.Data["Aster.Messaging.Persistence.DeadlockRetryExhausted"] is true)
            {
                return true;
            }

            return current.GetType().FullName is "MongoDB.Driver.MongoConnectionException"
                or "MongoDB.Driver.MongoExecutionTimeoutException"
                or "MongoDB.Driver.MongoNotPrimaryException"
                or "MongoDB.Driver.MongoNodeIsRecoveringException";
        }, hostCancellationToken);

    private static bool IsUnknownMarkOutcome(Exception exception, CancellationToken hostCancellationToken) =>
        MatchesExceptionTree(exception, static (current, ct) =>
        {
            if (current is OperationCanceledException)
            {
                return !ct.IsCancellationRequested;
            }

            if (current is TimeoutException or SocketException or EndOfStreamException)
            {
                return true;
            }

            if (current is DbException dbEx)
            {
                if (TryGetSqlExceptionNumber(dbEx, out var number)
                    && number is -2 or -1 or 233 or 10053 or 10054 or 10060)
                {
                    return true;
                }

                if (dbEx.SqlState is { Length: > 0 } sqlState
                    && (string.Equals(sqlState, "57014", StringComparison.Ordinal)
                        || sqlState.StartsWith("08", StringComparison.Ordinal)))
                {
                    return true;
                }

                return false;
            }

            return current.GetType().FullName is "MongoDB.Driver.MongoConnectionException"
                or "MongoDB.Driver.MongoExecutionTimeoutException";
        }, hostCancellationToken);

    private static bool MatchesExceptionTree(
        Exception root,
        Func<Exception, CancellationToken, bool> predicate,
        CancellationToken hostCancellationToken)
    {
        if (root.InnerException is null && root is not AggregateException)
        {
            return predicate(root, hostCancellationToken);
        }

        const int maxVisited = 32;
        var visited = 0;
        var stack = new Stack<Exception>(4);
        stack.Push(root);

        while (stack.Count > 0 && visited < maxVisited)
        {
            var current = stack.Pop();
            visited++;

            if (predicate(current, hostCancellationToken))
            {
                return true;
            }

            if (current is AggregateException agg)
            {
                var inners = agg.InnerExceptions;
                for (var i = inners.Count - 1; i >= 0; i--)
                {
                    stack.Push(inners[i]);
                }
            }
            else if (current.InnerException is { } inner)
            {
                stack.Push(inner);
            }
        }

        return false;
    }

    private static bool IsKnownTransientSqlException(DbException dbEx) =>
        TryGetSqlExceptionNumber(dbEx, out var number)
        && number is -2 or -1 or 233 or 701 or 802 or 1205 or 1222 or 3960 or 4221 or 8645 or 8651 or 10053 or 10054 or 10060 or 40197 or 40501 or 40540 or 40613 or 49918 or 49919 or 49920;

    private static bool IsKnownTransientPostgresException(DbException dbEx) =>
        dbEx.SqlState is "40001" or "40P01" or "55P03" or "57P01" or "57P02" or "57P03" or "57014" or "53200" or "53300" or "53400"
            or "08000" or "08001" or "08003" or "08004" or "08006" or "08007" or "08P01";

    // [DynamicDependency] targeting Microsoft.Data.SqlClient / System.Data.SqlClient is intentionally omitted from
    // this provider-neutral package because referencing unlinked assemblies triggers IL2035 during trimmed builds (e.g.,
    // PostgreSQL/MongoDB hosts) and PublicProperties pulls Exception.TargetSite (IL2026). When SqlClient's Number
    // property survives trimming (e.g., under TrimMode=partial or a rooted SqlException), it is resolved dynamically;
    // if trimmed away under TrimMode=full (default since .NET 7+), IsTransientMarkFailure falls back to DbException.IsTransient.
    private static bool TryGetSqlExceptionNumber(DbException dbEx, out int number)
    {
        var type = dbEx.GetType();
        if (type.FullName is "Microsoft.Data.SqlClient.SqlException" or "System.Data.SqlClient.SqlException")
        {
            var prop = SqlNumberPropertyCache.GetOrAdd(type, static t => GetSqlExceptionNumberProperty(t));
            if (prop?.GetValue(dbEx) is int value)
            {
                number = value;
                return true;
            }
        }

        number = 0;
        return false;
    }

    [UnconditionalSuppressMessage(
        "Trimming",
        "IL2070:Target method argument does not satisfy 'DynamicallyAccessedMembersAttribute' requirements",
        Justification = "SqlException.Number is queried opportunistically without DynamicDependency to avoid IL2035 in provider-neutral hosts without SqlClient; falls back to DbException.IsTransient if trimmed.")]
    private static PropertyInfo? GetSqlExceptionNumberProperty(Type type) =>
        type.GetProperty("Number", BindingFlags.Instance | BindingFlags.Public);

    private async Task ReleaseRemainingMarkedZeroAsync(
        IReadOnlyList<ClaimedOutboxDelivery> batch,
        DeliveryEntry[] entries,
        int[] itemStates)
    {
        using var releaseCts = new CancellationTokenSource(ShutdownReleaseTimeout);
        for (var i = 0; i < batch.Count; i++)
        {
            if (itemStates[i] != 0)
            {
                continue;
            }

            var delivery = batch[i];
            var (releaseOutcome, releaseError) = await ReleaseSingleSafeAsync(delivery, releaseCts.Token).ConfigureAwait(false);
            var tags = entries[i].Delivery is not null
                ? entries[i].Tags
                : BuildTelemetryTags(
                    delivery,
                    TryParseDestination(delivery.Destination, out var isSend, out var endpoint),
                    isSend,
                    endpoint,
                    IsStructurallyValidEnvelope(delivery.Envelope));
            RecordDispatchedOutcome(releaseOutcome, tags, releaseError);
        }
    }

    private static int CountProcessedPublishable(DeliveryEntry[] entries, int[] itemStates, int baseProcessed)
    {
        var total = baseProcessed;
        for (var i = 0; i < entries.Length; i++)
        {
            if (entries[i].Delivery is not null && itemStates[i] == 1)
            {
                total++;
            }
        }

        return total;
    }

    private static List<List<DeliveryEntry>> GroupIntoLanes(List<DeliveryEntry> items)
    {
        var keyedLanes = new Dictionary<LaneKey, List<DeliveryEntry>>();
        var orderedLanes = new List<List<DeliveryEntry>>();

        foreach (var entry in items)
        {
            var pk = entry.Delivery.Envelope.PartitionKey;
            var key = pk is not null
                ? new LaneKey(pk, Guid.Empty)
                : new LaneKey(null, entry.Delivery.DeliveryId);

            if (!keyedLanes.TryGetValue(key, out var lane))
            {
                lane = [];
                keyedLanes[key] = lane;
                orderedLanes.Add(lane);
            }

            lane.Add(entry);
        }

        return orderedLanes;
    }

    private static async Task<int> TryAcquirePermitsAsync(
        int count,
        SemaphoreSlim permitReservationGate,
        SemaphoreSlim inFlightPermits,
        CancellationToken haltToken)
    {
        try
        {
            await permitReservationGate.WaitAsync(haltToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            return 0;
        }

        var acquired = 0;
        try
        {
            for (var i = 0; i < count; i++)
            {
                await inFlightPermits.WaitAsync(haltToken).ConfigureAwait(false);
                acquired++;
            }

            if (haltToken.IsCancellationRequested)
            {
                if (acquired > 0)
                {
                    inFlightPermits.Release(acquired);
                }

                return 0;
            }

            return acquired;
        }
        catch (OperationCanceledException)
        {
            if (acquired > 0)
            {
                inFlightPermits.Release(acquired);
            }

            return 0;
        }
        finally
        {
            permitReservationGate.Release();
        }
    }

    private static void CancelHaltSafe(CancellationTokenSource haltCts)
    {
        try
        {
            haltCts.Cancel();
        }
        catch (ObjectDisposedException)
        {
        }
    }

    private static void RecordFailedKey(HashSet<string>? failedKeys, ClaimedOutboxDelivery delivery)
    {
        if (failedKeys is not null && delivery.Envelope.PartitionKey is { } pk)
        {
            failedKeys.Add(pk);
        }
    }

    private static bool IsTransportUnavailableError(Exception error) =>
        error is TimeoutException || IsTransportUnavailable(error);

    private static TimeSpan ComputeBatchLeaseSafetyMargin(TimeSpan leaseDuration)
    {
        var tenPercent = TimeSpan.FromTicks(leaseDuration.Ticks / 10);
        return tenPercent > MinBatchLeaseSafetyMargin ? tenPercent : MinBatchLeaseSafetyMargin;
    }

    private readonly record struct LaneKey(string? PartitionKey, Guid UnkeyedDeliveryId);

    private readonly record struct DeliveryEntry(
        int Index,
        ClaimedOutboxDelivery Delivery,
        bool IsSend,
        string? TargetEndpoint,
        TelemetryTags Tags);

    private readonly record struct ConfirmedMarkEntry(
        ClaimedOutboxDelivery Delivery,
        TelemetryTags Tags);

    private sealed class ConcurrentRunContext(
        IOutboxBatchStore batchStore,
        int concurrency,
        SemaphoreSlim permitReservationGate,
        SemaphoreSlim inFlightPermits,
        CancellationTokenSource haltCts,
        long batchStartTimestamp,
        TimeSpan safetyMargin,
        int[] itemStates,
        SemaphoreSlim markGate,
        List<ConfirmedMarkEntry> markBuffer,
        CancellationToken hostCancellationToken)
    {
        private int _budgetLogged;
        private long _publishTicks;
        private long _markTicks;
        private int _chunkCount;

        public IOutboxBatchStore BatchStore { get; } = batchStore;
        public int Concurrency { get; } = concurrency;
        public SemaphoreSlim PermitReservationGate { get; } = permitReservationGate;
        public SemaphoreSlim InFlightPermits { get; } = inFlightPermits;
        public CancellationTokenSource HaltCts { get; } = haltCts;
        public long BatchStartTimestamp { get; } = batchStartTimestamp;
        public TimeSpan SafetyMargin { get; } = safetyMargin;
        public int[] ItemStates { get; } = itemStates;
        public SemaphoreSlim MarkGate { get; } = markGate;
        public List<ConfirmedMarkEntry> MarkBuffer { get; } = markBuffer;
        public CancellationToken HostCancellationToken { get; } = hostCancellationToken;
        public long PublishTicks => Volatile.Read(ref _publishTicks);
        public long MarkTicks => Volatile.Read(ref _markTicks);
        public int ChunkCount => Volatile.Read(ref _chunkCount);

        public void AddPublishTicks(long ticks) => Interlocked.Add(ref _publishTicks, ticks);
        public void AddMarkTicks(long ticks) => Interlocked.Add(ref _markTicks, ticks);
        public void IncrementChunkCount() => Interlocked.Increment(ref _chunkCount);

        public void LogLeaseBudgetExhaustedOnce(ILogger<OutboxDispatcher> logger, long elapsedMs, int remainingCount)
        {
            if (Interlocked.Exchange(ref _budgetLogged, 1) == 0)
            {
                OutboxDispatcherLog.LeaseBudgetExhausted(logger, elapsedMs, remainingCount);
            }
        }
    }

    private void LogPassDiagnostics(
        long passNumber,
        int concurrency,
        int claimedCount,
        int processedCount,
        int chunkCount,
        long claimTicks,
        long publishTicks,
        long markTicks,
        long releaseTicks,
        long totalTicks)
    {
        var freq = (double)_timeProvider.TimestampFrequency;
        OutboxDispatcherLog.PassDiagnostics(
            _logger,
            passNumber,
            concurrency,
            claimedCount,
            processedCount,
            chunkCount,
            claimTicks * 1000.0 / freq,
            publishTicks * 1000.0 / freq,
            markTicks * 1000.0 / freq,
            releaseTicks * 1000.0 / freq,
            totalTicks * 1000.0 / freq);
    }

    private void ValidateTransportCapabilities()
    {
        if (_capabilitiesValidated)
        {
            return;
        }

        var missingConfirms = new List<string>();
        var errors = new List<string>();

        foreach (var transportName in _topology.Transports)
        {
            var capabilities = _busState.GetTransportCapabilities(transportName);
            if (!capabilities.PublisherConfirms)
            {
                missingConfirms.Add(transportName);
                errors.Add(
                    $"Outbox dispatcher cannot dispatch to transport '{transportName}' because PublisherConfirms is disabled.");
            }
        }

        if (errors.Count > 0)
        {
            OutboxDispatcherLog.TransportMissingPublisherConfirms(_logger, string.Join(", ", missingConfirms));
            throw new MessagingConfigurationException(errors);
        }

        _capabilitiesValidated = true;
    }

    internal static TimeSpan ComputeRetryDelay(int attempt, OutboxDispatcherOptions options, double jitterSample)
    {
        ArgumentNullException.ThrowIfNull(options);

        var clampedAttempt = Math.Max(1, attempt);
        var clampedSample = Math.Clamp(jitterSample, 0.0, 1.0);

        var exponent = Math.Min(clampedAttempt - 1, 62);
        var factor = Math.Pow(2.0, exponent);
        var rawMs = options.InitialRetryDelay.TotalMilliseconds * factor;
        var maxMs = options.MaxRetryDelay.TotalMilliseconds;
        var baseMs = double.IsInfinity(rawMs) || double.IsNaN(rawMs) ? maxMs : Math.Min(maxMs, rawMs);

        var offset = (clampedSample * 2.0 - 1.0) * options.JitterFactor;
        var jitteredMs = Math.Max(0.0, baseMs * (1.0 + offset));
        return TimeSpan.FromMilliseconds(jitteredMs);
    }

    internal static void ValidateOptions(OutboxDispatcherOptions options)
    {
        var errors = new List<string>();
        if (options.BatchSize < 1)
        {
            errors.Add($"OutboxDispatcherOptions.BatchSize must be at least 1 (actual: {options.BatchSize}).");
        }

        if (options.LeaseDuration <= TimeSpan.Zero)
        {
            errors.Add("OutboxDispatcherOptions.LeaseDuration must be greater than zero.");
        }

        if (options.PublishTimeout <= TimeSpan.Zero)
        {
            errors.Add("OutboxDispatcherOptions.PublishTimeout must be greater than zero.");
        }

        if (options.LeaseDuration > TimeSpan.Zero
            && options.PublishTimeout > TimeSpan.Zero
            && TimeSpan.FromTicks(options.PublishTimeout.Ticks * 2) >= options.LeaseDuration)
        {
            errors.Add(
                $"OutboxDispatcherOptions.PublishTimeout * 2 ({options.PublishTimeout * 2}) must be strictly less than LeaseDuration ({options.LeaseDuration}).");
        }

        if (options.PollInterval <= TimeSpan.Zero)
        {
            errors.Add("OutboxDispatcherOptions.PollInterval must be greater than zero.");
        }

        if (options.MaxAttempts < 1)
        {
            errors.Add($"OutboxDispatcherOptions.MaxAttempts must be at least 1 (actual: {options.MaxAttempts}).");
        }

        if (options.InitialRetryDelay <= TimeSpan.Zero)
        {
            errors.Add("OutboxDispatcherOptions.InitialRetryDelay must be greater than zero.");
        }

        if (options.MaxRetryDelay < options.InitialRetryDelay)
        {
            errors.Add("OutboxDispatcherOptions.MaxRetryDelay must be greater than or equal to InitialRetryDelay.");
        }

        if (double.IsNaN(options.JitterFactor) || options.JitterFactor < 0.0 || options.JitterFactor > 1.0)
        {
            errors.Add($"OutboxDispatcherOptions.JitterFactor must be in [0.0, 1.0] (actual: {options.JitterFactor}).");
        }

        if (options.StatisticsInterval < TimeSpan.Zero
            || (options.StatisticsInterval > TimeSpan.Zero && options.StatisticsInterval < MinStatisticsInterval))
        {
            errors.Add($"OutboxDispatcherOptions.StatisticsInterval must be TimeSpan.Zero or at least 5 seconds (actual: {options.StatisticsInterval}).");
        }

        if (options.MaxPublishConcurrency is < 1 or > 256)
        {
            errors.Add($"OutboxDispatcherOptions.MaxPublishConcurrency must be between 1 and 256 (actual: {options.MaxPublishConcurrency}).");
        }

        if (errors.Count > 0)
        {
            throw new MessagingConfigurationException(errors);
        }
    }

    private async Task RecordDeadLetterOutcomeAsync(
        ClaimedOutboxDelivery delivery,
        string errorCode,
        TelemetryTags tags,
        Exception? publishError,
        CancellationToken hostCancellationToken)
    {
        bool deadLettered;
        try
        {
            deadLettered = await MarkDeadLetteredSafeAsync(delivery, errorCode).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !hostCancellationToken.IsCancellationRequested)
        {
            RecordDispatchedOutcome("completion_failed", tags, ex);
            throw;
        }

        RecordDispatchedOutcome(deadLettered ? "dead_lettered" : "lease_lost", tags, publishError);
    }

    private async Task RecordFailureOutcomeAsync(
        ClaimedOutboxDelivery delivery,
        string errorCode,
        TelemetryTags tags,
        Exception? publishError,
        CancellationToken hostCancellationToken)
    {
        string outcome;
        try
        {
            outcome = await HandleMessageFailureAsync(delivery, errorCode).ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is not OperationCanceledException || !hostCancellationToken.IsCancellationRequested)
        {
            RecordDispatchedOutcome("completion_failed", tags, ex);
            throw;
        }

        RecordDispatchedOutcome(outcome, tags, publishError);
    }

    private async Task<string> HandleMessageFailureAsync(
        ClaimedOutboxDelivery delivery,
        string errorCode)
    {
        if (delivery.AttemptCount >= _options.MaxAttempts)
        {
            var deadLettered = await MarkDeadLetteredSafeAsync(delivery, errorCode).ConfigureAwait(false);
            return deadLettered ? "dead_lettered" : "lease_lost";
        }

        var delay = ComputeRetryDelay(delivery.AttemptCount, _options, Random.Shared.NextDouble());
        using var completionCts = new CancellationTokenSource(CompletionTimeout);
        var updated = await _store.Reschedule(delivery.DeliveryId, delivery.LeaseToken, delay, errorCode, completionCts.Token).ConfigureAwait(false);
        if (!updated)
        {
            OutboxDispatcherLog.LeaseLost(_logger, delivery.DeliveryId, delivery.TransportName, nameof(IOutboxStore.Reschedule));
            return "lease_lost";
        }

        OutboxDispatcherLog.DeliveryRescheduled(_logger, delivery.DeliveryId, delivery.TransportName, delivery.AttemptCount, errorCode, (long)delay.TotalMilliseconds);
        return "rescheduled";
    }

    private async Task<bool> MarkDeadLetteredSafeAsync(
        ClaimedOutboxDelivery delivery,
        string errorCode)
    {
        using var completionCts = new CancellationTokenSource(CompletionTimeout);
        var updated = await _store.MarkDeadLettered(delivery.DeliveryId, delivery.LeaseToken, errorCode, completionCts.Token).ConfigureAwait(false);
        if (!updated)
        {
            OutboxDispatcherLog.LeaseLost(_logger, delivery.DeliveryId, delivery.TransportName, nameof(IOutboxStore.MarkDeadLettered));
        }
        else
        {
            OutboxDispatcherLog.DeliveryDeadLettered(_logger, delivery.DeliveryId, delivery.TransportName, delivery.AttemptCount, errorCode);
        }

        return updated;
    }

    private async Task ReleaseRemainingAsync(IReadOnlyList<ClaimedOutboxDelivery> batch, int startIndex)
    {
        using var releaseCts = new CancellationTokenSource(ShutdownReleaseTimeout);
        for (var j = startIndex; j < batch.Count; j++)
        {
            var delivery = batch[j];
            var (releaseOutcome, releaseError) = await ReleaseSingleSafeAsync(delivery, releaseCts.Token).ConfigureAwait(false);
            var isParsed = TryParseDestination(delivery.Destination, out var isSend, out var targetEndpoint);
            var validEnvelope = IsStructurallyValidEnvelope(delivery.Envelope);
            var tags = BuildTelemetryTags(delivery, isParsed, isSend, targetEndpoint, validEnvelope);
            RecordDispatchedOutcome(releaseOutcome, tags, releaseError);
        }
    }

    private async Task<(string Outcome, Exception? Error)> ReleaseSingleSafeAsync(ClaimedOutboxDelivery delivery, CancellationToken cancellationToken = default)
    {
        try
        {
            var released = await _store.ReleaseLease(delivery.DeliveryId, delivery.LeaseToken, cancellationToken).ConfigureAwait(false);
            if (!released)
            {
                OutboxDispatcherLog.LeaseLost(_logger, delivery.DeliveryId, delivery.TransportName, nameof(IOutboxStore.ReleaseLease));
                return ("lease_lost", null);
            }

            return ("released", null);
        }
        catch (Exception ex)
        {
            OutboxDispatcherLog.ReleaseLeaseFailed(_logger, delivery.DeliveryId, FormatSafeError(ex));
            return ("completion_failed", ex);
        }
    }

    internal async Task RefreshStatisticsAsync(CancellationToken cancellationToken)
    {
        if (_options.StatisticsInterval <= TimeSpan.Zero || _outboxAdmin is null)
        {
            _statisticsSnapshot = null;
            return;
        }

        // Bounded by its own timeout so a slow COUNT query can never stall the dispatch loop.
        using var timeoutCts = new CancellationTokenSource(StatisticsRefreshTimeout, _timeProvider);
        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCts.Token);
        try
        {
            var stats = await _outboxAdmin.GetStatistics(linkedCts.Token).ConfigureAwait(false);
            _statisticsSnapshot = new StatisticsSnapshot(stats, _timeProvider.GetTimestamp());
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            _statisticsSnapshot = null;
            OutboxDispatcherLog.OutboxStatisticsRefreshFailed(_logger, FormatSafeError(ex));
        }
    }

    internal OutboxStatistics? GetCachedStatisticsSnapshot()
    {
        if (!_options.Enabled || _options.StatisticsInterval <= TimeSpan.Zero || !_busState.IsStarted)
        {
            return null;
        }

        var snapshot = _statisticsSnapshot;
        if (snapshot is null)
        {
            return null;
        }

        var maxAge = TimeSpan.FromTicks(_options.StatisticsInterval.Ticks * 2);
        return _timeProvider.GetElapsedTime(snapshot.Timestamp) <= maxAge
            ? snapshot.Stats
            : null;
    }

    private OutboxStatistics? GetStatisticsSnapshotForGauge() =>
        _options.StatisticsInterval > TimeSpan.Zero ? _statisticsSnapshot?.Stats : null;

    public override void Dispose()
    {
        base.Dispose();
        if (_ownsTelemetry)
        {
            _telemetry.Dispose();
        }
    }

    private TelemetryTags BuildTelemetryTags(
        ClaimedOutboxDelivery delivery,
        bool isParsed,
        bool isSend,
        string? targetEndpoint,
        bool validEnvelope)
    {
        var transportTag = _knownTransports.Contains(delivery.TransportName)
            ? delivery.TransportName
            : OutboxDispatcherTelemetry.OtherDestination;

        var contractTag = validEnvelope && _contractRegistry is not null
            && _contractRegistry.TryGetByName(delivery.Envelope.MessageType, delivery.Envelope.SchemaVersion, out var contract)
            ? contract.Id.ToString()
            : OutboxDispatcherTelemetry.UnknownContract;

        var endpointTag = isParsed && isSend
            ? (_endpointNames.Contains(targetEndpoint!) ? targetEndpoint! : OutboxDispatcherTelemetry.OtherDestination)
            : null;

        var destinationTag = !isParsed
            ? OutboxDispatcherTelemetry.OtherDestination
            : (isSend ? endpointTag! : contractTag);

        var messagingSystem = GetMessagingSystemSafe(delivery.TransportName);
        return new TelemetryTags(transportTag, destinationTag, contractTag, endpointTag, messagingSystem);
    }

    private void RecordDispatchedOutcome(string outcome, in TelemetryTags tags, Exception? error) =>
        _telemetry.RecordOutboxDispatched(
            outcome,
            tags.TransportTag,
            tags.DestinationTag,
            tags.ContractTag,
            tags.EndpointTag,
            tags.MessagingSystem,
            error,
            _userAssemblies);

    private string? GetMessagingSystemSafe(string transportName)
    {
        if (!_knownTransports.Contains(transportName) || !_busState.IsStarted)
        {
            return null;
        }

        if (_messagingSystems.TryGetValue(transportName, out var cached))
        {
            return cached;
        }

        try
        {
            var system = _busState.GetTransportCapabilities(transportName).MessagingSystem;
            _messagingSystems.TryAdd(transportName, system);
            return system;
        }
        catch
        {
            return null;
        }
    }

    private sealed record StatisticsSnapshot(OutboxStatistics Stats, long Timestamp);

    private readonly record struct TelemetryTags(
        string TransportTag,
        string DestinationTag,
        string ContractTag,
        string? EndpointTag,
        string? MessagingSystem);

    private async Task<bool> DelaySafeAsync(TimeSpan delay, CancellationToken cancellationToken)
    {
        try
        {
            await Task.Delay(delay, _timeProvider, cancellationToken).ConfigureAwait(false);
            return true;
        }
        catch (OperationCanceledException)
        {
            return false;
        }
    }

    private static TimeSpan ComputeLeaseSafetyMargin(TimeSpan leaseDuration, TimeSpan publishTimeout)
    {
        var halfHeadroom = TimeSpan.FromTicks((leaseDuration - publishTimeout).Ticks / 2);
        return halfHeadroom < DefaultLeaseSafetyMargin ? halfHeadroom : DefaultLeaseSafetyMargin;
    }

    private static TimeSpan NextBackoff(TimeSpan current)
    {
        var doubled = TimeSpan.FromTicks(current.Ticks * 2);
        return doubled > CircuitMaxBackoff ? CircuitMaxBackoff : doubled;
    }

    private static bool TryParseDestination(string? destination, out bool isSend, out string? endpointName)
    {
        isSend = false;
        endpointName = null;
        if (string.IsNullOrWhiteSpace(destination))
        {
            return false;
        }

        if (destination.StartsWith(OutboxDestinations.PublishPrefix, StringComparison.Ordinal))
        {
            return destination.Length > OutboxDestinations.PublishPrefix.Length;
        }

        if (destination.StartsWith(OutboxDestinations.SendPrefix, StringComparison.Ordinal))
        {
            var ep = destination[OutboxDestinations.SendPrefix.Length..];
            if (string.IsNullOrWhiteSpace(ep))
            {
                return false;
            }

            isSend = true;
            endpointName = ep;
            return true;
        }

        return false;
    }

    private static bool IsStructurallyValidEnvelope(MessageEnvelope? envelope) =>
        envelope is not null
        && !string.IsNullOrWhiteSpace(envelope.MessageId)
        && !string.IsNullOrWhiteSpace(envelope.MessageType)
        && envelope.SchemaVersion >= 1
        && !string.IsNullOrWhiteSpace(envelope.ContentType)
        && envelope.Headers is not null;

    internal static bool IsTransportUnavailable(Exception ex)
    {
        if (ex is TransportUnavailableException
            or InvalidOperationException
            or TimeoutException
            or SocketException
            or IOException)
        {
            return true;
        }

        if (ex is MessagingException and not UnroutableMessageException and not MessageRejectedException)
        {
            for (var inner = ex.InnerException; inner is not null; inner = inner.InnerException)
            {
                if (inner is TransportUnavailableException or TimeoutException or SocketException or IOException)
                {
                    return true;
                }
            }
        }

        return false;
    }

    private static string FormatSafeError(Exception ex)
    {
        var name = ex.GetType().FullName ?? ex.GetType().Name;
        return name.Length <= MaxErrorLength
            ? name
            : name[..MaxErrorLength];
    }
}
