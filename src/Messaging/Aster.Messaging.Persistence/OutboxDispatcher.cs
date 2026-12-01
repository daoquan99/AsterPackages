using System.Collections.Concurrent;
using System.Collections.Frozen;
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
}

internal sealed class OutboxDispatcher : BackgroundService
{
    private const int MaxErrorLength = 4000;

    private static readonly TimeSpan ShutdownReleaseTimeout = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan CompletionTimeout = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan CircuitInitialBackoff = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan CircuitMaxBackoff = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan DefaultLeaseSafetyMargin = TimeSpan.FromSeconds(2);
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
        var batch = await _store.Claim(_options.BatchSize, _options.LeaseDuration, transports, cancellationToken).ConfigureAwait(false);
        if (batch.Count == 0)
        {
            return 0;
        }

        var safetyMargin = ComputeLeaseSafetyMargin(_options.LeaseDuration, _options.PublishTimeout);
        var processed = 0;
        var nextUnprocessedIndex = 0;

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
                    var releasedForeign = await ReleaseSingleSafeAsync(delivery, releaseCts.Token).ConfigureAwait(false);
                    var foreignTags = BuildTelemetryTags(delivery, isParsed: false, isSend: false, targetEndpoint: null, validEnvelope: false);
                    _telemetry.RecordOutboxDispatched(
                        releasedForeign ? "released" : "lease_lost",
                        foreignTags.TransportTag,
                        foreignTags.DestinationTag,
                        foreignTags.ContractTag,
                        foreignTags.EndpointTag,
                        foreignTags.MessagingSystem,
                        error: null,
                        _userAssemblies);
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
                    var deadLettered = await MarkDeadLetteredSafeAsync(delivery, "max-attempts-exceeded").ConfigureAwait(false);
                    RecordDispatchedOutcome(deadLettered ? "dead_lettered" : "lease_lost", tags, error: null);
                    processed++;
                    continue;
                }

                if (!isParsed || !validEnvelope)
                {
                    nextUnprocessedIndex = i + 1;
                    OutboxDispatcherTelemetry.SetError(dispatchScope.Activity);
                    var deadLettered = await MarkDeadLetteredSafeAsync(delivery, "invalid-envelope").ConfigureAwait(false);
                    RecordDispatchedOutcome(deadLettered ? "dead_lettered" : "lease_lost", tags, error: null);
                    processed++;
                    continue;
                }

                TransportPublishResult result;
                using var timeoutCts = new CancellationTokenSource(_options.PublishTimeout, _timeProvider);
                using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCts.Token);

                try
                {
                    result = isSend
                        ? await _publisher.Send(delivery.TransportName, targetEndpoint!, delivery.Envelope, linkedCts.Token).ConfigureAwait(false)
                        : await _publisher.Publish(delivery.TransportName, delivery.Envelope, linkedCts.Token).ConfigureAwait(false);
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
                    var deadLettered = await MarkDeadLetteredSafeAsync(delivery, FormatSafeError(ex)).ConfigureAwait(false);
                    RecordDispatchedOutcome(deadLettered ? "dead_lettered" : "lease_lost", tags, ex);
                    processed++;
                    continue;
                }
                catch (MessageRejectedException ex)
                {
                    nextUnprocessedIndex = i + 1;
                    OutboxDispatcherTelemetry.SetError(dispatchScope.Activity, ex);
                    var deadLettered = await MarkDeadLetteredSafeAsync(delivery, FormatSafeError(ex)).ConfigureAwait(false);
                    RecordDispatchedOutcome(deadLettered ? "dead_lettered" : "lease_lost", tags, ex);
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
                    var outcome = await HandleMessageFailureAsync(delivery, FormatSafeError(ex)).ConfigureAwait(false);
                    RecordDispatchedOutcome(outcome, tags, ex);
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

                    try
                    {
                        using var markCts = new CancellationTokenSource(CompletionTimeout);
                        var marked = await _store.MarkPublished(delivery.DeliveryId, delivery.LeaseToken, markCts.Token).ConfigureAwait(false);
                        if (!marked)
                        {
                            OutboxDispatcherLog.LeaseLost(_logger, delivery.DeliveryId, delivery.TransportName, nameof(IOutboxStore.MarkPublished));
                            RecordDispatchedOutcome("lease_lost", tags, error: null);
                        }
                        else
                        {
                            RecordDispatchedOutcome("published", tags, error: null);
                        }
                    }
                    catch (Exception ex)
                    {
                        // Confirmed by transport; never Reschedule on SQL failure. Let lease expire (at-least-once duplicate, never loss).
                        OutboxDispatcherLog.MarkPublishedFailed(_logger, delivery.DeliveryId, delivery.TransportName, FormatSafeError(ex));
                        OutboxDispatcherTelemetry.SetError(dispatchScope.Activity, ex);
                        RecordDispatchedOutcome("lease_lost", tags, ex);
                    }

                    processed++;
                }
                else if (!result.Routed)
                {
                    OutboxDispatcherTelemetry.SetError(dispatchScope.Activity);
                    var outcome = await HandleMessageFailureAsync(delivery, "TransportPublishResult:Unroutable").ConfigureAwait(false);
                    RecordDispatchedOutcome(outcome, tags, error: null);
                    processed++;
                }
                else
                {
                    OutboxDispatcherTelemetry.SetError(dispatchScope.Activity);
                    var outcome = await HandleMessageFailureAsync(delivery, "TransportPublishResult:NotConfirmed").ConfigureAwait(false);
                    RecordDispatchedOutcome(outcome, tags, error: null);
                    processed++;
                }
            }
        }
        finally
        {
            if (nextUnprocessedIndex < batch.Count)
            {
                await ReleaseRemainingAsync(batch, nextUnprocessedIndex).ConfigureAwait(false);
            }
        }

        return processed;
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
            var released = await ReleaseSingleSafeAsync(delivery, releaseCts.Token).ConfigureAwait(false);
            var isParsed = TryParseDestination(delivery.Destination, out var isSend, out var targetEndpoint);
            var validEnvelope = IsStructurallyValidEnvelope(delivery.Envelope);
            var tags = BuildTelemetryTags(delivery, isParsed, isSend, targetEndpoint, validEnvelope);
            RecordDispatchedOutcome(released ? "released" : "lease_lost", tags, error: null);
        }
    }

    private async Task<bool> ReleaseSingleSafeAsync(ClaimedOutboxDelivery delivery, CancellationToken cancellationToken = default)
    {
        try
        {
            var released = await _store.ReleaseLease(delivery.DeliveryId, delivery.LeaseToken, cancellationToken).ConfigureAwait(false);
            if (!released)
            {
                OutboxDispatcherLog.LeaseLost(_logger, delivery.DeliveryId, delivery.TransportName, nameof(IOutboxStore.ReleaseLease));
            }

            return released;
        }
        catch (Exception ex)
        {
            OutboxDispatcherLog.ReleaseLeaseFailed(_logger, delivery.DeliveryId, FormatSafeError(ex));
            return false;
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
