using System.IO;
using System.Net.Sockets;
using Aster.Messaging.Transport;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace Aster.Messaging.Persistence.EntityFrameworkCore;

internal sealed class OutboxDispatcherTestHooks
{
    public Func<ClaimedOutboxDelivery, CancellationToken, Task>? BeforeMarkPublished { get; set; }
}

internal sealed class OutboxDispatcher : BackgroundService
{
    private static readonly TimeSpan ShutdownReleaseTimeout = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan CircuitInitialBackoff = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan CircuitMaxBackoff = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan DefaultLeaseSafetyMargin = TimeSpan.FromSeconds(2);

    private readonly IOutboxStore _store;
    private readonly ITransportEnvelopePublisher _publisher;
    private readonly IMessagingTopology _topology;
    private readonly IMessageBusState _busState;
    private readonly OutboxDispatcherOptions _options;
    private readonly ILogger<OutboxDispatcher> _logger;
    private readonly TimeProvider _timeProvider;
    private readonly OutboxDispatcherTestHooks? _testHooks;
    private readonly HashSet<string> _knownTransports;

    private bool _lastRunHitTransportUnavailable;

    public OutboxDispatcher(
        IOutboxStore store,
        ITransportEnvelopePublisher publisher,
        IMessagingTopology topology,
        IMessageBusState busState,
        IOptions<OutboxDispatcherOptions> options,
        ILogger<OutboxDispatcher>? logger = null,
        TimeProvider? timeProvider = null,
        OutboxDispatcherTestHooks? testHooks = null)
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
        _knownTransports = new HashSet<string>(topology.Transports, StringComparer.OrdinalIgnoreCase);
    }

    internal Func<ClaimedOutboxDelivery, CancellationToken, Task>? BeforeMarkPublished { get; set; }

    public override Task StartAsync(CancellationToken cancellationToken)
    {
        ValidateOptions(_options);
        return base.StartAsync(cancellationToken);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!_options.Enabled)
        {
            PersistenceLog.DispatcherDisabled(_logger);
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

        var circuitBackoff = CircuitInitialBackoff;
        var storeBackoff = CircuitInitialBackoff;

        while (!stoppingToken.IsCancellationRequested)
        {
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
                PersistenceLog.StoreError(_logger, FormatSafeError(ex), (long)delay.TotalMilliseconds);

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

        for (var i = 0; i < batch.Count; i++)
        {
            var delivery = batch[i];

            if (cancellationToken.IsCancellationRequested)
            {
                await ReleaseRemainingAsync(batch, i).ConfigureAwait(false);
                return processed;
            }

            var elapsed = _timeProvider.GetElapsedTime(batchStartTimestamp);
            if (elapsed + _options.PublishTimeout >= _options.LeaseDuration - safetyMargin)
            {
                PersistenceLog.LeaseBudgetExhausted(_logger, (long)elapsed.TotalMilliseconds, batch.Count - i);
                await ReleaseRemainingAsync(batch, i).ConfigureAwait(false);
                return processed;
            }

            if (!_knownTransports.Contains(delivery.TransportName))
            {
                // Foreign transport: never dead-letter, just release lease without attempt penalty.
                await ReleaseSingleSafeAsync(delivery, cancellationToken).ConfigureAwait(false);
                continue;
            }

            if (delivery.AttemptCount > _options.MaxAttempts)
            {
                await MarkDeadLetteredSafeAsync(delivery, "max-attempts-exceeded", cancellationToken).ConfigureAwait(false);
                processed++;
                continue;
            }

            if (!TryParseDestination(delivery.Destination, out var isSend, out var targetEndpoint)
                || !IsStructurallyValidEnvelope(delivery.Envelope))
            {
                await MarkDeadLetteredSafeAsync(delivery, "invalid-envelope", cancellationToken).ConfigureAwait(false);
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
                await ReleaseRemainingAsync(batch, i).ConfigureAwait(false);
                return processed;
            }
            catch (OperationCanceledException) when (timeoutCts.IsCancellationRequested)
            {
                _lastRunHitTransportUnavailable = true;
                PersistenceLog.TransportUnavailable(_logger, delivery.TransportName, "PublishTimeout", batch.Count - i, (long)CircuitInitialBackoff.TotalMilliseconds);
                await ReleaseRemainingAsync(batch, i).ConfigureAwait(false);
                return processed;
            }
            catch (ArgumentException ex)
            {
                await MarkDeadLetteredSafeAsync(delivery, FormatSafeError(ex), cancellationToken).ConfigureAwait(false);
                processed++;
                continue;
            }
            catch (MessageRejectedException ex)
            {
                await MarkDeadLetteredSafeAsync(delivery, FormatSafeError(ex), cancellationToken).ConfigureAwait(false);
                processed++;
                continue;
            }
            catch (Exception ex) when (IsTransportUnavailable(ex))
            {
                _lastRunHitTransportUnavailable = true;
                PersistenceLog.TransportUnavailable(_logger, delivery.TransportName, FormatSafeError(ex), batch.Count - i, (long)CircuitInitialBackoff.TotalMilliseconds);
                await ReleaseRemainingAsync(batch, i).ConfigureAwait(false);
                return processed;
            }
            catch (Exception ex)
            {
                await HandleMessageFailureAsync(delivery, FormatSafeError(ex), cancellationToken).ConfigureAwait(false);
                processed++;
                continue;
            }

            if (result.Confirmed && result.Routed)
            {
                var beforeMark = BeforeMarkPublished ?? _testHooks?.BeforeMarkPublished;
                if (beforeMark is not null)
                {
                    await beforeMark(delivery, cancellationToken).ConfigureAwait(false);
                }

                try
                {
                    var marked = await _store.MarkPublished(delivery.DeliveryId, delivery.LeaseToken, CancellationToken.None).ConfigureAwait(false);
                    if (!marked)
                    {
                        PersistenceLog.LeaseLost(_logger, delivery.DeliveryId, delivery.TransportName, nameof(IOutboxStore.MarkPublished));
                    }
                }
                catch (Exception ex)
                {
                    // Confirmed by transport; never Reschedule on SQL failure. Let lease expire (at-least-once duplicate, never loss).
                    PersistenceLog.MarkPublishedFailed(_logger, delivery.DeliveryId, delivery.TransportName, FormatSafeError(ex));
                }

                processed++;
            }
            else if (!result.Routed)
            {
                await HandleMessageFailureAsync(delivery, "TransportPublishResult:Unroutable", cancellationToken).ConfigureAwait(false);
                processed++;
            }
            else
            {
                await HandleMessageFailureAsync(delivery, "TransportPublishResult:NotConfirmed", cancellationToken).ConfigureAwait(false);
                processed++;
            }
        }

        return processed;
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

        if (errors.Count > 0)
        {
            throw new MessagingConfigurationException(errors);
        }
    }

    private async Task HandleMessageFailureAsync(
        ClaimedOutboxDelivery delivery,
        string errorCode,
        CancellationToken cancellationToken)
    {
        if (delivery.AttemptCount >= _options.MaxAttempts)
        {
            await MarkDeadLetteredSafeAsync(delivery, errorCode, cancellationToken).ConfigureAwait(false);
            return;
        }

        var delay = ComputeRetryDelay(delivery.AttemptCount, _options, Random.Shared.NextDouble());
        var updated = await _store.Reschedule(delivery.DeliveryId, delivery.LeaseToken, delay, errorCode, cancellationToken).ConfigureAwait(false);
        if (!updated)
        {
            PersistenceLog.LeaseLost(_logger, delivery.DeliveryId, delivery.TransportName, nameof(IOutboxStore.Reschedule));
        }
        else
        {
            PersistenceLog.DeliveryRescheduled(_logger, delivery.DeliveryId, delivery.TransportName, delivery.AttemptCount, errorCode, (long)delay.TotalMilliseconds);
        }
    }

    private async Task MarkDeadLetteredSafeAsync(
        ClaimedOutboxDelivery delivery,
        string errorCode,
        CancellationToken cancellationToken)
    {
        var updated = await _store.MarkDeadLettered(delivery.DeliveryId, delivery.LeaseToken, errorCode, cancellationToken).ConfigureAwait(false);
        if (!updated)
        {
            PersistenceLog.LeaseLost(_logger, delivery.DeliveryId, delivery.TransportName, nameof(IOutboxStore.MarkDeadLettered));
        }
        else
        {
            PersistenceLog.DeliveryDeadLettered(_logger, delivery.DeliveryId, delivery.TransportName, delivery.AttemptCount, errorCode);
        }
    }

    private async Task ReleaseRemainingAsync(IReadOnlyList<ClaimedOutboxDelivery> batch, int startIndex)
    {
        using var releaseCts = new CancellationTokenSource(ShutdownReleaseTimeout);
        for (var j = startIndex; j < batch.Count; j++)
        {
            await ReleaseSingleSafeAsync(batch[j], releaseCts.Token).ConfigureAwait(false);
        }
    }

    private async Task ReleaseSingleSafeAsync(ClaimedOutboxDelivery delivery, CancellationToken cancellationToken = default)
    {
        try
        {
            var released = await _store.ReleaseLease(delivery.DeliveryId, delivery.LeaseToken, cancellationToken).ConfigureAwait(false);
            if (!released)
            {
                PersistenceLog.LeaseLost(_logger, delivery.DeliveryId, delivery.TransportName, nameof(IOutboxStore.ReleaseLease));
            }
        }
        catch (Exception ex)
        {
            PersistenceLog.ReleaseLeaseFailed(_logger, delivery.DeliveryId, FormatSafeError(ex));
        }
    }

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

    private static bool IsTransportUnavailable(Exception ex)
    {
        if (ex is InvalidOperationException or TimeoutException or SocketException or IOException)
        {
            return true;
        }

        if (ex is MessagingException and not UnroutableMessageException and not MessageRejectedException)
        {
            if (ex.InnerException is SocketException or IOException or TimeoutException)
            {
                return true;
            }

            var msg = ex.Message;
            if (!string.IsNullOrEmpty(msg)
                && (msg.Contains("not currently connected", StringComparison.OrdinalIgnoreCase)
                    || msg.Contains("connection is closed", StringComparison.OrdinalIgnoreCase)
                    || msg.Contains("unavailable", StringComparison.OrdinalIgnoreCase)
                    || msg.Contains("is faulted", StringComparison.OrdinalIgnoreCase)
                    || msg.Contains("stopping", StringComparison.OrdinalIgnoreCase)))
            {
                return true;
            }
        }

        return false;
    }

    private static string FormatSafeError(Exception ex)
    {
        var name = ex.GetType().FullName ?? ex.GetType().Name;
        return name.Length <= PersistenceSchemaValidation.MaxErrorLength
            ? name
            : name[..PersistenceSchemaValidation.MaxErrorLength];
    }
}
