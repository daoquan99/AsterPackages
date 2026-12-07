using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;

namespace Aster.Messaging.Persistence.EntityFrameworkCore;

/// <summary>
/// Internal test/harness-only DI marker allowing retention windows shorter than 1 hour (must still be positive).
/// Kept separate from <see cref="MessagingCleanupOptions"/> so configuration binding with
/// <c>BindNonPublicProperties = true</c> cannot bypass the 1-hour production safety floor.
/// </summary>
internal sealed class MessagingCleanupShortRetentionOverride
{
    public bool AllowShortRetention { get; init; }
}

/// <summary>
/// Background hosted service that periodically deletes expired published outbox messages,
/// processed inbox records, and optionally completed saga state rows in bounded batches
/// (tech-design-p6-p9 §2.6, §R1.10, §R1.11).
/// </summary>
internal sealed class MessagingCleanupService : BackgroundService
{
    private static readonly TimeSpan MinInterval = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan MaxInterval = TimeSpan.FromDays(1);
    private static readonly TimeSpan MinRetention = TimeSpan.FromHours(1);
    private const int MinBatchSize = 1;
    private const int MaxBatchSize = 5_000;
    private const int MinBatchesPerRun = 1;
    private const int MaxBatchesPerRun = 1_000;

    private readonly MessagingCleanupOptions _options;
    private readonly IMessagingCleanupStore? _cleanupStore;
    private readonly ISagaCleanupStore? _sagaCleanupStore;
    private readonly IMessagingTopology? _topology;
    private readonly ILogger<MessagingCleanupService> _logger;
    private readonly TimeProvider _timeProvider;
    private readonly PersistenceTelemetry _telemetry;
    private readonly bool _ownsTelemetry;
    private readonly bool _allowShortRetention;

    public MessagingCleanupService(
        IOptions<MessagingCleanupOptions> options,
        IMessagingCleanupStore? cleanupStore = null,
        ISagaCleanupStore? sagaCleanupStore = null,
        IMessagingTopology? topology = null,
        ILogger<MessagingCleanupService>? logger = null,
        TimeProvider? timeProvider = null,
        PersistenceTelemetry? telemetry = null,
        MessagingCleanupShortRetentionOverride? shortRetentionOverride = null)
    {
        ArgumentNullException.ThrowIfNull(options);

        _options = options.Value;
        _cleanupStore = cleanupStore;
        _sagaCleanupStore = sagaCleanupStore;
        _topology = topology;
        _logger = logger ?? NullLogger<MessagingCleanupService>.Instance;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _allowShortRetention = shortRetentionOverride?.AllowShortRetention == true;
        if (telemetry is not null)
        {
            _telemetry = telemetry;
            _ownsTelemetry = false;
        }
        else
        {
            _telemetry = new PersistenceTelemetry();
            _ownsTelemetry = true;
        }
    }

    public override Task StartAsync(CancellationToken cancellationToken)
    {
        ValidateConfiguration();
        if (_options.Enabled)
        {
            WarnIfInboxRetentionBelowHorizon();
        }

        return base.StartAsync(cancellationToken);
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!_options.Enabled)
        {
            PersistenceLog.CleanupDisabled(_logger);
            return;
        }

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await RunOnceAsync(stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                PersistenceLog.CleanupSweepFailed(_logger, FormatSafeError(ex));
            }

            try
            {
                await Task.Delay(_options.Interval, _timeProvider, stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
        }
    }

    internal async Task<int> RunOnceAsync(CancellationToken cancellationToken = default)
    {
        if (_cleanupStore is null)
        {
            throw new InvalidOperationException("IMessagingCleanupStore is not registered.");
        }

        var sagaStore = _sagaCleanupStore;
        if (_options.CompletedSagaRetention.HasValue && sagaStore is null)
        {
            throw new InvalidOperationException("ISagaCleanupStore is not registered.");
        }

        // Each kind is isolated: a failure in one step is logged and never skips the remaining steps.
        var totalDeleted = await RunStepAsync(
            "outbox",
            ct => _cleanupStore.DeletePublishedOlderThan(_options.PublishedOutboxRetention, _options.BatchSize, ct),
            cancellationToken).ConfigureAwait(false);

        totalDeleted += await RunStepAsync(
            "inbox",
            ct => _cleanupStore.DeleteProcessedInboxOlderThan(_options.ProcessedInboxRetention, _options.BatchSize, ct),
            cancellationToken).ConfigureAwait(false);

        if (_options.CompletedSagaRetention is { } sagaRetention && sagaStore is not null)
        {
            totalDeleted += await RunStepAsync(
                "saga",
                ct => sagaStore.DeleteCompletedSagasOlderThan(sagaRetention, _options.BatchSize, ct),
                cancellationToken).ConfigureAwait(false);
        }

        return totalDeleted;
    }

    /// <summary>Must match <c>SqlServerOutboxStore.DeadlockRetryExhaustedDataKey</c> in the SQL Server package.</summary>
    internal const string DeadlockRetryExhaustedDataKey = "Aster.Messaging.Persistence.DeadlockRetryExhausted";

    internal static bool IsDeadlockRetryExhausted(Exception exception) =>
        exception is MessagingException && exception.Data[DeadlockRetryExhaustedDataKey] is true;

    private async Task<int> RunStepAsync(
        string kind,
        Func<CancellationToken, Task<int>> deleteBatch,
        CancellationToken cancellationToken)
    {
        var deleted = 0;
        try
        {
            await DeleteKindAsync(kind, deleteBatch, count => deleted += count, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex) when (IsDeadlockRetryExhausted(ex))
        {
            // Exhausted SQL deadlock 1205 retries: log Warning 3202 and defer this kind to the next interval (tech-design §R1.11).
            PersistenceLog.CleanupDeadlockExhausted(_logger, FormatSafeError(ex));
        }
        catch (Exception ex)
        {
            PersistenceLog.CleanupSweepFailed(_logger, FormatSafeError(ex));
        }

        return deleted;
    }

    public override void Dispose()
    {
        base.Dispose();
        if (_ownsTelemetry)
        {
            _telemetry.Dispose();
        }
    }

    private async Task DeleteKindAsync(
        string kind,
        Func<CancellationToken, Task<int>> deleteBatch,
        Action<int> onDeleted,
        CancellationToken cancellationToken)
    {
        for (var batch = 0; batch < _options.MaxBatchesPerRun; batch++)
        {
            cancellationToken.ThrowIfCancellationRequested();

            var deleted = await deleteBatch(cancellationToken).ConfigureAwait(false);
            if (deleted > 0)
            {
                // Rows already deleted by earlier batches stay counted even if a later batch of this kind fails.
                onDeleted(deleted);
                _telemetry.RecordCleanupDeleted(kind, deleted);
            }

            if (deleted < _options.BatchSize)
            {
                break;
            }
        }
    }

    private void ValidateConfiguration()
    {
        var errors = new List<string>();

        if (_options.Interval < MinInterval || _options.Interval > MaxInterval)
        {
            errors.Add($"MessagingCleanupOptions.Interval must be between 10 seconds and 1 day (actual: {_options.Interval}).");
        }

        if (_allowShortRetention)
        {
            if (_options.PublishedOutboxRetention <= TimeSpan.Zero)
            {
                errors.Add($"MessagingCleanupOptions.PublishedOutboxRetention must be positive (actual: {_options.PublishedOutboxRetention}).");
            }

            if (_options.ProcessedInboxRetention <= TimeSpan.Zero)
            {
                errors.Add($"MessagingCleanupOptions.ProcessedInboxRetention must be positive (actual: {_options.ProcessedInboxRetention}).");
            }
        }
        else
        {
            if (_options.PublishedOutboxRetention < MinRetention)
            {
                errors.Add($"MessagingCleanupOptions.PublishedOutboxRetention must be at least 1 hour (actual: {_options.PublishedOutboxRetention}).");
            }

            if (_options.ProcessedInboxRetention < MinRetention)
            {
                errors.Add($"MessagingCleanupOptions.ProcessedInboxRetention must be at least 1 hour (actual: {_options.ProcessedInboxRetention}).");
            }
        }

        if (_options.CompletedSagaRetention is { } sagaRetention && sagaRetention <= TimeSpan.Zero)
        {
            errors.Add($"MessagingCleanupOptions.CompletedSagaRetention must be positive when configured (actual: {sagaRetention}).");
        }

        if (_options.ReplayHorizon < TimeSpan.Zero)
        {
            errors.Add($"MessagingCleanupOptions.ReplayHorizon cannot be negative (actual: {_options.ReplayHorizon}).");
        }

        if (_options.BatchSize is < MinBatchSize or > MaxBatchSize)
        {
            errors.Add($"MessagingCleanupOptions.BatchSize must be between {MinBatchSize} and {MaxBatchSize} (actual: {_options.BatchSize}).");
        }

        if (_options.MaxBatchesPerRun is < MinBatchesPerRun or > MaxBatchesPerRun)
        {
            errors.Add($"MessagingCleanupOptions.MaxBatchesPerRun must be between {MinBatchesPerRun} and {MaxBatchesPerRun} (actual: {_options.MaxBatchesPerRun}).");
        }

        if (_options.Enabled)
        {
            if (_cleanupStore is null)
            {
                errors.Add("MessagingCleanupOptions.Enabled is true, but no IMessagingCleanupStore is registered in DI.");
            }

            if (_options.CompletedSagaRetention.HasValue && _sagaCleanupStore is null)
            {
                errors.Add("MessagingCleanupOptions.CompletedSagaRetention is configured, but no ISagaCleanupStore is registered in DI.");
            }
        }

        if (errors.Count > 0)
        {
            throw new MessagingConfigurationException(errors);
        }
    }

    private void WarnIfInboxRetentionBelowHorizon()
    {
        var maxRedeliverySum = TimeSpan.Zero;
        if (_topology is not null)
        {
            foreach (var endpoint in _topology.Endpoints)
            {
                if (endpoint.RedeliveryIntervals.Count == 0)
                {
                    continue;
                }

                var sum = TimeSpan.Zero;
                foreach (var interval in endpoint.RedeliveryIntervals)
                {
                    sum += interval;
                }

                if (sum > maxRedeliverySum)
                {
                    maxRedeliverySum = sum;
                }
            }
        }

        var doubleRedeliveryHorizon = TimeSpan.FromTicks(maxRedeliverySum.Ticks * 2);
        var effectiveHorizon = doubleRedeliveryHorizon > _options.ReplayHorizon
            ? doubleRedeliveryHorizon
            : _options.ReplayHorizon;

        if (_options.ProcessedInboxRetention < effectiveHorizon)
        {
            PersistenceLog.InboxRetentionBelowHorizon(
                _logger,
                (long)_options.ProcessedInboxRetention.TotalSeconds,
                (long)effectiveHorizon.TotalSeconds);
        }
    }

    private static string FormatSafeError(Exception ex) =>
        ex.GetType().FullName ?? ex.GetType().Name;
}
