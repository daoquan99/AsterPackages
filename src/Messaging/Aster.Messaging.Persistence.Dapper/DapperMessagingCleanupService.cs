using Aster.Messaging.Transport;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Aster.Messaging.Persistence.Dapper;

internal sealed class DapperMessagingCleanupService(
    IMessagingCleanupStore cleanupStore,
    IOptions<AsterDapperCleanupOptions> optionsAccessor,
    TimeProvider timeProvider,
    ILogger<DapperMessagingCleanupService> logger,
    IEnumerable<ISagaCleanupStore>? sagaCleanupStores = null,
    IMessagingTopology? topology = null) : BackgroundService
{
    private readonly AsterDapperCleanupOptions _options = optionsAccessor.Value;
    private readonly ISagaCleanupStore[] _sagaStores = sagaCleanupStores?.ToArray() ?? [];

    public override Task StartAsync(CancellationToken cancellationToken)
    {
        WarnIfInboxRetentionBelowHorizon();
        return base.StartAsync(cancellationToken);
    }

    internal async Task RunSweepAsync(CancellationToken cancellationToken)
    {
        var totalOutbox = 0;
        var totalInbox = 0;
        var totalSagas = 0;

        totalOutbox += await DrainBatchesAsync(
            ct => cleanupStore.DeletePublishedOlderThan(_options.PublishedOutboxRetention, _options.BatchSize, ct),
            cancellationToken).ConfigureAwait(false);

        totalInbox += await DrainBatchesAsync(
            ct => cleanupStore.DeleteProcessedInboxOlderThan(_options.ProcessedInboxRetention, _options.BatchSize, ct),
            cancellationToken).ConfigureAwait(false);

        if (_options.CompletedSagaRetention is { } sagaRetention)
        {
            for (var i = 0; i < _sagaStores.Length; i++)
            {
                var sagaStore = _sagaStores[i];
                totalSagas += await DrainBatchesAsync(
                    ct => sagaStore.DeleteCompletedSagasOlderThan(sagaRetention, _options.BatchSize, ct),
                    cancellationToken).ConfigureAwait(false);
            }
        }

        if (totalOutbox > 0 || totalInbox > 0 || totalSagas > 0)
        {
            DapperLog.CleanupSweepCompleted(logger, totalOutbox, totalInbox, totalSagas);
        }
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (!_options.Enabled)
        {
            DapperLog.CleanupDisabled(logger);
            return;
        }

        DapperLog.CleanupStarted(logger, _options.Interval.TotalSeconds, _options.BatchSize);

        while (!stoppingToken.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(_options.Interval, timeProvider, stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }

            try
            {
                await RunSweepAsync(stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex) when (DapperConflictRetry.IsDeadlockRetryExhausted(ex))
            {
                DapperLog.CleanupDeferredDeadlock(logger);
            }
            catch (Exception ex)
            {
                DapperLog.CleanupFailed(logger, ex.GetType().Name);
            }
        }
    }

    private async Task<int> DrainBatchesAsync(Func<CancellationToken, Task<int>> deleteBatch, CancellationToken cancellationToken)
    {
        var deletedTotal = 0;
        for (var batch = 0; batch < _options.MaxBatchesPerRun; batch++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var deleted = await deleteBatch(cancellationToken).ConfigureAwait(false);
            deletedTotal += deleted;
            if (deleted < _options.BatchSize)
            {
                break;
            }
        }

        return deletedTotal;
    }

    private void WarnIfInboxRetentionBelowHorizon()
    {
        var maxRedeliverySum = TimeSpan.Zero;
        if (topology is not null)
        {
            foreach (var endpoint in topology.Endpoints)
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
            DapperLog.InboxRetentionBelowHorizon(
                logger,
                (long)_options.ProcessedInboxRetention.TotalSeconds,
                (long)effectiveHorizon.TotalSeconds);
        }
    }
}
