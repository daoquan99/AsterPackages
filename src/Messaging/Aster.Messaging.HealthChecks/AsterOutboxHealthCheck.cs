using Aster.Messaging.Persistence;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace Aster.Messaging.HealthChecks;

internal sealed class AsterOutboxHealthCheck(
    IServiceProvider serviceProvider,
    AsterOutboxHealthCheckOptions options) : IHealthCheck
{
    private const string SnapshotServiceKey = "aster.outbox.statistics-snapshot";

    public async Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        OutboxStatistics? stats = null;

        if (serviceProvider is IKeyedServiceProvider keyed)
        {
            var snapshotProvider = keyed.GetKeyedService<Func<OutboxStatistics?>>(SnapshotServiceKey);
            stats = snapshotProvider?.Invoke();
        }

        if (stats is null)
        {
            var admin = serviceProvider.GetService<IOutboxAdmin>();
            if (admin is null)
            {
                return new HealthCheckResult(
                    context.Registration.FailureStatus,
                    description: "outbox-statistics-unavailable");
            }

            var timeProvider = serviceProvider.GetService<TimeProvider>() ?? TimeProvider.System;
            using var timeoutCts = new CancellationTokenSource(options.QueryTimeout, timeProvider);
            using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCts.Token);

            try
            {
                stats = await admin.GetStatistics(linkedCts.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch
            {
                return new HealthCheckResult(
                    context.Registration.FailureStatus,
                    description: "outbox-statistics-unavailable");
            }
        }

        var data = new Dictionary<string, object>(4, StringComparer.Ordinal)
        {
            ["pending"] = stats.Pending,
            ["leased"] = stats.Leased,
            ["dead_lettered"] = stats.DeadLettered,
            ["oldest_pending_age_seconds"] = stats.OldestPendingAge?.TotalSeconds ?? 0d,
        };

        if (stats.DeadLettered >= options.UnhealthyDeadLetteredThreshold)
        {
            return new HealthCheckResult(
                context.Registration.FailureStatus,
                description: "outbox-dead-lettered-threshold-exceeded",
                data: data);
        }

        if (stats.Pending >= options.DegradedPendingThreshold
            || (stats.OldestPendingAge is { } age && age >= options.DegradedOldestPendingAge))
        {
            return HealthCheckResult.Degraded(
                description: "outbox-backlog-degraded",
                data: data);
        }

        return HealthCheckResult.Healthy(
            description: "outbox-healthy",
            data: data);
    }
}
