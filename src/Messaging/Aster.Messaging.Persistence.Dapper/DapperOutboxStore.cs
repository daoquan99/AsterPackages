using System.Data.Common;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Aster.Messaging.Persistence.Dapper;

internal sealed class DapperOutboxStore(
    IServiceProvider serviceProvider,
    IDapperPersistenceProvider provider,
    IOptions<AsterDapperMessagingOptions> optionsAccessor,
    TimeProvider timeProvider,
    ILogger<DapperOutboxStore> logger)
    : IOutboxStore, IOutboxBatchStore, IOutboxAdmin, IMessagingCleanupStore, ISagaCleanupStore
{
    private const int MaxAdminLimit = 1_000;
    private const int MaxBatchMark = 5_000;
    private const int BatchMarkChunkSize = 500;

    private readonly AsterDapperMessagingOptions _options = optionsAccessor.Value;

    public async Task<IReadOnlyList<ClaimedOutboxDelivery>> Claim(
        int batchSize,
        TimeSpan leaseDuration,
        IReadOnlyCollection<string> transportNames,
        CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(batchSize);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(leaseDuration, TimeSpan.Zero);
        ArgumentNullException.ThrowIfNull(transportNames);
        cancellationToken.ThrowIfCancellationRequested();

        if (transportNames.Count == 0)
        {
            return [];
        }

        var comparer = string.Equals(provider.ProviderName, "PostgreSql", StringComparison.Ordinal)
            ? StringComparer.Ordinal
            : StringComparer.OrdinalIgnoreCase;

        var deduplicated = new List<string>(transportNames.Count);
        var seen = new HashSet<string>(comparer);
        foreach (var t in transportNames)
        {
            if (string.IsNullOrWhiteSpace(t) || t.Length > 128)
            {
                throw new ArgumentException("Transport names must be 1 to 128 non-whitespace characters.", nameof(transportNames));
            }

            if (seen.Add(t))
            {
                deduplicated.Add(t);
            }
        }

        var utcNowOverride = GetUtcNowOverride();
        return await ExecuteWithRetryAsync(
            "Claim",
            async (conn, ct) => await provider.ClaimAsync(
                conn,
                _options.Schema,
                batchSize,
                leaseDuration,
                deduplicated,
                utcNowOverride,
                _options.CommandTimeout,
                ct).ConfigureAwait(false),
            cancellationToken).ConfigureAwait(false);
    }

    public Task<bool> MarkPublished(
        Guid deliveryId,
        Guid leaseToken,
        CancellationToken cancellationToken = default)
    {
        var utcNowOverride = GetUtcNowOverride();
        return ExecuteWithRetryAsync(
            "MarkPublished",
            (conn, ct) => provider.MarkPublishedAsync(conn, _options.Schema, deliveryId, leaseToken, utcNowOverride, _options.CommandTimeout, ct),
            cancellationToken);
    }

    public async Task<IReadOnlyList<Guid>> MarkPublishedBatch(
        IReadOnlyList<OutboxLeaseRef> deliveries,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(deliveries);
        if (deliveries.Count > MaxBatchMark)
        {
            throw new ArgumentOutOfRangeException(
                nameof(deliveries),
                deliveries.Count,
                $"MarkPublishedBatch supports at most {MaxBatchMark} items per call.");
        }

        cancellationToken.ThrowIfCancellationRequested();
        if (deliveries.Count == 0)
        {
            return [];
        }

        var utcNowOverride = GetUtcNowOverride();
        return await ExecuteWithRetryAsync(
            "MarkPublishedBatch",
            async (conn, ct) =>
            {
                if (deliveries.Count <= BatchMarkChunkSize)
                {
                    return await provider.MarkPublishedBatchAsync(conn, _options.Schema, deliveries, utcNowOverride, _options.CommandTimeout, ct)
                        .ConfigureAwait(false);
                }

                var lost = new List<Guid>();
                for (var offset = 0; offset < deliveries.Count; offset += BatchMarkChunkSize)
                {
                    var len = Math.Min(BatchMarkChunkSize, deliveries.Count - offset);
                    var chunk = deliveries is OutboxLeaseRef[] arr
                        ? new ArraySegment<OutboxLeaseRef>(arr, offset, len)
                        : deliveries.Skip(offset).Take(len).ToArray();
                    var chunkLost = await provider.MarkPublishedBatchAsync(conn, _options.Schema, chunk, utcNowOverride, _options.CommandTimeout, ct)
                        .ConfigureAwait(false);
                    lost.AddRange(chunkLost);
                }

                return (IReadOnlyList<Guid>)lost;
            },
            cancellationToken).ConfigureAwait(false);
    }

    public Task<bool> Reschedule(
        Guid deliveryId,
        Guid leaseToken,
        TimeSpan delay,
        string error,
        CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(delay, TimeSpan.Zero);
        ArgumentException.ThrowIfNullOrEmpty(error);

        var nextAttemptOverride = GetNextAttemptOverride(delay);
        var sanitizedError = DapperEnvelopeMapper.TruncateError(error);
        return ExecuteWithRetryAsync(
            "Reschedule",
            (conn, ct) => provider.RescheduleAsync(
                conn,
                _options.Schema,
                deliveryId,
                leaseToken,
                delay,
                nextAttemptOverride,
                sanitizedError,
                _options.CommandTimeout,
                ct),
            cancellationToken);
    }

    public Task<bool> MarkDeadLettered(
        Guid deliveryId,
        Guid leaseToken,
        string error,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(error);

        var utcNowOverride = GetUtcNowOverride();
        var sanitizedError = DapperEnvelopeMapper.TruncateError(error);
        return ExecuteWithRetryAsync(
            "MarkDeadLettered",
            (conn, ct) => provider.MarkDeadLetteredAsync(
                conn,
                _options.Schema,
                deliveryId,
                leaseToken,
                utcNowOverride,
                sanitizedError,
                _options.CommandTimeout,
                ct),
            cancellationToken);
    }

    public Task<bool> ReleaseLease(
        Guid deliveryId,
        Guid leaseToken,
        CancellationToken cancellationToken = default) =>
        ExecuteWithRetryAsync(
            "ReleaseLease",
            (conn, ct) => provider.ReleaseLeaseAsync(conn, _options.Schema, deliveryId, leaseToken, _options.CommandTimeout, ct),
            cancellationToken);

    public Task<OutboxStatistics> GetStatistics(CancellationToken cancellationToken = default) =>
        ExecuteWithRetryAsync(
            "GetStatistics",
            (conn, ct) => provider.GetStatisticsAsync(conn, _options.Schema, _options.CommandTimeout, ct),
            cancellationToken);

    public Task<IReadOnlyList<OutboxDeadLetteredDelivery>> GetDeadLettered(
        int maxCount,
        CancellationToken cancellationToken = default)
    {
        if (maxCount is < 1 or > MaxAdminLimit)
        {
            throw new ArgumentOutOfRangeException(
                nameof(maxCount),
                maxCount,
                $"GetDeadLettered requires maxCount between 1 and {MaxAdminLimit}.");
        }

        return ExecuteWithRetryAsync(
            "GetDeadLettered",
            (conn, ct) => provider.GetDeadLetteredAsync(conn, _options.Schema, maxCount, _options.CommandTimeout, ct),
            cancellationToken);
    }

    public Task<int> Replay(
        IReadOnlyCollection<Guid> deliveryIds,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(deliveryIds);
        if (deliveryIds.Count > MaxAdminLimit)
        {
            throw new ArgumentOutOfRangeException(
                nameof(deliveryIds),
                deliveryIds.Count,
                $"Replay supports at most {MaxAdminLimit} delivery IDs per call.");
        }

        cancellationToken.ThrowIfCancellationRequested();
        if (deliveryIds.Count == 0)
        {
            return Task.FromResult(0);
        }

        var uniqueIds = deliveryIds.Distinct().ToArray();
        var utcNowOverride = GetUtcNowOverride();
        return ExecuteWithRetryAsync(
            "Replay",
            (conn, ct) => provider.ReplayAsync(conn, _options.Schema, uniqueIds, utcNowOverride, _options.CommandTimeout, ct),
            cancellationToken);
    }

    public Task<bool> CancelScheduled(string messageId, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(messageId);
        return ExecuteWithRetryAsync(
            "CancelScheduled",
            (conn, ct) => provider.CancelScheduledAsync(conn, _options.Schema, messageId, _options.CommandTimeout, ct),
            cancellationToken);
    }

    public Task<int> DeletePublishedOlderThan(
        TimeSpan age,
        int batchSize,
        CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(age, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(batchSize);

        var cutoffOverride = GetCutoffOverride(age);
        return ExecuteWithRetryAsync(
            "DeletePublishedOlderThan",
            (conn, ct) => provider.DeletePublishedOutboxOlderThanAsync(conn, _options.Schema, age, cutoffOverride, batchSize, _options.CommandTimeout, ct),
            cancellationToken);
    }

    public Task<int> DeleteProcessedInboxOlderThan(
        TimeSpan age,
        int batchSize,
        CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(age, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(batchSize);

        var cutoffOverride = GetCutoffOverride(age);
        return ExecuteWithRetryAsync(
            "DeleteProcessedInboxOlderThan",
            (conn, ct) => provider.DeleteProcessedInboxOlderThanAsync(conn, _options.Schema, age, cutoffOverride, batchSize, _options.CommandTimeout, ct),
            cancellationToken);
    }

    public Task<int> DeleteCompletedSagasOlderThan(
        TimeSpan age,
        int batchSize,
        CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(age, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(batchSize);

        var cutoffOverride = GetCutoffOverride(age);
        return ExecuteWithRetryAsync(
            "DeleteCompletedSagasOlderThan",
            (conn, ct) => provider.DeleteCompletedSagasOlderThanAsync(conn, _options.Schema, age, cutoffOverride, batchSize, _options.CommandTimeout, ct),
            cancellationToken);
    }

    private Task<T> ExecuteWithRetryAsync<T>(
        string operation,
        Func<DbConnection, CancellationToken, Task<T>> work,
        CancellationToken cancellationToken)
    {
        return DapperConflictRetry.ExecuteAsync(
            provider,
            operation,
            timeProvider,
            logger,
            async ct =>
            {
                var connection = provider.CreateConnection(serviceProvider, _options, logger);
                await using (connection.ConfigureAwait(false))
                {
                    await connection.OpenAsync(ct).ConfigureAwait(false);
                    return await work(connection, ct).ConfigureAwait(false);
                }
            },
            cancellationToken);
    }

    private DateTime? GetUtcNowOverride() =>
        ReferenceEquals(timeProvider, TimeProvider.System) ? null : timeProvider.GetUtcNow().UtcDateTime;

    private DateTime? GetCutoffOverride(TimeSpan age) =>
        ReferenceEquals(timeProvider, TimeProvider.System) ? null : SafeSubtract(timeProvider.GetUtcNow().UtcDateTime, age);

    private DateTime? GetNextAttemptOverride(TimeSpan delay) =>
        ReferenceEquals(timeProvider, TimeProvider.System) ? null : SafeAdd(timeProvider.GetUtcNow().UtcDateTime, delay);

    private static DateTime SafeAdd(DateTime utcNow, TimeSpan delay)
    {
        var max = DateTime.MaxValue - utcNow;
        return delay >= max ? DateTime.MaxValue : utcNow.Add(delay);
    }

    private static DateTime SafeSubtract(DateTime utcNow, TimeSpan age)
    {
        var max = utcNow - DateTime.MinValue;
        return age >= max ? DateTime.MinValue : utcNow.Subtract(age);
    }
}
