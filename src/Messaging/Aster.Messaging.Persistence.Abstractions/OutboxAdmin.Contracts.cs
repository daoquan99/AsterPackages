namespace Aster.Messaging.Persistence;

/// <summary>
/// Aggregate counts and backlog age snapshot of outbox deliveries.
/// </summary>
/// <param name="Pending">Number of deliveries currently in Pending state.</param>
/// <param name="Leased">Number of deliveries currently in Leased state.</param>
/// <param name="DeadLettered">Number of deliveries currently in DeadLettered state.</param>
/// <param name="OldestPendingAge">Elapsed age of the oldest due pending delivery, or <see langword="null"/> if none are due.</param>
public sealed record OutboxStatistics(long Pending, long Leased, long DeadLettered, TimeSpan? OldestPendingAge);

/// <summary>
/// Safe diagnostic metadata for a dead-lettered outbox delivery. Never includes payload or user headers.
/// </summary>
/// <param name="DeliveryId">The unique outbox delivery identifier.</param>
/// <param name="MessageId">The originating message identifier.</param>
/// <param name="MessageType">The message contract type name.</param>
/// <param name="SchemaVersion">The message contract schema version.</param>
/// <param name="TransportName">The target logical transport name.</param>
/// <param name="Destination">The delivery destination descriptor.</param>
/// <param name="AttemptCount">The number of delivery attempts performed.</param>
/// <param name="DeadLetteredAtUtc">The UTC timestamp when the delivery was dead-lettered.</param>
/// <param name="LastError">The bounded, non-sensitive summary of the last error, if any.</param>
public sealed record OutboxDeadLetteredDelivery(
    Guid DeliveryId,
    string MessageId,
    string MessageType,
    int SchemaVersion,
    string TransportName,
    string Destination,
    int AttemptCount,
    DateTime? DeadLetteredAtUtc,
    string? LastError);

/// <summary>
/// Administrative operations for monitoring, replaying dead-lettered outbox deliveries, and cancelling scheduled outbox messages.
/// </summary>
public interface IOutboxAdmin
{
    /// <summary>
    /// Returns aggregate counts and oldest due pending age for outbox deliveries.
    /// </summary>
    /// <param name="cancellationToken">A token to observe while querying statistics.</param>
    /// <returns>The current <see cref="OutboxStatistics"/> snapshot.</returns>
    Task<OutboxStatistics> GetStatistics(CancellationToken cancellationToken = default);

    /// <summary>
    /// Returns up to <paramref name="maxCount"/> dead-lettered outbox deliveries ordered oldest first (1 to 1,000).
    /// </summary>
    /// <param name="maxCount">Maximum number of deliveries to return (1 to 1,000).</param>
    /// <param name="cancellationToken">A token to observe while querying.</param>
    /// <returns>A read-only list of dead-lettered delivery metadata.</returns>
    Task<IReadOnlyList<OutboxDeadLetteredDelivery>> GetDeadLettered(int maxCount, CancellationToken cancellationToken = default);

    /// <summary>
    /// Resets dead-lettered deliveries identified by <paramref name="deliveryIds"/> back to Pending for redelivery (up to 1,000 IDs).
    /// Non-dead-lettered or unknown IDs are ignored.
    /// </summary>
    /// <param name="deliveryIds">The dead-lettered delivery identifiers to replay.</param>
    /// <param name="cancellationToken">A token to observe while replaying.</param>
    /// <returns>The number of deliveries transitioned back to Pending.</returns>
    Task<int> Replay(IReadOnlyCollection<Guid> deliveryIds, CancellationToken cancellationToken = default);

    /// <summary>
    /// Cancels a scheduled outbox message (and all of its deliveries) only if every delivery is still Pending.
    /// </summary>
    /// <param name="messageId">The message identifier to cancel.</param>
    /// <param name="cancellationToken">A token to observe while cancelling.</param>
    /// <returns><see langword="true"/> if the message and its pending deliveries were deleted; otherwise <see langword="false"/>.</returns>
    Task<bool> CancelScheduled(string messageId, CancellationToken cancellationToken = default);
}

/// <summary>
/// Deletes completed saga state rows that have exceeded the configured retention window.
/// </summary>
public interface ISagaCleanupStore
{
    /// <summary>
    /// Deletes up to <paramref name="batchSize"/> completed saga state rows older than <paramref name="age"/>.
    /// </summary>
    /// <param name="age">Minimum elapsed retention age since completion.</param>
    /// <param name="batchSize">Maximum number of rows to delete in a single batch.</param>
    /// <param name="cancellationToken">A token to observe while deleting.</param>
    /// <returns>The number of deleted saga state rows.</returns>
    Task<int> DeleteCompletedSagasOlderThan(TimeSpan age, int batchSize, CancellationToken cancellationToken = default);
}
