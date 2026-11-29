namespace Aster.Messaging.Persistence;

/// <summary>
/// Persistence store contract for batched retention cleanup of published outbox messages and processed inbox entries.
/// </summary>
public interface IMessagingCleanupStore
{
    /// <summary>
    /// Deletes up to <paramref name="batchSize"/> outbox messages (and their cascaded deliveries) whose deliveries
    /// are all <see cref="OutboxDeliveryStatus.Published"/> and older than <paramref name="age"/>.
    /// Never deletes messages with any <see cref="OutboxDeliveryStatus.Pending"/>, <see cref="OutboxDeliveryStatus.Leased"/>,
    /// or <see cref="OutboxDeliveryStatus.DeadLettered"/> delivery.
    /// </summary>
    /// <param name="age">The minimum age since publication before a message becomes eligible for deletion.</param>
    /// <param name="batchSize">The maximum number of outbox messages to delete in a single batch.</param>
    /// <param name="cancellationToken">A token to observe while deleting records.</param>
    /// <returns>The number of outbox messages deleted.</returns>
    Task<int> DeletePublishedOlderThan(
        TimeSpan age,
        int batchSize,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Deletes up to <paramref name="batchSize"/> processed inbox records older than <paramref name="age"/>.
    /// </summary>
    /// <param name="age">The minimum age since processing before an inbox record becomes eligible for deletion.</param>
    /// <param name="batchSize">The maximum number of inbox records to delete in a single batch.</param>
    /// <param name="cancellationToken">A token to observe while deleting records.</param>
    /// <returns>The number of inbox records deleted.</returns>
    Task<int> DeleteProcessedInboxOlderThan(
        TimeSpan age,
        int batchSize,
        CancellationToken cancellationToken = default);
}
