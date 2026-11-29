namespace Aster.Messaging.Persistence;

/// <summary>
/// Persistence store contract for claiming and updating outbox deliveries.
/// </summary>
public interface IOutboxStore
{
    /// <summary>
    /// Atomically claims up to <paramref name="batchSize"/> due or lease-expired outbox deliveries
    /// targeting any transport in <paramref name="transportNames"/>.
    /// </summary>
    /// <param name="batchSize">The maximum number of deliveries to claim.</param>
    /// <param name="leaseDuration">The duration for which claimed deliveries remain leased.</param>
    /// <param name="transportNames">The logical transport names handled by this process; deliveries for other transports are ignored.</param>
    /// <param name="cancellationToken">A token to observe while claiming deliveries.</param>
    /// <returns>The claimed deliveries ordered by scheduled attempt time then creation time.</returns>
    Task<IReadOnlyList<ClaimedOutboxDelivery>> Claim(
        int batchSize,
        TimeSpan leaseDuration,
        IReadOnlyCollection<string> transportNames,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Marks a leased delivery as published if <paramref name="leaseToken"/> still matches the active lease.
    /// </summary>
    /// <param name="deliveryId">The identifier of the delivery row.</param>
    /// <param name="leaseToken">The lease token obtained from <see cref="Claim"/>.</param>
    /// <param name="cancellationToken">A token to observe while updating the store.</param>
    /// <returns><see langword="true"/> if the delivery was updated; <see langword="false"/> if the lease was lost or stale.</returns>
    Task<bool> MarkPublished(
        Guid deliveryId,
        Guid leaseToken,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Reschedules a leased delivery back to <see cref="OutboxDeliveryStatus.Pending"/> after <paramref name="delay"/>
    /// if <paramref name="leaseToken"/> still matches the active lease.
    /// </summary>
    /// <param name="deliveryId">The identifier of the delivery row.</param>
    /// <param name="leaseToken">The lease token obtained from <see cref="Claim"/>.</param>
    /// <param name="delay">The delay before the next attempt, computed relative to the database UTC clock.</param>
    /// <param name="error">A non-sensitive error summary (truncated to at most 4000 characters; must not contain payload or secrets).</param>
    /// <param name="cancellationToken">A token to observe while updating the store.</param>
    /// <returns><see langword="true"/> if the delivery was rescheduled; <see langword="false"/> if the lease was lost or stale.</returns>
    Task<bool> Reschedule(
        Guid deliveryId,
        Guid leaseToken,
        TimeSpan delay,
        string error,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Marks a leased delivery as <see cref="OutboxDeliveryStatus.DeadLettered"/> if <paramref name="leaseToken"/>
    /// still matches the active lease.
    /// </summary>
    /// <param name="deliveryId">The identifier of the delivery row.</param>
    /// <param name="leaseToken">The lease token obtained from <see cref="Claim"/>.</param>
    /// <param name="error">A non-sensitive error summary (truncated to at most 4000 characters; must not contain payload or secrets).</param>
    /// <param name="cancellationToken">A token to observe while updating the store.</param>
    /// <returns><see langword="true"/> if the delivery was dead-lettered; <see langword="false"/> if the lease was lost or stale.</returns>
    Task<bool> MarkDeadLettered(
        Guid deliveryId,
        Guid leaseToken,
        string error,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Releases a leased delivery back to <see cref="OutboxDeliveryStatus.Pending"/> without penalizing its attempt count
    /// if <paramref name="leaseToken"/> still matches the active lease.
    /// </summary>
    /// <param name="deliveryId">The identifier of the delivery row.</param>
    /// <param name="leaseToken">The lease token obtained from <see cref="Claim"/>.</param>
    /// <param name="cancellationToken">A token to observe while updating the store.</param>
    /// <returns><see langword="true"/> if the lease was released; <see langword="false"/> if the lease was lost or stale.</returns>
    Task<bool> ReleaseLease(
        Guid deliveryId,
        Guid leaseToken,
        CancellationToken cancellationToken = default);
}
