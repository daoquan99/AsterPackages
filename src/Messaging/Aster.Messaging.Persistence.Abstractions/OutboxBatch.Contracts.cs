namespace Aster.Messaging.Persistence;

/// <summary>
/// Identifies a leased outbox delivery by its row identifier and active lease token for batch mark operations.
/// </summary>
/// <param name="DeliveryId">The identifier of the leased outbox delivery row.</param>
/// <param name="LeaseToken">The lease token obtained from <see cref="IOutboxStore.Claim"/>.</param>
public readonly record struct OutboxLeaseRef(Guid DeliveryId, Guid LeaseToken);

/// <summary>
/// Persistence store capability contract for batch-marking leased outbox deliveries as published.
/// Implementations must be safe for concurrent calls (including the <see cref="IOutboxStore"/> methods of the same instance).
/// </summary>
public interface IOutboxBatchStore
{
    /// <summary>
    /// Marks leased deliveries as published in chunks of at most 500 items per database round-trip,
    /// applying the exact column effects of <see cref="IOutboxStore.MarkPublished"/> for every delivery
    /// whose lease remains active and matches <see cref="OutboxLeaseRef.LeaseToken"/>.
    /// </summary>
    /// <param name="deliveries">The leased deliveries to mark published (empty returns empty; more than 5000 throws <see cref="ArgumentOutOfRangeException"/>).</param>
    /// <param name="cancellationToken">A token to observe while updating the store.</param>
    /// <returns>
    /// The <see cref="OutboxLeaseRef.DeliveryId"/> values that were not updated because the lease was lost or stale.
    /// Does not throw for lost leases.
    /// </returns>
    /// <exception cref="ArgumentNullException"><paramref name="deliveries"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="deliveries"/> contains more than 5000 items.</exception>
    Task<IReadOnlyList<Guid>> MarkPublishedBatch(
        IReadOnlyList<OutboxLeaseRef> deliveries,
        CancellationToken cancellationToken = default);
}

/// <summary>
/// Controls whether transactional inbox middleware checks for an existing inbox record before opening a database transaction.
/// </summary>
public enum InboxDuplicateCheck
{
    /// <summary>
    /// Opens a transaction and attempts the inbox insert directly, catching duplicate key violations (default).
    /// </summary>
    InsertFirst = 0,

    /// <summary>
    /// Performs a lightweight non-transactional existence query before opening a transaction; the transactional insert remains authoritative.
    /// </summary>
    CheckFirst = 1,
}
