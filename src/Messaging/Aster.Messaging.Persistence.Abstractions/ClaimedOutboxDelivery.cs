namespace Aster.Messaging.Persistence;

/// <summary>
/// Represents an outbox delivery row leased by an <see cref="IOutboxStore"/> for dispatch.
/// </summary>
/// <param name="DeliveryId">The unique identifier of the delivery row.</param>
/// <param name="LeaseToken">The per-claim lease token required to complete, reschedule, dead-letter, or release the lease.</param>
/// <param name="AttemptCount">The 1-based attempt count after claiming this delivery.</param>
/// <param name="TransportName">The canonical logical transport name targeted by this delivery.</param>
/// <param name="Destination">The encoded destination string prefixed with <see cref="OutboxDestinations.PublishPrefix"/> or <see cref="OutboxDestinations.SendPrefix"/>.</param>
/// <param name="RoutingKey">An optional routing key associated with the delivery.</param>
/// <param name="Envelope">The reconstructed transport-neutral message envelope.</param>
public sealed record ClaimedOutboxDelivery(
    Guid DeliveryId,
    Guid LeaseToken,
    int AttemptCount,
    string TransportName,
    string Destination,
    string? RoutingKey,
    MessageEnvelope Envelope);
