namespace Aster.Messaging.Persistence;

/// <summary>
/// Represents the lifecycle state of a persisted outbox delivery row.
/// </summary>
public enum OutboxDeliveryStatus : byte
{
    /// <summary>
    /// The delivery is waiting to be claimed by a dispatcher.
    /// </summary>
    Pending = 0,

    /// <summary>
    /// The delivery is currently leased by a dispatcher for publishing.
    /// </summary>
    Leased = 1,

    /// <summary>
    /// The delivery was published and confirmed by the target transport.
    /// </summary>
    Published = 2,

    /// <summary>
    /// The delivery permanently failed or exhausted retries and will not be retried automatically.
    /// </summary>
    DeadLettered = 3,
}
