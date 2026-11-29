namespace Aster.Messaging.Persistence;

/// <summary>
/// Prefix constants used to encode publish and point-to-point send targets in outbox delivery destinations.
/// </summary>
public static class OutboxDestinations
{
    /// <summary>
    /// Prefix for broadcast publish destinations (<c>"publish:&lt;message-type&gt;/v&lt;schema-version&gt;"</c>).
    /// </summary>
    public const string PublishPrefix = "publish:";

    /// <summary>
    /// Prefix for point-to-point send destinations (<c>"send:&lt;endpoint-name&gt;"</c>).
    /// </summary>
    public const string SendPrefix = "send:";
}
