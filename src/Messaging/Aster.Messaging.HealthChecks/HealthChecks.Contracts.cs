namespace Aster.Messaging.HealthChecks;

/// <summary>
/// Configuration options for the ASTER outbox readiness health check.
/// </summary>
public sealed class AsterOutboxHealthCheckOptions
{
    /// <summary>
    /// Gets or sets the pending delivery count threshold at or above which the health check reports Degraded. Defaults to 10,000.
    /// </summary>
    public long DegradedPendingThreshold { get; set; } = 10_000;

    /// <summary>
    /// Gets or sets the oldest due pending delivery age threshold at or above which the health check reports Degraded. Defaults to 5 minutes.
    /// </summary>
    public TimeSpan DegradedOldestPendingAge { get; set; } = TimeSpan.FromMinutes(5);

    /// <summary>
    /// Gets or sets the dead-lettered delivery count threshold at or above which the health check reports Unhealthy.
    /// Defaults to <see cref="long.MaxValue"/> (dead-letter count alone never triggers Unhealthy by default).
    /// </summary>
    public long UnhealthyDeadLetteredThreshold { get; set; } = long.MaxValue;

    /// <summary>
    /// Gets or sets the maximum duration allowed when querying outbox statistics on demand. Defaults to 5 seconds.
    /// </summary>
    public TimeSpan QueryTimeout { get; set; } = TimeSpan.FromSeconds(5);
}
