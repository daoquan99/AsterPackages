using Aster.Messaging.HealthChecks;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Health check registration extensions for ASTER Messaging transports and outbox backlog readiness.
/// </summary>
public static class AsterMessagingHealthChecksBuilderExtensions
{
    /// <summary>
    /// Registers a readiness health check inspecting the ASTER Messaging bus state and all registered transports.
    /// </summary>
    /// <param name="builder">The health checks builder.</param>
    /// <param name="name">The health check name. Defaults to <c>"aster-messaging"</c>.</param>
    /// <param name="failureStatus">Optional failure status override when unhealthy.</param>
    /// <param name="tags">Optional health check tags.</param>
    /// <returns>The <paramref name="builder"/> for chaining.</returns>
    public static IHealthChecksBuilder AddAsterMessaging(
        this IHealthChecksBuilder builder,
        string name = "aster-messaging",
        HealthStatus? failureStatus = null,
        IEnumerable<string>? tags = null) =>
        throw new NotImplementedException("Planned: w2-persistence");

    /// <summary>
    /// Registers a readiness health check inspecting ASTER outbox backlog statistics.
    /// </summary>
    /// <param name="builder">The health checks builder.</param>
    /// <param name="configure">Optional callback to configure backlog thresholds and query timeout.</param>
    /// <param name="name">The health check name. Defaults to <c>"aster-outbox"</c>.</param>
    /// <param name="tags">Optional health check tags.</param>
    /// <returns>The <paramref name="builder"/> for chaining.</returns>
    public static IHealthChecksBuilder AddAsterOutbox(
        this IHealthChecksBuilder builder,
        Action<AsterOutboxHealthCheckOptions>? configure = null,
        string name = "aster-outbox",
        IEnumerable<string>? tags = null) =>
        throw new NotImplementedException("Planned: w2-persistence");
}
