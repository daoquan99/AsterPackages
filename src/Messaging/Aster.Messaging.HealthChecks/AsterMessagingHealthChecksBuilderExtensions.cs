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
    /// <exception cref="ArgumentNullException"><paramref name="builder"/> or <paramref name="name"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="name"/> is empty or whitespace.</exception>
    public static IHealthChecksBuilder AddAsterMessaging(
        this IHealthChecksBuilder builder,
        string name = "aster-messaging",
        HealthStatus? failureStatus = null,
        IEnumerable<string>? tags = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);

        return builder.Add(new HealthCheckRegistration(
            name,
            sp => new AsterMessagingHealthCheck(sp),
            failureStatus,
            tags));
    }

    /// <summary>
    /// Registers a readiness health check inspecting ASTER outbox backlog statistics.
    /// Intended for readiness probes only (not liveness probes).
    /// </summary>
    /// <param name="builder">The health checks builder.</param>
    /// <param name="configure">Optional callback to configure backlog thresholds and query timeout.</param>
    /// <param name="name">The health check name. Defaults to <c>"aster-outbox"</c>.</param>
    /// <param name="tags">Optional health check tags.</param>
    /// <returns>The <paramref name="builder"/> for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="builder"/> or <paramref name="name"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="name"/> is empty or whitespace.</exception>
    /// <exception cref="ArgumentOutOfRangeException">One or more <see cref="AsterOutboxHealthCheckOptions"/> values are out of range.</exception>
    public static IHealthChecksBuilder AddAsterOutbox(
        this IHealthChecksBuilder builder,
        Action<AsterOutboxHealthCheckOptions>? configure = null,
        string name = "aster-outbox",
        IEnumerable<string>? tags = null)
    {
        ArgumentNullException.ThrowIfNull(builder);
        ArgumentException.ThrowIfNullOrWhiteSpace(name);

        var options = new AsterOutboxHealthCheckOptions();
        configure?.Invoke(options);
        ValidateOutboxOptions(options, nameof(configure));

        return builder.Add(new HealthCheckRegistration(
            name,
            sp => new AsterOutboxHealthCheck(sp, options),
            failureStatus: null,
            tags: tags));
    }

    private static void ValidateOutboxOptions(AsterOutboxHealthCheckOptions options, string paramName)
    {
        if (options.DegradedPendingThreshold < 1)
        {
            throw new ArgumentOutOfRangeException(
                paramName,
                options.DegradedPendingThreshold,
                "AsterOutboxHealthCheckOptions.DegradedPendingThreshold must be at least 1.");
        }

        if (options.DegradedOldestPendingAge <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(
                paramName,
                options.DegradedOldestPendingAge,
                "AsterOutboxHealthCheckOptions.DegradedOldestPendingAge must be greater than zero.");
        }

        if (options.UnhealthyDeadLetteredThreshold < 1)
        {
            throw new ArgumentOutOfRangeException(
                paramName,
                options.UnhealthyDeadLetteredThreshold,
                "AsterOutboxHealthCheckOptions.UnhealthyDeadLetteredThreshold must be at least 1.");
        }

        if (options.QueryTimeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(
                paramName,
                options.QueryTimeout,
                "AsterOutboxHealthCheckOptions.QueryTimeout must be greater than zero.");
        }
    }
}
