using Aster.Messaging.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Diagnostics.HealthChecks;

namespace Aster.Messaging.HealthChecks;

internal sealed class AsterMessagingHealthCheck(IServiceProvider serviceProvider) : IHealthCheck
{
    public Task<HealthCheckResult> CheckHealthAsync(
        HealthCheckContext context,
        CancellationToken cancellationToken = default)
    {
        var busState = serviceProvider.GetService<IMessageBusState>();
        if (busState is null || !busState.IsStarted)
        {
            return Task.FromResult(new HealthCheckResult(
                context.Registration.FailureStatus,
                description: "bus-not-started"));
        }

        var topology = serviceProvider.GetService<IMessagingTopology>();
        if (topology is null || topology.Transports.Count == 0)
        {
            return Task.FromResult(HealthCheckResult.Healthy(description: "healthy"));
        }

        var data = new Dictionary<string, object>(topology.Transports.Count, StringComparer.Ordinal);
        var worstStatus = TransportHealthStatus.Healthy;
        var worstDescription = "healthy";

        foreach (var transportName in topology.Transports)
        {
            var health = busState.GetTransportHealth(transportName);
            var code = string.IsNullOrWhiteSpace(health.Description)
                ? health.Status switch
                {
                    TransportHealthStatus.Healthy => "healthy",
                    TransportHealthStatus.Degraded => "degraded",
                    _ => "unhealthy",
                }
                : health.Description;

            data[transportName] = code;

            if ((int)health.Status > (int)worstStatus)
            {
                worstStatus = health.Status;
                worstDescription = code;
            }
        }

        var result = worstStatus switch
        {
            TransportHealthStatus.Unhealthy => new HealthCheckResult(
                context.Registration.FailureStatus,
                description: worstDescription,
                data: data),
            TransportHealthStatus.Degraded => HealthCheckResult.Degraded(
                description: worstDescription,
                data: data),
            _ => HealthCheckResult.Healthy(
                description: "healthy",
                data: data),
        };

        return Task.FromResult(result);
    }
}
