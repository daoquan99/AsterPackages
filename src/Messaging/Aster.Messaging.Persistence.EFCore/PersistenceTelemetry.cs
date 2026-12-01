using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Reflection;

namespace Aster.Messaging.Persistence.EntityFrameworkCore;

/// <summary>
/// BCL-only tracing and metrics for EF Core ASTER Messaging persistence cleanup (tech-design-p6-p9 §2.7, §R1.6; ADR-018).
/// </summary>
internal sealed class PersistenceTelemetry : IDisposable
{
    public const string Kind = "kind";

    private readonly Counter<long>? _cleanupDeleted;

    public PersistenceTelemetry(IServiceProvider? serviceProvider = null)
        : this(IsTelemetryEnabled(serviceProvider))
    {
    }

    internal PersistenceTelemetry(bool enabled)
    {
        if (!enabled)
        {
            return;
        }

        var version = typeof(PersistenceTelemetry).Assembly
            .GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion;
        Source = new ActivitySource(AsterTelemetry.PersistenceSourceName, version);
        Meter = new Meter(AsterTelemetry.PersistenceSourceName, version);

        _cleanupDeleted = Meter.CreateCounter<long>(
            "aster.messaging.cleanup.deleted",
            "{row}",
            "Number of expired persistence rows deleted by background cleanup.");
    }

    public ActivitySource? Source { get; }

    public Meter? Meter { get; }

    public bool Enabled => Source is not null;

    public void RecordCleanupDeleted(string kind, long count)
    {
        if (_cleanupDeleted is null || count <= 0)
        {
            return;
        }

        var tags = new TagList
        {
            { Kind, kind },
        };
        _cleanupDeleted.Add(count, tags);
    }

    public void Dispose()
    {
        Source?.Dispose();
        Meter?.Dispose();
    }

    private static bool IsTelemetryEnabled(IServiceProvider? serviceProvider)
    {
        if (serviceProvider is null)
        {
            return true;
        }

        if (serviceProvider.GetService(typeof(MessagingTelemetryOptions)) is MessagingTelemetryOptions opts && !opts.Enabled)
        {
            return false;
        }

        return RuntimeConfigurationInspector.IsTelemetryEnabled(serviceProvider);
    }
}

internal static class RuntimeConfigurationInspector
{
    private static readonly Type? RuntimeConfigType =
        typeof(IMessageBusState).Assembly.GetType("Aster.Messaging.MessagingRuntimeConfiguration");

    private static readonly PropertyInfo? TelemetryEnabledProp =
        RuntimeConfigType?.GetProperty("TelemetryEnabled", BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic);

    private static readonly PropertyInfo? EndpointBindingsProp =
        RuntimeConfigType?.GetProperty("EndpointBindings", BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic);

    private static readonly Type? EndpointBindingType =
        typeof(IMessageBusState).Assembly.GetType("Aster.Messaging.EndpointBinding");

    private static readonly PropertyInfo? BindingConsumerTypeProp =
        EndpointBindingType?.GetProperty("ConsumerType", BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic);

    private static readonly PropertyInfo? BindingEndpointProp =
        EndpointBindingType?.GetProperty("Endpoint", BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic);

    private static readonly PropertyInfo? BindingRetryPolicyProp =
        EndpointBindingType?.GetProperty("RetryPolicy", BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic);

    private static readonly PropertyInfo? ExponentialMaxAttemptsProp =
        typeof(ExponentialBackoffRetryPolicy).GetProperty("MaxAttempts", BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic);

    public static bool IsTelemetryEnabled(IServiceProvider serviceProvider)
    {
        if (RuntimeConfigType is null || TelemetryEnabledProp is null)
        {
            return true;
        }

        var config = serviceProvider.GetService(RuntimeConfigType);
        if (config is null)
        {
            return true;
        }

        return TelemetryEnabledProp.GetValue(config) as bool? ?? true;
    }

    public static IReadOnlyDictionary<Type, (string EndpointName, int? MaxAttempts, bool RetriesEnabled)> GetConsumerRetryInfo(IServiceProvider serviceProvider)
    {
        var result = new Dictionary<Type, (string EndpointName, int? MaxAttempts, bool RetriesEnabled)>();
        if (RuntimeConfigType is null || EndpointBindingsProp is null || BindingConsumerTypeProp is null || BindingRetryPolicyProp is null)
        {
            return result;
        }

        var config = serviceProvider.GetService(RuntimeConfigType);
        if (config is null || EndpointBindingsProp.GetValue(config) is not System.Collections.IEnumerable bindings)
        {
            return result;
        }

        foreach (var binding in bindings)
        {
            if (binding is null)
            {
                continue;
            }

            if (BindingConsumerTypeProp.GetValue(binding) is not Type consumerType)
            {
                continue;
            }

            var endpointName = (BindingEndpointProp?.GetValue(binding) as Transport.EndpointDefinition)?.Name ?? consumerType.Name;
            var retryPolicy = BindingRetryPolicyProp.GetValue(binding) as IRetryPolicy;

            int? maxAttempts = null;
            bool retriesEnabled = false;
            if (retryPolicy is ExponentialBackoffRetryPolicy backoff)
            {
                var attempts = ExponentialMaxAttemptsProp?.GetValue(backoff) as int?;
                maxAttempts = attempts;
                retriesEnabled = attempts > 1;
            }
            else if (retryPolicy is not null)
            {
                try
                {
                    retriesEnabled = retryPolicy.GetRetryDelay(1, new TimeoutException()) is not null;
                }
                catch
                {
                    retriesEnabled = false;
                }
            }

            result[consumerType] = (endpointName, maxAttempts, retriesEnabled);
        }

        return result;
    }
}
