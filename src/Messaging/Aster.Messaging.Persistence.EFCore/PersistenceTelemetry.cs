using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Reflection;

namespace Aster.Messaging.Persistence.EntityFrameworkCore;

/// <summary>
/// BCL-only tracing and metrics for ASTER Messaging persistence (tech-design-p6-p9 §2.7, §R1.6; ADR-018).
/// </summary>
internal sealed class PersistenceTelemetry : IDisposable
{
    public const string UnknownContract = "_unknown";
    public const string OtherDestination = "_other";
    public const string OtherErrorType = "_OTHER";
    public const int MaxErrorTypeLength = 256;
    public const int MaxTraceStateLength = 512;
    public const int MaxMessageIdLength = 128;
    public const int MaxShortMetadataLength = 128;
    public const string DispatchErrorStatusDescription = "Outbox dispatch failed.";

    // Span attribute keys (OTel messaging semantic conventions >= 1.27 plus ASTER-specific keys).
    public const string MessagingSystem = "messaging.system";
    public const string OperationType = "messaging.operation.type";
    public const string OperationName = "messaging.operation.name";
    public const string DestinationName = "messaging.destination.name";
    public const string MessageId = "messaging.message.id";
    public const string ConversationId = "messaging.message.conversation_id";
    public const string BodySize = "messaging.message.body.size";
    public const string ErrorType = "error.type";
    public const string TransportName = "aster.transport.name";
    public const string EndpointName = "aster.endpoint.name";
    public const string MessageType = "aster.message.type";
    public const string SchemaVersion = "aster.message.schema_version";
    public const string DeliveryAttempt = "aster.delivery.attempt";

    // Metric tag keys.
    public const string Outcome = "outcome";
    public const string Kind = "kind";

    private readonly Counter<long>? _outboxDispatched;
    private readonly Counter<long>? _cleanupDeleted;
    private readonly ConcurrentDictionary<Type, string> _metricErrorTypes = new();
    private volatile Func<OutboxStatistics?>? _statisticsProvider;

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

        _outboxDispatched = Meter.CreateCounter<long>(
            "aster.messaging.outbox.dispatched",
            "{delivery}",
            "Number of outbox delivery dispatch outcomes.");
        _cleanupDeleted = Meter.CreateCounter<long>(
            "aster.messaging.cleanup.deleted",
            "{row}",
            "Number of expired persistence rows deleted by background cleanup.");

        Meter.CreateObservableGauge<long>(
            "aster.messaging.outbox.pending",
            ObservePending,
            "{delivery}",
            "Latest snapshot count of pending outbox deliveries.");
        Meter.CreateObservableGauge<double>(
            "aster.messaging.outbox.oldest_pending_age",
            ObserveOldestPendingAge,
            "s",
            "Latest snapshot age in seconds of the oldest due pending outbox delivery.");
    }

    public ActivitySource? Source { get; }

    public Meter? Meter { get; }

    public bool Enabled => Source is not null;

    public void RegisterStatisticsProvider(Func<OutboxStatistics?> provider)
    {
        ArgumentNullException.ThrowIfNull(provider);
        _statisticsProvider = provider;
    }

    public DispatchActivityScope StartDispatch(
        ClaimedOutboxDelivery delivery,
        string transportTag,
        string destinationTag,
        string contractTag,
        string? endpointTag,
        string? messagingSystem)
    {
        var source = Source;
        if (source is null || !source.HasListeners())
        {
            return default;
        }

        ActivityLink[]? links = null;
        if (delivery.Envelope.TraceParent is { } traceParent)
        {
            string? traceState = null;
            if (delivery.Envelope.Headers is { } headers
                && headers.TryGetValue("tracestate", out var rawState)
                && rawState is { Length: <= MaxTraceStateLength })
            {
                traceState = rawState;
            }

            if (ActivityContext.TryParse(traceParent, traceState, isRemote: true, out var originalContext))
            {
                links = [new ActivityLink(originalContext)];
            }
        }

        var previous = Activity.Current;
        if (previous is not null)
        {
            Activity.Current = null;
        }

        var activity = source.StartActivity(
            "outbox dispatch " + delivery.TransportName,
            ActivityKind.Producer,
            parentContext: default,
            links: links);

        if (activity is null)
        {
            if (previous is not null)
            {
                Activity.Current = previous;
            }

            return default;
        }

        if (activity.IsAllDataRequested)
        {
            if (messagingSystem is not null)
            {
                activity.SetTag(MessagingSystem, messagingSystem);
            }

            activity.SetTag(OperationType, "send");
            activity.SetTag(OperationName, "dispatch");
            activity.SetTag(DestinationName, destinationTag);
            activity.SetTag(TransportName, transportTag);
            if (endpointTag is not null)
            {
                activity.SetTag(EndpointName, endpointTag);
            }

            activity.SetTag(MessageType, contractTag);
            if (delivery.Envelope.SchemaVersion >= 1)
            {
                activity.SetTag(SchemaVersion, delivery.Envelope.SchemaVersion);
            }

            if (delivery.Envelope.MessageId is { Length: > 0 and <= MaxMessageIdLength })
            {
                activity.SetTag(MessageId, delivery.Envelope.MessageId);
            }

            if (delivery.Envelope.CorrelationId is { Length: > 0 and <= MaxShortMetadataLength })
            {
                activity.SetTag(ConversationId, delivery.Envelope.CorrelationId);
            }

            activity.SetTag(BodySize, delivery.Envelope.Body.Length);
            activity.SetTag(DeliveryAttempt, delivery.AttemptCount);
        }

        return new DispatchActivityScope(activity, previous);
    }

    public static void SetError(Activity? activity, Exception? exception = null)
    {
        if (activity is null)
        {
            return;
        }

        activity.SetStatus(ActivityStatusCode.Error, DispatchErrorStatusDescription);
        if (exception is not null && activity.IsAllDataRequested)
        {
            activity.SetTag(ErrorType, SpanErrorType(exception));
        }
    }

    public void RecordOutboxDispatched(
        string outcome,
        string transportTag,
        string destinationTag,
        string contractTag,
        string? endpointTag,
        string? messagingSystem,
        Exception? error,
        FrozenSet<Assembly> userAssemblies)
    {
        if (_outboxDispatched is null)
        {
            return;
        }

        var tags = new TagList
        {
            { OperationName, "dispatch" },
            { TransportName, transportTag },
            { DestinationName, destinationTag },
            { MessageType, contractTag },
            { Outcome, outcome },
        };
        if (endpointTag is not null)
        {
            tags.Add(EndpointName, endpointTag);
        }

        if (messagingSystem is not null)
        {
            tags.Add(MessagingSystem, messagingSystem);
        }

        if (error is not null)
        {
            tags.Add(ErrorType, MetricErrorType(error, userAssemblies));
        }

        _outboxDispatched.Add(1, tags);
    }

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

    public static string SpanErrorType(Exception exception)
    {
        var fullName = exception.GetType().FullName ?? OtherErrorType;
        return fullName.Length <= MaxErrorTypeLength ? fullName : fullName[..MaxErrorTypeLength];
    }

    public string MetricErrorType(Exception exception, FrozenSet<Assembly> userAssemblies) =>
        _metricErrorTypes.GetOrAdd(exception.GetType(), static (type, assemblies) =>
        {
            var fullName = type.FullName;
            if (string.IsNullOrEmpty(fullName))
            {
                return OtherErrorType;
            }

            var allowed = fullName.StartsWith("System.", StringComparison.Ordinal)
                || fullName.StartsWith("Microsoft.", StringComparison.Ordinal)
                || fullName.StartsWith("Aster.", StringComparison.Ordinal)
                || assemblies.Contains(type.Assembly);
            if (!allowed)
            {
                return OtherErrorType;
            }

            return fullName.Length <= MaxErrorTypeLength ? fullName : fullName[..MaxErrorTypeLength];
        }, userAssemblies);

    public void Dispose()
    {
        Source?.Dispose();
        Meter?.Dispose();
    }

    private IEnumerable<Measurement<long>> ObservePending()
    {
        var provider = _statisticsProvider;
        var stats = provider?.Invoke();
        return stats is null ? [] : [new Measurement<long>(stats.Pending)];
    }

    private IEnumerable<Measurement<double>> ObserveOldestPendingAge()
    {
        var provider = _statisticsProvider;
        var stats = provider?.Invoke();
        if (stats is null)
        {
            return [];
        }

        return [new Measurement<double>(stats.OldestPendingAge?.TotalSeconds ?? 0d)];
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

    /// <summary>
    /// Scope of one dispatch span. Disposing stops the span and restores the ambient <see cref="System.Diagnostics.Activity.Current"/>
    /// that was current before <see cref="StartDispatch"/>; a default (no span started) scope is a strict no-op.
    /// </summary>
    internal readonly struct DispatchActivityScope(Activity? activity, Activity? previous) : IDisposable
    {
        public Activity? Activity => activity;

        public void Dispose()
        {
            if (activity is null)
            {
                return;
            }

            activity.Dispose();
            System.Diagnostics.Activity.Current = previous;
        }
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
