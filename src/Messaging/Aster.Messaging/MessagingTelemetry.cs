using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Reflection;
using Aster.Messaging.Transport;

namespace Aster.Messaging;

/// <summary>
/// BCL-only tracing and metrics for the ASTER Messaging runtime (tech-design-p6-p9 §2.7, §R1.6; ADR-018).
/// </summary>
/// <remarks>
/// <para>
/// One <see cref="ActivitySource"/> and one <see cref="Meter"/> named <see cref="AsterTelemetry.MessagingSourceName"/> are created
/// per runtime instance (so they are disposed with it). When telemetry is disabled neither is created and every member is a no-op.
/// </para>
/// <para>
/// Metric tag keys belong to a fixed allow-list and every tag value is drawn from a finite set derived from the configured topology
/// and contract registry, or from fixed fallback constants (<see cref="UnknownContract"/>, <see cref="OtherDestination"/>,
/// <see cref="OtherErrorType"/>, <see cref="ReplyEndpoint"/>). Payloads, user headers, tenant and partition-key values, and exception
/// messages are never recorded on spans or metrics.
/// </para>
/// </remarks>
internal sealed class MessagingTelemetry : IDisposable
{
    public const string UnknownContract = "_unknown";
    public const string OtherDestination = "_other";
    public const string OtherErrorType = "_OTHER";
    public const string ReplyEndpoint = "aster.reply";
    public const int MaxErrorTypeLength = 256;
    public const int MaxTraceStateLength = 512;
    public const string ErrorStatusDescription = "Message processing failed.";
    public const string PublishErrorStatusDescription = "Message publish failed.";
    public const string RetryEventName = "aster.retry";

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
    public const string RedeliveryCount = "aster.redelivery.count";

    // Metric-only tag keys.
    public const string Outcome = "outcome";
    public const string Reason = "reason";

    private readonly MessageContractRegistry _registry;
    private readonly FrozenDictionary<MessageContractId, string> _contractTags;
    private readonly FrozenSet<string> _endpointNames;
    private readonly FrozenSet<Assembly> _userAssemblies;
    private readonly ConcurrentDictionary<string, byte> _extraDestinations = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<Type, string> _metricErrorTypes = new();

    private readonly Counter<long>? _sentMessages;
    private readonly Counter<long>? _consumedMessages;
    private readonly Histogram<double>? _operationDuration;
    private readonly Histogram<double>? _processDuration;
    private readonly Histogram<int>? _publishBatchSize;
    private readonly Counter<long>? _retries;
    private readonly Counter<long>? _redeliveries;
    private readonly Counter<long>? _deadLetters;

    public MessagingTelemetry(MessagingRuntimeConfiguration config)
    {
        _registry = config.Registry;
        _contractTags = config.Registry.Contracts.ToFrozenDictionary(c => c.Id, c => c.Id.ToString());
        _endpointNames = config.Topology.Endpoints.Select(e => e.Name).ToFrozenSet(StringComparer.Ordinal);
        _userAssemblies = config.EndpointBindings.Select(b => b.ConsumerType.Assembly).ToFrozenSet();

        if (!config.TelemetryEnabled)
        {
            return;
        }

        var version = typeof(MessagingTelemetry).Assembly
            .GetCustomAttribute<AssemblyInformationalVersionAttribute>()?.InformationalVersion;
        Source = new ActivitySource(AsterTelemetry.MessagingSourceName, version);
        Meter = new Meter(AsterTelemetry.MessagingSourceName, version);

        _sentMessages = Meter.CreateCounter<long>("messaging.client.sent.messages", "{message}", "Number of messages successfully published or sent.");
        _consumedMessages = Meter.CreateCounter<long>("messaging.client.consumed.messages", "{message}", "Number of deliveries handled by consumers.");
        _operationDuration = Meter.CreateHistogram<double>("messaging.client.operation.duration", "s", "Duration of publish and send operations.");
        _processDuration = Meter.CreateHistogram<double>("messaging.process.duration", "s", "Duration of processing one delivery, including immediate retries.");
        _publishBatchSize = Meter.CreateHistogram<int>("aster.messaging.publish.batch_size", "{message}", "Number of messages in a batch publish or dispatch operation.");
        _retries = Meter.CreateCounter<long>("aster.messaging.consume.retries", "{retry}", "Number of immediate in-process consume retries.");
        _redeliveries = Meter.CreateCounter<long>("aster.messaging.redeliveries", "{message}", "Number of delayed redeliveries scheduled.");
        _deadLetters = Meter.CreateCounter<long>("aster.messaging.dead_letters", "{message}", "Number of messages handed to the transport for dead-lettering.");
    }

    public ActivitySource? Source { get; }

    public Meter? Meter { get; }

    public bool Enabled => Source is not null;

    /// <summary>
    /// Adds a destination name (for example a request client destination) to the bounded set used for <c>messaging.destination.name</c>.
    /// </summary>
    public void AddKnownDestination(string destination)
    {
        ArgumentException.ThrowIfNullOrEmpty(destination);
        _extraDestinations.TryAdd(destination, 0);
    }

    public string ContractTag(string? messageType, int schemaVersion)
    {
        if (messageType is not null
            && _registry.TryGetByName(messageType, schemaVersion, out var contract)
            && _contractTags.TryGetValue(contract.Id, out var tag))
        {
            return tag;
        }

        return UnknownContract;
    }

    public string ContractTag(MessageContractId? contractId) =>
        contractId is { } id && _contractTags.TryGetValue(id, out var tag) ? tag : UnknownContract;

    public string DestinationTag(string destination) =>
        _endpointNames.Contains(destination) || _extraDestinations.ContainsKey(destination) ? destination : OtherDestination;

    public string EndpointTag(string endpoint) =>
        _endpointNames.Contains(endpoint) ? endpoint : OtherDestination;

    /// <summary>
    /// Bounded <c>error.type</c> metric tag value: the exception FullName when its namespace starts with <c>System.</c>,
    /// <c>Microsoft.</c> or <c>Aster.</c> or its assembly hosts a registered consumer; otherwise <see cref="OtherErrorType"/>.
    /// </summary>
    public string MetricErrorType(Exception exception) =>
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
        }, _userAssemblies);

    /// <summary>
    /// Span <c>error.type</c> value: the exception FullName truncated to 256 characters (never the message or stack trace).
    /// </summary>
    public static string SpanErrorType(Exception exception)
    {
        var fullName = exception.GetType().FullName ?? OtherErrorType;
        return fullName.Length <= MaxErrorTypeLength ? fullName : fullName[..MaxErrorTypeLength];
    }

    public Activity? StartProducer(string operation, string spanTarget, string transportName, string destinationTag, string contractTag, string? messagingSystem)
    {
        var source = Source;
        if (source is null || !source.HasListeners())
        {
            return null;
        }

        var activity = source.StartActivity(operation + " " + spanTarget, ActivityKind.Producer);
        if (activity is null)
        {
            return null;
        }

        if (activity.IsAllDataRequested)
        {
            if (messagingSystem is not null)
            {
                activity.SetTag(MessagingSystem, messagingSystem);
            }

            activity.SetTag(OperationType, "send");
            activity.SetTag(OperationName, operation);
            activity.SetTag(DestinationName, destinationTag);
            activity.SetTag(TransportName, transportName);
            activity.SetTag(MessageType, contractTag);
        }

        return activity;
    }

    public static void EnrichProducer(Activity? activity, MessageEnvelope envelope)
    {
        if (activity is not { IsAllDataRequested: true })
        {
            return;
        }

        activity.SetTag(MessageId, envelope.MessageId);
        if (envelope.CorrelationId is not null)
        {
            activity.SetTag(ConversationId, envelope.CorrelationId);
        }

        activity.SetTag(SchemaVersion, envelope.SchemaVersion);
        activity.SetTag(BodySize, envelope.Body.Length);
    }

    public static void SetError(Activity? activity, Exception exception, string description)
    {
        if (activity is null)
        {
            return;
        }

        activity.SetStatus(ActivityStatusCode.Error, description);
        if (activity.IsAllDataRequested)
        {
            activity.SetTag(ErrorType, SpanErrorType(exception));
        }
    }

    public Activity? StartProcess(TransportMessage message, string contractTag, string? messagingSystem)
    {
        var source = Source;
        if (source is null || !source.HasListeners())
        {
            return null;
        }

        var envelope = message.Envelope;
        ActivityContext parentContext = default;
        if (envelope.TraceParent is { } traceParent)
        {
            string? traceState = null;
            if (envelope.Headers is { } headers
                && headers.TryGetValue("tracestate", out var rawState)
                && rawState is { Length: <= MaxTraceStateLength })
            {
                traceState = rawState;
            }

            if (!ActivityContext.TryParse(traceParent, traceState, isRemote: true, out parentContext))
            {
                parentContext = default;
            }
        }

        // NIT-3: without a valid remote parent the process span must be a trace root, not a child of whatever ambient activity the
        // transport worker happens to carry. Activity.Current is an AsyncLocal, so clearing it here only affects the calling async
        // method (HandleIncomingAsync) and is undone for its caller when that method completes; the ambient value is restored
        // immediately if no activity is created.
        Activity? ambient = null;
        if (parentContext == default && Activity.Current is { } current)
        {
            ambient = current;
            Activity.Current = null;
        }

        var activity = source.StartActivity("process " + message.EndpointName, ActivityKind.Consumer, parentContext);
        if (activity is null)
        {
            if (ambient is not null)
            {
                Activity.Current = ambient;
            }

            return null;
        }

        if (activity.IsAllDataRequested)
        {
            if (messagingSystem is not null)
            {
                activity.SetTag(MessagingSystem, messagingSystem);
            }

            activity.SetTag(OperationType, "process");
            activity.SetTag(OperationName, "process");
            activity.SetTag(DestinationName, message.EndpointName);
            activity.SetTag(TransportName, message.TransportName);
            activity.SetTag(EndpointName, message.EndpointName);
            activity.SetTag(MessageType, contractTag);
            // Identifiers from an unvalidated incoming envelope are only recorded when within the envelope metadata limits.
            if (envelope.MessageId is { Length: > 0 and <= EnvelopeValidation.MaxMessageIdLength })
            {
                activity.SetTag(MessageId, envelope.MessageId);
            }

            if (envelope.CorrelationId is { Length: > 0 and <= EnvelopeValidation.MaxShortMetadataLength })
            {
                activity.SetTag(ConversationId, envelope.CorrelationId);
            }

            activity.SetTag(SchemaVersion, envelope.SchemaVersion);
            activity.SetTag(BodySize, envelope.Body.Length);
            activity.SetTag(RedeliveryCount, message.RedeliveryCount);
        }

        return activity;
    }

    public static void RecordRetryEvent(Activity? activity, int failedAttempt, Exception exception)
    {
        if (activity is not { IsAllDataRequested: true })
        {
            return;
        }

        activity.AddEvent(new ActivityEvent(
            RetryEventName,
            tags: new ActivityTagsCollection
            {
                { DeliveryAttempt, failedAttempt },
                { ErrorType, SpanErrorType(exception) },
            }));
    }

    public void RecordSent(string operation, string transportName, string destinationTag, string contractTag, string? messagingSystem, double seconds, Exception? error)
    {
        if (_sentMessages is null)
        {
            return;
        }

        var tags = new TagList
        {
            { OperationName, operation },
            { TransportName, transportName },
            { DestinationName, destinationTag },
            { MessageType, contractTag },
        };
        if (messagingSystem is not null)
        {
            tags.Add(MessagingSystem, messagingSystem);
        }

        if (error is null)
        {
            _sentMessages.Add(1, tags);
        }
        else
        {
            tags.Add(ErrorType, MetricErrorType(error));
        }

        _operationDuration!.Record(seconds, tags);
    }

    public void RecordBatchSize(int batchSize, string transportName, string? messagingSystem)
    {
        if (_publishBatchSize is null)
        {
            return;
        }

        var tags = new TagList
        {
            { OperationName, "publish" },
            { TransportName, transportName },
        };
        if (messagingSystem is not null)
        {
            tags.Add(MessagingSystem, messagingSystem);
        }

        _publishBatchSize.Record(batchSize, tags);
    }

    public void RecordUnconfirmed(string operation, string transportName, string destinationTag, string contractTag, string? messagingSystem, double seconds)
    {
        if (_operationDuration is null)
        {
            return;
        }

        var tags = new TagList
        {
            { OperationName, operation },
            { TransportName, transportName },
            { DestinationName, destinationTag },
            { MessageType, contractTag },
            { Outcome, "not_confirmed" },
        };
        if (messagingSystem is not null)
        {
            tags.Add(MessagingSystem, messagingSystem);
        }

        _operationDuration.Record(seconds, tags);
    }

    public void RecordProcessed(string transportName, string endpointName, string contractTag, string? messagingSystem, string outcome, double seconds, Exception? error)
    {
        if (_consumedMessages is null)
        {
            return;
        }

        var tags = new TagList
        {
            { OperationName, "process" },
            { TransportName, transportName },
            { EndpointName, EndpointTag(endpointName) },
            { DestinationName, EndpointTag(endpointName) },
            { MessageType, contractTag },
            { Outcome, outcome },
        };
        if (messagingSystem is not null)
        {
            tags.Add(MessagingSystem, messagingSystem);
        }

        if (error is not null)
        {
            tags.Add(ErrorType, MetricErrorType(error));
        }

        _consumedMessages.Add(1, tags);
        _processDuration!.Record(seconds, tags);
    }

    public void RecordRetry(string transportName, string endpointName, string contractTag, string? messagingSystem, Exception error) =>
        AddSimple(_retries, transportName, endpointName, contractTag, messagingSystem, error, reason: null);

    public void RecordRedelivery(string transportName, string endpointName, string contractTag, string? messagingSystem, Exception error) =>
        AddSimple(_redeliveries, transportName, endpointName, contractTag, messagingSystem, error, reason: null);

    public void RecordDeadLetter(string transportName, string endpointName, string contractTag, string? messagingSystem, DeadLetterReason reason, Exception? error) =>
        AddSimple(_deadLetters, transportName, endpointName, contractTag, messagingSystem, error, ReasonTag(reason));

    public static string ReasonTag(DeadLetterReason reason) => reason switch
    {
        DeadLetterReason.Rejected => "rejected",
        DeadLetterReason.PermanentFailure => "permanent_failure",
        DeadLetterReason.RetriesExhausted => "retries_exhausted",
        DeadLetterReason.RedeliveryFailed => "redelivery_failed",
        _ => "other",
    };

    public void Dispose()
    {
        Source?.Dispose();
        Meter?.Dispose();
    }

    private void AddSimple(Counter<long>? counter, string transportName, string endpointName, string contractTag, string? messagingSystem, Exception? error, string? reason)
    {
        if (counter is null)
        {
            return;
        }

        var tags = new TagList
        {
            { OperationName, "process" },
            { TransportName, transportName },
            { EndpointName, EndpointTag(endpointName) },
            { MessageType, contractTag },
        };
        if (messagingSystem is not null)
        {
            tags.Add(MessagingSystem, messagingSystem);
        }

        if (error is not null)
        {
            tags.Add(ErrorType, MetricErrorType(error));
        }

        if (reason is not null)
        {
            tags.Add(Reason, reason);
        }

        counter.Add(1, tags);
    }
}
