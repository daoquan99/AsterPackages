using System.Collections.Frozen;
using System.Diagnostics;
using System.Diagnostics.Metrics;
using System.Text;
using Aster.Messaging.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Aster.Messaging.Sagas;

internal sealed class RawSagaRegistration
{
    public RawSagaRegistration(
        Type sagaType,
        Type dataType,
        Func<SagaValidationArgs, SagaRegistration?> validate)
    {
        SagaType = sagaType;
        DataType = dataType;
        Validate = validate;
    }

    public Type SagaType { get; }

    public Type DataType { get; }

    public Func<SagaValidationArgs, SagaRegistration?> Validate { get; }
}

internal sealed record SagaValidationArgs(
    Func<Type, string, MessageContract?> RegisterContractType,
    Func<string?, bool> IsValidEndpointName,
    HashSet<string> SeenSagaNames,
    List<string> Errors);

internal sealed record SagaRegistration(
    Type SagaType,
    Type DataType,
    string SagaName,
    IReadOnlyList<Type> MessageTypes,
    IReadOnlyDictionary<Type, IConsumerInvoker> InvokersByMessageType);

internal sealed record SagaEventDefinition(
    Type MessageType,
    bool CanStart,
    IReadOnlySet<string> AllowedStates,
    SagaUnexpectedEventBehavior UnexpectedBehavior)
{
    public IConsumerInvoker Invoker { get; init; } = null!;
}

internal sealed class SagaMetrics
{
    private readonly Counter<long>? _transitions;

    public SagaMetrics(MessagingTelemetry telemetry)
    {
        if (telemetry.Meter is { } meter)
        {
            _transitions = meter.CreateCounter<long>(
                "aster.messaging.saga.transitions",
                "{transition}",
                "Number of saga message transitions processed.");
        }
    }

    public void RecordTransition(string sagaName, string outcome)
    {
        if (_transitions is null)
        {
            return;
        }

        var tags = new TagList
        {
            { "saga", sagaName },
            { MessagingTelemetry.Outcome, outcome },
        };
        _transitions.Add(1, tags);
    }
}

internal static class SagaNameValidation
{
    public const int MaxSagaNameLength = 200;
    public const int MaxStateNameLength = 128;
    public const int MaxCorrelationIdLength = 128;
    private const string SagaSuffix = "Saga";

    public static string GetDefaultSagaName(Type sagaType)
    {
        ArgumentNullException.ThrowIfNull(sagaType);

        var name = sagaType.Name;
        var backtickIndex = name.IndexOf('`', StringComparison.Ordinal);
        if (backtickIndex > 0)
        {
            name = name[..backtickIndex];
        }

        if (name.Length > SagaSuffix.Length && name.EndsWith(SagaSuffix, StringComparison.Ordinal))
        {
            name = name[..^SagaSuffix.Length];
        }

        return ToKebabCase(name);
    }

    /// <summary>
    /// Validates <c>^[a-z0-9]+([.-][a-z0-9]+)*$</c> up to 128 characters.
    /// </summary>
    public static bool IsValidStateName(string? state)
    {
        if (string.IsNullOrEmpty(state) || state.Length > MaxStateNameLength)
        {
            return false;
        }

        var prevSeparator = true;
        for (var i = 0; i < state.Length; i++)
        {
            var c = state[i];
            if ((c >= 'a' && c <= 'z') || (c >= '0' && c <= '9'))
            {
                prevSeparator = false;
                continue;
            }

            if ((c == '.' || c == '-') && !prevSeparator && i < state.Length - 1)
            {
                prevSeparator = true;
                continue;
            }

            return false;
        }

        return !prevSeparator;
    }

    public static bool IsValidCorrelationId(string? correlationId)
    {
        if (string.IsNullOrEmpty(correlationId) || correlationId.Length > MaxCorrelationIdLength)
        {
            return false;
        }

        for (var i = 0; i < correlationId.Length; i++)
        {
            if (char.IsControl(correlationId[i]))
            {
                return false;
            }
        }

        return true;
    }

    private static string ToKebabCase(string input)
    {
        var sb = new StringBuilder(input.Length + 8);
        for (var i = 0; i < input.Length; i++)
        {
            var c = input[i];
            if (char.IsUpper(c))
            {
                var hasPrev = i > 0;
                var hasNext = i + 1 < input.Length;
                if (hasPrev)
                {
                    var prev = input[i - 1];
                    var prevIsLowerOrDigit = char.IsLower(prev) || char.IsDigit(prev);
                    var prevIsUpperAndNextIsLower = char.IsUpper(prev) && hasNext && char.IsLower(input[i + 1]);
                    if (prevIsLowerOrDigit || prevIsUpperAndNextIsLower)
                    {
                        sb.Append('-');
                    }
                }

                sb.Append(char.ToLowerInvariant(c));
            }
            else
            {
                sb.Append(char.ToLowerInvariant(c));
            }
        }

        return sb.ToString();
    }
}

internal static class SagaValidator
{
    public static SagaRegistration? ValidateAndBuild<TSaga, TData>(
        Action<SagaConfigurator<TData>> configure,
        SagaValidationArgs args)
        where TSaga : class
        where TData : class, new()
    {
        var sagaType = typeof(TSaga);
        var dataType = typeof(TData);
        var initialErrorCount = args.Errors.Count;

        if (sagaType.IsAbstract || sagaType.IsGenericTypeDefinition || sagaType.ContainsGenericParameters)
        {
            args.Errors.Add($"Saga '{sagaType.FullName}' must be a concrete closed class.");
            return null;
        }

        var configurator = new SagaConfigurator<TData>();
        try
        {
            configure(configurator);
        }
        catch (Exception)
        {
            args.Errors.Add($"AddSaga<{sagaType.Name}, {dataType.Name}> configuration callback failed.");
            return null;
        }

        var sagaName = configurator.Name ?? SagaNameValidation.GetDefaultSagaName(sagaType);
        if (string.IsNullOrEmpty(sagaName)
            || sagaName.Length > SagaNameValidation.MaxSagaNameLength
            || !args.IsValidEndpointName(sagaName))
        {
            args.Errors.Add(
                $"Saga '{sagaType.FullName}' has invalid saga name '{sagaName}'. It must match endpoint naming rules and be at most {SagaNameValidation.MaxSagaNameLength} characters.");
        }
        else if (!args.SeenSagaNames.Add(sagaName))
        {
            args.Errors.Add($"Duplicate saga name '{sagaName}'.");
        }

        // Collect all ISagaHandler<,> interfaces implemented by TSaga.
        var handlerMessageTypes = new HashSet<Type>();
        foreach (var iface in sagaType.GetInterfaces())
        {
            if (!iface.IsGenericType || iface.GetGenericTypeDefinition() != typeof(ISagaHandler<,>))
            {
                continue;
            }

            var genArgs = iface.GetGenericArguments();
            if (genArgs[0] != dataType)
            {
                args.Errors.Add(
                    $"Saga '{sagaType.FullName}' implements ISagaHandler<{genArgs[0].Name}, {genArgs[1].Name}>, which does not match saga state type '{dataType.Name}'.");
                continue;
            }

            handlerMessageTypes.Add(genArgs[1]);
        }

        if (handlerMessageTypes.Count == 0)
        {
            args.Errors.Add($"Saga '{sagaType.FullName}' does not implement any ISagaHandler<{dataType.Name}, TMessage> interface.");
        }

        var configuredEvents = new List<ISagaEventConfiguratorInternal>();
        var configuredMessageTypes = new HashSet<Type>();
        var hasStarter = false;

        foreach (var evt in configurator.Events)
        {
            if (!configuredMessageTypes.Add(evt.MessageType))
            {
                args.Errors.Add(
                    $"Saga '{sagaType.FullName}' declares Event<{evt.MessageType.Name}> more than once.");
                continue;
            }

            args.RegisterContractType(evt.MessageType, $"Saga '{sagaType.FullName}'");

            if (!handlerMessageTypes.Contains(evt.MessageType))
            {
                args.Errors.Add(
                    $"Saga '{sagaType.FullName}' declares Event<{evt.MessageType.Name}> without implementing ISagaHandler<{dataType.Name}, {evt.MessageType.Name}>.");
            }

            if (evt.CanStart)
            {
                hasStarter = true;
            }

            if (!evt.CanStart && evt.RawAllowedStates.Count == 0)
            {
                args.Errors.Add(
                    $"Saga '{sagaType.FullName}' event '{evt.MessageType.Name}' must specify StartsSaga() or at least one state via InStates(...).");
            }

            foreach (var state in evt.RawAllowedStates)
            {
                if (!SagaNameValidation.IsValidStateName(state))
                {
                    args.Errors.Add(
                        $"Saga '{sagaType.FullName}' event '{evt.MessageType.Name}' specifies invalid state name '{state}'.");
                }
            }

            configuredEvents.Add(evt);
        }

        foreach (var handledType in handlerMessageTypes)
        {
            if (!configuredMessageTypes.Contains(handledType))
            {
                args.Errors.Add(
                    $"Saga '{sagaType.FullName}' implements ISagaHandler<{dataType.Name}, {handledType.Name}> without declaring Event<{handledType.Name}>.");
            }
        }

        if (!hasStarter)
        {
            args.Errors.Add($"Saga '{sagaType.FullName}' must have at least one event configured with StartsSaga().");
        }

        if (args.Errors.Count > initialErrorCount)
        {
            return null;
        }

        var messageTypes = new List<Type>(configuredEvents.Count);
        var invokers = new Dictionary<Type, IConsumerInvoker>(configuredEvents.Count);
        foreach (var evt in configuredEvents)
        {
            var built = evt.BuildDefinition(sagaType, dataType, sagaName);
            messageTypes.Add(built.MessageType);
            invokers[built.MessageType] = built.Invoker;
        }

        return new SagaRegistration(sagaType, dataType, sagaName, messageTypes, invokers.ToFrozenDictionary());
    }

    public static void ValidateSagaStoresAtStart(
        IReadOnlyList<SagaRegistration> sagas,
        IServiceScopeFactory scopeFactory,
        IReadOnlyList<EndpointBinding> bindings,
        ILogger logger)
    {
        if (sagas.Count == 0)
        {
            return;
        }

        ISagaStore[] stores;
        using (var scope = scopeFactory.CreateScope())
        {
            stores = scope.ServiceProvider.GetServices<ISagaStore>().ToArray();
        }

        var errors = new List<string>();
        foreach (var saga in sagas)
        {
            var matchingCount = 0;
            for (var i = 0; i < stores.Length; i++)
            {
                if (stores[i].CanStore(saga.SagaType))
                {
                    matchingCount++;
                }
            }

            if (matchingCount == 0)
            {
                errors.Add(
                    $"Saga '{saga.SagaType.FullName}' does not have a matching ISagaStore registered. Register AddAsterInMemorySagaStore or AddAsterSagaStore<TDbContext>.");
            }
            else if (matchingCount > 1)
            {
                errors.Add(
                    $"Saga '{saga.SagaType.FullName}' matches {matchingCount} ISagaStore registrations; each saga must be stored by exactly one store.");
            }

            foreach (var binding in bindings)
            {
                if (binding.ConsumerType == saga.SagaType
                    && binding.ExplicitSingleAttemptWarning)
                {
                    try
                    {
                        SagaLog.SingleAttemptWarning(logger, binding.Endpoint.TransportName, binding.Endpoint.Name, saga.SagaName);
                    }
                    catch
                    {
                    }
                }
            }
        }

        if (errors.Count > 0)
        {
            throw new MessagingConfigurationException(errors);
        }
    }
}

internal interface IRuntimeAttemptContext
{
    IServiceProvider Services { get; }

    string TransportName { get; }

    string EndpointName { get; }

    MessagingRuntime Runtime { get; }

    void InitializeAttempt(MessagingRuntime runtime, TransportMessage transportMessage, IServiceProvider services);
}

internal sealed class SagaConsumerInvoker<TSaga, TData, TMessage>(
    string sagaName,
    SagaEventDefinition eventDefinition,
    Func<TMessage, string> correlationIdExtractor) : IConsumerInvoker
    where TSaga : class, ISagaHandler<TData, TMessage>
    where TData : class, new()
    where TMessage : notnull
{
    public ConsumeContext CreateContext(
        object message,
        MessageEnvelope envelope,
        IPublishEndpoint? publishEndpoint,
        ISendEndpointProvider? sendEndpointProvider,
        DeliveryInfo delivery,
        CancellationToken cancellationToken) =>
        new DefaultConsumeContext<TMessage>(
            (TMessage)message,
            envelope,
            publishEndpoint,
            sendEndpointProvider,
            delivery,
            cancellationToken);

    public async Task InvokeAsync(object consumer, ConsumeContext context)
    {
        var typedContext = (ConsumeContext<TMessage>)context;
        var attemptCtx = (IRuntimeAttemptContext)context;
        var runtime = attemptCtx.Runtime;
        var telemetry = runtime.Telemetry;
        var metrics = runtime.SagaMetrics;
        var ct = typedContext.CancellationToken;

        ISagaStore? store = null;
        foreach (var candidate in attemptCtx.Services.GetServices<ISagaStore>())
        {
            if (candidate.CanStore(typeof(TSaga)))
            {
                store = store is null
                    ? candidate
                    : throw new MessagingConfigurationException(
                        [$"Saga '{typeof(TSaga).FullName}' matches multiple ISagaStore registrations."]);
            }
        }

        if (store is null)
        {
            throw new MessagingConfigurationException(
                [$"Saga '{typeof(TSaga).FullName}' does not have a matching ISagaStore registered."]);
        }

        using var sagaActivity = StartSagaActivity(telemetry, typedContext.Envelope, attemptCtx.TransportName, attemptCtx.EndpointName);

        var correlationId = correlationIdExtractor(typedContext.Message);
        if (!SagaNameValidation.IsValidCorrelationId(correlationId))
        {
            metrics.RecordTransition(sagaName, "faulted");
            var rejection = new MessageRejectedException("Saga correlation id is invalid.");
            MessagingTelemetry.SetError(sagaActivity, rejection, "Saga processing failed.");
            throw rejection;
        }

        var instance = await store.Load<TData>(sagaName, correlationId, ct).ConfigureAwait(false);
        var hooks = runtime.GetEffectiveSagaTestHooks();
        if (hooks?.AfterLoad is { } afterLoad)
        {
            await afterLoad(typedContext.Delivery.Attempt).ConfigureAwait(false);
        }

        if (instance is not null && !string.Equals(instance.TenantId, typedContext.Envelope.TenantId, StringComparison.Ordinal))
        {
            SafeLog(() => SagaLog.TenantMismatch(
                runtime.Logger,
                attemptCtx.TransportName,
                attemptCtx.EndpointName,
                sagaName,
                typedContext.Envelope.MessageId));
            metrics.RecordTransition(sagaName, "faulted");
            var tenantRejection = new MessageRejectedException("Saga tenant does not match.");
            MessagingTelemetry.SetError(sagaActivity, tenantRejection, "Saga processing failed.");
            throw tenantRejection;
        }

        bool isNew;
        bool allowed;
        if (instance is null)
        {
            isNew = true;
            allowed = eventDefinition.CanStart;
            if (allowed)
            {
                instance = new SagaInstance<TData>(
                    sagaName,
                    correlationId,
                    SagaStates.Initial,
                    new TData(),
                    completedAtUtc: null,
                    concurrencyToken: null,
                    tenantId: typedContext.Envelope.TenantId);
            }
        }
        else
        {
            isNew = false;
            allowed = eventDefinition.AllowedStates.Contains(instance.State);
        }

        if (!allowed)
        {
            if (eventDefinition.UnexpectedBehavior == SagaUnexpectedEventBehavior.Ignore)
            {
                SafeLog(() => SagaLog.UnexpectedEventIgnored(
                    runtime.Logger,
                    attemptCtx.TransportName,
                    attemptCtx.EndpointName,
                    sagaName,
                    typedContext.Envelope.MessageId,
                    instance?.State ?? "none"));
                metrics.RecordTransition(sagaName, "ignored");
                return;
            }

            metrics.RecordTransition(sagaName, "faulted");
            var notAllowed = new SagaEventNotAllowedException(
                $"Saga '{sagaName}' does not accept message '{typeof(TMessage).Name}' in state '{instance?.State ?? "<none>"}'.");
            MessagingTelemetry.SetError(sagaActivity, notAllowed, "Saga processing failed.");
            throw notAllowed;
        }

        var sagaContext = new DefaultSagaContext<TData, TMessage>(
            typedContext,
            sagaName,
            correlationId,
            instance!,
            isNew,
            runtime.TimeProvider);

        try
        {
            await ((TSaga)consumer).Handle(sagaContext).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            metrics.RecordTransition(sagaName, "faulted");
            MessagingTelemetry.SetError(sagaActivity, ex, "Saga processing failed.");
            throw;
        }

        try
        {
            if (isNew)
            {
                await store.Insert(instance!, ct).ConfigureAwait(false);
            }
            else
            {
                await store.Update(instance!, ct).ConfigureAwait(false);
            }
        }
        catch (SagaConcurrencyException ex)
        {
            hooks?.OnConcurrencyConflict?.Invoke();
            metrics.RecordTransition(sagaName, "faulted");
            MessagingTelemetry.SetError(sagaActivity, ex, "Saga processing failed.");
            throw;
        }
        catch (Exception ex)
        {
            metrics.RecordTransition(sagaName, "faulted");
            MessagingTelemetry.SetError(sagaActivity, ex, "Saga processing failed.");
            throw;
        }

        var outcome = sagaContext.WasCompleted
            ? "completed"
            : (isNew ? "started" : "transitioned");
        metrics.RecordTransition(sagaName, outcome);
    }

    private Activity? StartSagaActivity(
        MessagingTelemetry telemetry,
        MessageEnvelope envelope,
        string transportName,
        string endpointName)
    {
        var source = telemetry.Source;
        if (source is null || !source.HasListeners())
        {
            return null;
        }

        var activity = source.StartActivity("saga " + sagaName, ActivityKind.Internal);
        if (activity is { IsAllDataRequested: true })
        {
            activity.SetTag(MessagingTelemetry.OperationName, "process");
            activity.SetTag(MessagingTelemetry.TransportName, transportName);
            activity.SetTag(MessagingTelemetry.EndpointName, endpointName);
            activity.SetTag(MessagingTelemetry.MessageType, telemetry.ContractTag(envelope.MessageType, envelope.SchemaVersion));
            if (envelope.MessageId is { Length: > 0 and <= EnvelopeValidation.MaxMessageIdLength })
            {
                activity.SetTag(MessagingTelemetry.MessageId, envelope.MessageId);
            }

            if (envelope.CorrelationId is { Length: > 0 and <= EnvelopeValidation.MaxShortMetadataLength })
            {
                activity.SetTag(MessagingTelemetry.ConversationId, envelope.CorrelationId);
            }
        }

        return activity;
    }

    private static void SafeLog(Action logAction)
    {
        try
        {
            logAction();
        }
        catch
        {
        }
    }
}

internal sealed class DefaultSagaContext<TData, TMessage>(
    ConsumeContext<TMessage> consumeContext,
    string sagaName,
    string correlationId,
    SagaInstance<TData> instance,
    bool isNew,
    TimeProvider timeProvider) : SagaContext<TData, TMessage>
    where TData : class
    where TMessage : notnull
{
    public bool WasCompleted { get; private set; }

    public override ConsumeContext<TMessage> ConsumeContext => consumeContext;

    public override string SagaName => sagaName;

    public override string CorrelationId => correlationId;

    public override string? TenantId => instance.TenantId;

    public override string CurrentState => instance.State;

    public override bool IsNew => isNew;

    public override TData Data => instance.Data;

    public override void TransitionTo(string state)
    {
        if (WasCompleted || string.Equals(instance.State, SagaStates.Completed, StringComparison.Ordinal))
        {
            throw new InvalidOperationException("Cannot transition a completed saga.");
        }

        if (string.Equals(state, SagaStates.Initial, StringComparison.Ordinal)
            || string.Equals(state, SagaStates.Completed, StringComparison.Ordinal)
            || !SagaNameValidation.IsValidStateName(state))
        {
            throw new InvalidOperationException(
                $"State '{state}' is not a valid saga transition target.");
        }

        instance.State = state;
    }

    public override void Complete()
    {
        instance.State = SagaStates.Completed;
        instance.CompletedAtUtc ??= timeProvider.GetUtcNow();
        WasCompleted = true;
    }
}

internal static partial class SagaLog
{
    [LoggerMessage(
        EventId = 3401,
        Level = LogLevel.Information,
        Message = "Ignored unexpected event for message '{MessageId}' on saga '{SagaName}' (transport='{TransportName}', endpoint='{EndpointName}', state='{CurrentState}').")]
    public static partial void UnexpectedEventIgnored(
        ILogger logger,
        string transportName,
        string endpointName,
        string sagaName,
        string messageId,
        string currentState);

    [LoggerMessage(
        EventId = 3402,
        Level = LogLevel.Warning,
        Message = "Saga '{SagaName}' on transport '{TransportName}' endpoint '{EndpointName}' is configured with Retry.MaxAttempts=1; optimistic concurrency conflicts require retries.")]
    public static partial void SingleAttemptWarning(
        ILogger logger,
        string transportName,
        string endpointName,
        string sagaName);

    [LoggerMessage(
        EventId = 3403,
        Level = LogLevel.Warning,
        Message = "Rejected message '{MessageId}' for saga '{SagaName}' on transport '{TransportName}' endpoint '{EndpointName}' because tenant metadata did not match.")]
    public static partial void TenantMismatch(
        ILogger logger,
        string transportName,
        string endpointName,
        string sagaName,
        string messageId);
}
