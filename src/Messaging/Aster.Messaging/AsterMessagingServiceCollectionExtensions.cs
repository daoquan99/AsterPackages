using System.Collections.Frozen;
using Aster.Messaging;
using Aster.Messaging.RequestReply;
using Aster.Messaging.Sagas;
using Aster.Messaging.Transport;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Dependency injection registration extensions for ASTER Messaging.
/// </summary>
public static class AsterMessagingServiceCollectionExtensions
{
    /// <summary>
    /// Registers ASTER Messaging runtime services, topology, contract registry, consumers (scoped), and hosted lifecycle service.
    /// </summary>
    /// <param name="services">The target service collection.</param>
    /// <param name="configure">Callback to configure transports, consumers, endpoints, and message contracts.</param>
    /// <returns>The service collection for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> or <paramref name="configure"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException"><see cref="AddAsterMessaging"/> has already been invoked on <paramref name="services"/>.</exception>
    /// <exception cref="MessagingConfigurationException">Static configuration validation failed.</exception>
    public static IServiceCollection AddAsterMessaging(
        this IServiceCollection services,
        Action<AsterMessagingBuilder> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        if (services.Any(d => d.ServiceType == typeof(AsterMessagingMarker)))
        {
            throw new InvalidOperationException("AddAsterMessaging has already been called on this IServiceCollection.");
        }

        var builder = new AsterMessagingBuilder();
        configure(builder);

        var config = ValidateAndBuildConfiguration(builder);

        services.AddSingleton<AsterMessagingMarker>();
        services.AddSingleton(config);
        services.AddSingleton<IMessageContractRegistry>(config.Registry);
        services.AddSingleton<IMessagingTopology>(config.Topology);
        services.AddSingleton<IMessageSerializer>(config.Serializer);

        foreach (var binding in config.EndpointBindings)
        {
            services.AddScoped(binding.ConsumerType);
        }

        foreach (var middlewareType in config.OuterMiddlewareTypes)
        {
            services.TryAddScoped(middlewareType);
        }

        foreach (var middlewareType in config.InnermostMiddlewareTypes)
        {
            services.TryAddScoped(middlewareType);
        }

        foreach (var observerType in config.DeadLetterObserverTypes)
        {
            services.TryAddSingleton(observerType);
        }

        services.AddSingleton<MessagingRuntime>();
        services.AddSingleton<IDeadLetterAdmin>(sp => new DeadLetterAdmin(sp.GetRequiredService<MessagingRuntime>()));
        services.AddSingleton<IMessageBusProvider>(sp => sp.GetRequiredService<MessagingRuntime>());
        services.AddSingleton<ITransportEnvelopePublisher>(sp => sp.GetRequiredService<MessagingRuntime>());
        services.AddSingleton<ITransportEnvelopeBatchPublisher>(sp => sp.GetRequiredService<MessagingRuntime>());
        services.AddSingleton<IMessageEnvelopeFactory>(sp => sp.GetRequiredService<MessagingRuntime>());
        services.AddSingleton<IMessageBusState>(sp => sp.GetRequiredService<MessagingRuntime>());
        services.AddSingleton(sp =>
            sp.GetRequiredService<MessagingRuntime>().CreateDefaultPublishEndpoint(config.Topology.DefaultTransport));
        services.AddSingleton<IPublishEndpoint>(sp =>
            sp.GetRequiredService<MessagingRuntime.RuntimePublishEndpoint>());
        services.AddSingleton<IBatchPublishEndpoint>(sp =>
            sp.GetRequiredService<MessagingRuntime.RuntimePublishEndpoint>());
        services.AddSingleton<ISendEndpointProvider>(sp =>
            sp.GetRequiredService<IMessageBusProvider>().GetSendEndpointProvider(config.Topology.DefaultTransport));
        services.AddSingleton<IHostedService, AsterMessagingHostedService>();

        foreach (var rc in config.RequestClients)
        {
            var serviceType = typeof(IRequestClient<,>).MakeGenericType(rc.RequestType, rc.ResponseType);
            var registration = rc;
            services.AddSingleton(serviceType, sp =>
                sp.GetRequiredService<MessagingRuntime>().CreateRequestClient(registration));
        }

        return services;
    }

    /// <summary>
    /// Registers a scoped <see cref="IConsumeMiddleware"/> in the ASTER Messaging consume pipeline.
    /// Can be called before or after <see cref="AddAsterMessaging"/>.
    /// At startup, the runtime merges builder and DI registrations in order:
    /// builder <see cref="ConsumeMiddlewarePosition.Outer"/>, DI <see cref="ConsumeMiddlewarePosition.Outer"/>,
    /// builder <see cref="ConsumeMiddlewarePosition.Innermost"/>, DI <see cref="ConsumeMiddlewarePosition.Innermost"/>
    /// (so <see cref="ConsumeMiddlewarePosition.Innermost"/> middleware always runs closest to the consumer).
    /// Duplicate registrations of the same middleware type are ignored, preserving the first registration.
    /// </summary>
    /// <typeparam name="TMiddleware">The concrete middleware class implementing <see cref="IConsumeMiddleware"/>.</typeparam>
    /// <param name="services">The target service collection.</param>
    /// <param name="position">The relative pipeline position for this middleware. Defaults to <see cref="ConsumeMiddlewarePosition.Outer"/>.</param>
    /// <returns>The service collection for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="position"/> is not a defined <see cref="ConsumeMiddlewarePosition"/> value.</exception>
    /// <exception cref="ArgumentException"><typeparamref name="TMiddleware"/> is abstract or an open generic type.</exception>
    public static IServiceCollection AddAsterConsumeMiddleware<TMiddleware>(
        this IServiceCollection services,
        ConsumeMiddlewarePosition position = ConsumeMiddlewarePosition.Outer)
        where TMiddleware : class, IConsumeMiddleware
    {
        ArgumentNullException.ThrowIfNull(services);
        if (!Enum.IsDefined(position))
        {
            throw new ArgumentOutOfRangeException(nameof(position), position, "Invalid ConsumeMiddlewarePosition value.");
        }

        var middlewareType = typeof(TMiddleware);
        if (middlewareType.IsAbstract || middlewareType.IsGenericTypeDefinition || middlewareType.ContainsGenericParameters)
        {
            throw new ArgumentException(
                $"Consume middleware '{middlewareType.FullName}' must be a concrete closed class implementing {nameof(IConsumeMiddleware)}.",
                nameof(TMiddleware));
        }

        services.AddSingleton(new ConsumeMiddlewareRegistration(middlewareType, position));
        services.TryAddScoped(middlewareType);
        return services;
    }

    private static MessagingRuntimeConfiguration ValidateAndBuildConfiguration(AsterMessagingBuilder builder)
    {
        var errors = new List<string>();

        if (builder.MaxMessageBodyBytes <= 0)
        {
            errors.Add($"MaxMessageBodyBytes must be greater than zero (actual: {builder.MaxMessageBodyBytes}).");
        }

        // 0. Validate reliability defaults (tech-design-p6-p9 §2.1, §R1.4).
        var budgetValid = builder.MaxRetryBudget >= ReliabilityValidation.MinRetryBudget
            && builder.MaxRetryBudget <= ReliabilityValidation.MaxRetryBudget;
        if (!budgetValid)
        {
            errors.Add($"MaxRetryBudget must be between 1 minute and 25 minutes (actual: {builder.MaxRetryBudget}).");
        }

        var defaultRetryErrorCount = errors.Count;
        ReliabilityValidation.ValidateRetryOptions(builder.DefaultRetry, "DefaultRetry", errors);
        var defaultRetryValid = errors.Count == defaultRetryErrorCount;
        if (defaultRetryValid && budgetValid)
        {
            ReliabilityValidation.ValidateRetryBudget(builder.DefaultRetry, builder.MaxRetryBudget, "DefaultRetry", errors);
        }

        if (budgetValid && builder.CustomRetryPolicy is ExponentialBackoffRetryPolicy customBackoff)
        {
            ReliabilityValidation.ValidateRetryBudget(customBackoff.Options, builder.MaxRetryBudget, "UseRetryPolicy", errors);
        }

        var defaultRedeliveryErrorCount = errors.Count;
        ReliabilityValidation.ValidateRedeliveryIntervals(builder.DefaultRedelivery.Intervals, "DefaultRedelivery", errors);
        IRedeliveryPolicy? defaultRedelivery = null;
        if (builder.CustomRedeliveryPolicy is { } customRedelivery)
        {
            var customErrorCount = errors.Count;
            ReliabilityValidation.ValidateRedeliveryIntervals(customRedelivery.Intervals, "UseRedeliveryPolicy", errors);
            if (errors.Count == customErrorCount)
            {
                defaultRedelivery = customRedelivery;
            }
        }
        else if (errors.Count == defaultRedeliveryErrorCount)
        {
            defaultRedelivery = new IntervalRedeliveryPolicy(builder.DefaultRedelivery);
        }

        // 1. Validate transports.
        var transportMap = new Dictionary<string, TransportRegistration>(StringComparer.OrdinalIgnoreCase);
        var validTransports = new List<TransportRegistration>();

        if (builder.Transports.Count == 0)
        {
            errors.Add("At least one transport must be registered via AddTransport.");
        }
        else
        {
            foreach (var reg in builder.Transports)
            {
                if (string.IsNullOrWhiteSpace(reg.Name))
                {
                    errors.Add("Transport name cannot be null, empty, or whitespace.");
                    continue;
                }

                if (!transportMap.TryAdd(reg.Name, reg))
                {
                    errors.Add($"Duplicate transport name '{reg.Name}' (transport names are matched case-insensitively).");
                    continue;
                }

                validTransports.Add(reg);
            }
        }

        // 2. Validate default transport.
        string defaultTransport = string.Empty;
        if (validTransports.Count == 1 && !builder.DefaultTransportExplicitlySet)
        {
            defaultTransport = validTransports[0].Name;
        }
        else if (builder.DefaultTransportExplicitlySet)
        {
            if (string.IsNullOrWhiteSpace(builder.DefaultTransportName)
                || !transportMap.TryGetValue(builder.DefaultTransportName, out var defaultReg))
            {
                errors.Add($"Default transport '{builder.DefaultTransportName}' is not registered.");
            }
            else
            {
                defaultTransport = defaultReg.Name;
            }
        }
        else if (validTransports.Count > 1)
        {
            errors.Add("Multiple transports are registered; UseDefaultTransport must be called explicitly.");
        }

        // 3. Validate consumers and collect contracts.
        var registeredConsumers = new HashSet<Type>();
        var consumerMessageTypes = new Dictionary<Type, List<Type>>();
        var contractsById = new Dictionary<MessageContractId, MessageContract>();
        var contractsByType = new Dictionary<Type, MessageContract>();

        MessageContract? RegisterContractType(Type messageType, string sourceContext)
        {
            object[] attrs;
            try
            {
                attrs = messageType.GetCustomAttributes(typeof(AsterMessageAttribute), inherit: false);
            }
            catch (Exception)
            {
                errors.Add($"{sourceContext}: message type '{messageType.FullName}' has an invalid [{nameof(AsterMessageAttribute)}].");
                return null;
            }

            if (attrs.Length == 0)
            {
                errors.Add($"{sourceContext}: message type '{messageType.FullName}' is missing [{nameof(AsterMessageAttribute)}].");
                return null;
            }

            var attr = (AsterMessageAttribute)attrs[0];
            var contractId = new MessageContractId(attr.Name, attr.Version);
            var contract = new MessageContract(contractId, messageType);

            if (contractsByType.TryGetValue(messageType, out var existingByType))
            {
                return existingByType;
            }

            if (contractsById.TryGetValue(contractId, out var existing))
            {
                if (existing.ClrType != messageType)
                {
                    errors.Add(
                        $"Duplicate message contract '{contractId}': both '{existing.ClrType.FullName}' and '{messageType.FullName}' declare the same name and version.");
                    return null;
                }

                return existing;
            }

            contractsById.Add(contractId, contract);
            contractsByType.Add(messageType, contract);
            return contract;
        }

        foreach (var consumerType in builder.Consumers)
        {
            if (!registeredConsumers.Add(consumerType))
            {
                errors.Add($"Consumer '{consumerType.FullName}' is registered more than once.");
                continue;
            }

            if (consumerType.IsAbstract || consumerType.IsGenericTypeDefinition)
            {
                errors.Add($"Consumer '{consumerType.FullName}' must be a concrete closed class.");
                continue;
            }

            var msgTypes = consumerType.GetInterfaces()
                .Where(i => i.IsGenericType && i.GetGenericTypeDefinition() == typeof(IConsumer<>))
                .Select(i => i.GetGenericArguments()[0])
                .Distinct()
                .ToList();

            if (msgTypes.Count == 0)
            {
                errors.Add($"Consumer '{consumerType.FullName}' does not implement any IConsumer<TMessage> interface.");
                continue;
            }

            consumerMessageTypes[consumerType] = msgTypes;
            foreach (var msgType in msgTypes)
            {
                RegisterContractType(msgType, $"Consumer '{consumerType.FullName}'");
            }
        }

        foreach (var explicitType in builder.ExplicitContracts)
        {
            RegisterContractType(explicitType, "AddMessageContract");
        }

        // 3b. Validate sagas and request clients.
        var validatedSagas = new List<SagaRegistration>(builder.Sagas.Count);
        var seenSagaNames = new HashSet<string>(StringComparer.Ordinal);
        var sagaArgs = new SagaValidationArgs(RegisterContractType, IsValidEndpointName, seenSagaNames, errors);
        foreach (var rawSaga in builder.Sagas)
        {
            if (!registeredConsumers.Add(rawSaga.SagaType))
            {
                errors.Add($"Consumer or saga '{rawSaga.SagaType.FullName}' is registered more than once.");
                continue;
            }

            if (rawSaga.Validate(sagaArgs) is { } validatedSaga)
            {
                validatedSagas.Add(validatedSaga);
            }
        }

        var validatedRequestClients = RequestReplyConfigurationValidator.Validate(
            builder.RequestClients,
            transportMap,
            validTransports.Count,
            defaultTransport,
            RegisterContractType,
            IsValidEndpointName,
            errors);

        // 4. Apply ConfigureEndpoint callbacks and validate unregistered consumers.
        var endpointConfigs = new Dictionary<Type, EndpointConfigurator>();
        foreach (var (consumerType, configureEndpoint) in builder.EndpointConfigurators)
        {
            if (!registeredConsumers.Contains(consumerType))
            {
                errors.Add($"ConfigureEndpoint<{consumerType.Name}> called for consumer '{consumerType.FullName}' which was not registered with AddConsumer.");
                continue;
            }

            if (!endpointConfigs.TryGetValue(consumerType, out var cfg))
            {
                cfg = new EndpointConfigurator();
                endpointConfigs[consumerType] = cfg;
            }

            try
            {
                configureEndpoint(cfg);
            }
            catch (Exception)
            {
                errors.Add($"ConfigureEndpoint<{consumerType.Name}> callback failed for consumer '{consumerType.FullName}'.");
            }
        }

        // 5. Build and validate endpoints (consumers and sagas).
        var endpoints = new List<EndpointDefinition>();
        var endpointConsumers = new Dictionary<string, Type>(StringComparer.Ordinal);
        var endpointBindings = new List<EndpointBinding>();
        var seenEndpointsPerTransport = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        void BuildEndpoint(
            Type targetType,
            string targetKind,
            IReadOnlyList<Type> msgTypes,
            Func<Type, IConsumerInvoker> createInvoker,
            bool isSaga)
        {
            endpointConfigs.TryGetValue(targetType, out var cfg);

            var endpointName = cfg?.Name ?? EndpointNaming.GetDefaultEndpointName(targetType);
            if (!IsValidEndpointName(endpointName))
            {
                errors.Add($"Endpoint name '{endpointName}' for {targetKind} '{targetType.FullName}' is invalid.");
            }

            string? resolvedTransport = null;
            if (!string.IsNullOrWhiteSpace(cfg?.Transport))
            {
                if (transportMap.TryGetValue(cfg.Transport, out var reg))
                {
                    resolvedTransport = reg.Name;
                }
                else
                {
                    errors.Add($"Endpoint '{endpointName}' for {targetKind} '{targetType.FullName}' references unknown transport '{cfg.Transport}'.");
                }
            }
            else if (validTransports.Count == 1)
            {
                resolvedTransport = validTransports[0].Name;
            }
            else if (validTransports.Count > 1)
            {
                errors.Add($"Endpoint '{endpointName}' for {targetKind} '{targetType.FullName}' must explicitly specify Transport when multiple transports are registered.");
            }

            if (cfg?.PrefetchCount is < 1 or > 65_535)
            {
                errors.Add($"Endpoint '{endpointName}' PrefetchCount must be between 1 and 65535 (actual: {cfg.PrefetchCount}).");
            }

            if (cfg?.ConcurrentMessageLimit is < 1 or > 1_024)
            {
                errors.Add($"Endpoint '{endpointName}' ConcurrentMessageLimit must be between 1 and 1024 (actual: {cfg.ConcurrentMessageLimit}).");
            }

            if (resolvedTransport is null)
            {
                return;
            }

            var endpointKey = $"{resolvedTransport}/{endpointName}";
            if (!seenEndpointsPerTransport.Add(endpointKey))
            {
                errors.Add($"Duplicate endpoint name '{endpointName}' on transport '{resolvedTransport}'.");
                return;
            }

            var boundContracts = new List<MessageContractId>(msgTypes.Count);
            var invokers = new Dictionary<MessageContractId, IConsumerInvoker>(msgTypes.Count);
            foreach (var msgType in msgTypes)
            {
                if (contractsByType.TryGetValue(msgType, out var contract))
                {
                    boundContracts.Add(contract.Id);
                    invokers[contract.Id] = createInvoker(msgType);
                }
            }

            var reliability = ResolveEndpointReliability(builder, cfg, endpointName, defaultRetryValid, defaultRedelivery, isSaga, errors);

            var definition = new EndpointDefinition(
                Name: endpointName,
                TransportName: resolvedTransport,
                MessageTypes: boundContracts.ToArray(),
                PrefetchCount: cfg?.PrefetchCount,
                ConcurrentMessageLimit: cfg?.ConcurrentMessageLimit,
                Durable: cfg?.Durable)
            {
                RedeliveryIntervals = reliability.Intervals,
            };

            endpoints.Add(definition);
            endpointConsumers[endpointKey] = targetType;
            endpointBindings.Add(new EndpointBinding(
                definition,
                targetType,
                boundContracts.ToFrozenSet(),
                invokers.ToFrozenDictionary())
            {
                RetryPolicy = reliability.RetryPolicy,
                AttemptTimeout = reliability.AttemptTimeout,
                RedeliveryPolicy = reliability.Intervals.Count > 0 ? reliability.RedeliveryPolicy : null,
                ExplicitSingleAttemptWarning = reliability.ExplicitSingleAttemptWarning,
            });
        }

        foreach (var consumerType in builder.Consumers.Distinct())
        {
            if (!consumerMessageTypes.TryGetValue(consumerType, out var msgTypes))
            {
                continue;
            }

            BuildEndpoint(
                consumerType,
                "consumer",
                msgTypes,
                msgType =>
                {
                    var invokerType = typeof(ConsumerInvoker<,>).MakeGenericType(consumerType, msgType);
                    return (IConsumerInvoker)Activator.CreateInstance(invokerType)!;
                },
                isSaga: false);
        }

        foreach (var saga in validatedSagas)
        {
            BuildEndpoint(
                saga.SagaType,
                "saga",
                saga.MessageTypes,
                msgType => saga.InvokersByMessageType[msgType],
                isSaga: true);
        }

        // 5b. Validate dead-letter observers.
        var observerTypes = new List<Type>(builder.DeadLetterObservers.Count);
        var seenObservers = new HashSet<Type>();
        foreach (var observerType in builder.DeadLetterObservers)
        {
            if (!seenObservers.Add(observerType))
            {
                errors.Add($"Dead-letter observer '{observerType.FullName}' is registered more than once.");
                continue;
            }

            if (observerType.IsAbstract || observerType.IsGenericTypeDefinition || observerType.ContainsGenericParameters)
            {
                errors.Add($"Dead-letter observer '{observerType.FullName}' must be a concrete closed class implementing {nameof(IDeadLetterObserver)}.");
                continue;
            }

            observerTypes.Add(observerType);
        }

        // 6. Validate and order consume middlewares (Outer in registration order, then Innermost in registration order).
        var registeredMiddlewares = new HashSet<Type>();
        var outerMiddlewares = new List<Type>();
        var innermostMiddlewares = new List<Type>();

        foreach (var (middlewareType, position) in builder.ConsumeMiddlewares)
        {
            if (!registeredMiddlewares.Add(middlewareType))
            {
                errors.Add($"Consume middleware '{middlewareType.FullName}' is registered more than once.");
                continue;
            }

            if (middlewareType.IsAbstract || middlewareType.IsGenericTypeDefinition || middlewareType.ContainsGenericParameters)
            {
                errors.Add($"Consume middleware '{middlewareType.FullName}' must be a concrete closed class implementing {nameof(IConsumeMiddleware)}.");
                continue;
            }

            if (position == ConsumeMiddlewarePosition.Innermost)
            {
                innermostMiddlewares.Add(middlewareType);
            }
            else
            {
                outerMiddlewares.Add(middlewareType);
            }
        }

        if (errors.Count > 0)
        {
            throw new MessagingConfigurationException(errors);
        }

        var topology = new MessagingTopology(
            defaultTransport,
            validTransports.Select(t => t.Name).ToArray(),
            endpoints.ToArray(),
            endpointConsumers);

        var registry = new MessageContractRegistry(contractsByType.Values);
        var serializer = builder.Serializer ?? new SystemTextJsonMessageSerializer();

        return new MessagingRuntimeConfiguration(
            validTransports.ToArray(),
            topology,
            registry,
            serializer,
            builder.MaxMessageBodyBytes,
            endpointBindings.ToArray(),
            outerMiddlewares.ToArray(),
            innermostMiddlewares.ToArray())
        {
            ErrorClassifier = builder.ErrorClassifier,
            DeadLetterObserverTypes = observerTypes.ToArray(),
            RecordExceptionType = builder.DeadLetter.RecordExceptionType,
            MaxRetryBudget = builder.MaxRetryBudget,
            TelemetryEnabled = builder.Telemetry.Enabled,
            RequestClients = validatedRequestClients,
            Sagas = validatedSagas,
        };
    }

    private static EndpointReliability ResolveEndpointReliability(
        AsterMessagingBuilder builder,
        EndpointConfigurator? cfg,
        string endpointName,
        bool defaultRetryValid,
        IRedeliveryPolicy? defaultRedelivery,
        bool isSaga,
        List<string> errors)
    {
        var context = $"Endpoint '{endpointName}'";

        // Immediate retry: RetryPolicy > Retry > UseRetryPolicy > DefaultRetry (saga endpoints default to at least 5 attempts per NIT13).
        IRetryPolicy retryPolicy = ReliabilityDefaults.NoRetry;
        TimeSpan? attemptTimeout = null;
        var explicitSingleAttemptWarning = false;
        if (cfg?.Retry is not null && cfg.RetryPolicy is not null)
        {
            errors.Add($"{context}: Retry and RetryPolicy cannot both be set.");
        }
        else if (cfg?.RetryPolicy is { } endpointPolicy)
        {
            if (endpointPolicy is ExponentialBackoffRetryPolicy endpointBackoff && IsBudgetInRange(builder.MaxRetryBudget))
            {
                ReliabilityValidation.ValidateRetryBudget(endpointBackoff.Options, builder.MaxRetryBudget, $"{context} RetryPolicy", errors);
                explicitSingleAttemptWarning = isSaga && endpointBackoff.Options.MaxAttempts == 1;
            }

            retryPolicy = endpointPolicy;
            attemptTimeout = (endpointPolicy as ExponentialBackoffRetryPolicy)?.AttemptTimeout;
        }
        else if (cfg?.Retry is { } endpointRetry)
        {
            var before = errors.Count;
            ReliabilityValidation.ValidateRetryOptions(endpointRetry, $"{context} Retry", errors);
            if (errors.Count == before)
            {
                ReliabilityValidation.ValidateRetryBudget(endpointRetry, builder.MaxRetryBudget, $"{context} Retry", errors);
                var policy = new ExponentialBackoffRetryPolicy(endpointRetry);
                retryPolicy = policy;
                attemptTimeout = policy.AttemptTimeout;
                explicitSingleAttemptWarning = isSaga && endpointRetry.MaxAttempts == 1;
            }
        }
        else if (builder.CustomRetryPolicy is { } customRetry)
        {
            if (isSaga)
            {
                if (customRetry is ExponentialBackoffRetryPolicy customBackoff)
                {
                    if (customBackoff.Options.MaxAttempts < 5)
                    {
                        var effectiveOptions = new RetryPolicyOptions
                        {
                            MaxAttempts = 5,
                            InitialDelay = customBackoff.Options.InitialDelay,
                            MaxDelay = customBackoff.Options.MaxDelay,
                            BackoffFactor = customBackoff.Options.BackoffFactor,
                            JitterFactor = customBackoff.Options.JitterFactor,
                            AttemptTimeout = customBackoff.Options.AttemptTimeout,
                        };
                        if (IsBudgetInRange(builder.MaxRetryBudget))
                        {
                            ReliabilityValidation.ValidateRetryBudget(effectiveOptions, builder.MaxRetryBudget, $"{context} UseRetryPolicy (saga minimum 5 attempts)", errors);
                        }

                        var raisedPolicy = new ExponentialBackoffRetryPolicy(effectiveOptions)
                        {
                            JitterSource = customBackoff.JitterSource,
                        };
                        retryPolicy = raisedPolicy;
                        attemptTimeout = raisedPolicy.AttemptTimeout;
                    }
                    else
                    {
                        retryPolicy = customBackoff;
                        attemptTimeout = customBackoff.AttemptTimeout;
                    }
                }
                else
                {
                    var fallbackOptions = defaultRetryValid
                        ? new RetryPolicyOptions
                        {
                            MaxAttempts = Math.Max(builder.DefaultRetry.MaxAttempts, 5),
                            InitialDelay = builder.DefaultRetry.InitialDelay,
                            MaxDelay = builder.DefaultRetry.MaxDelay,
                            BackoffFactor = builder.DefaultRetry.BackoffFactor,
                            JitterFactor = builder.DefaultRetry.JitterFactor,
                        }
                        : new RetryPolicyOptions { MaxAttempts = 5 };
                    retryPolicy = new SagaMinimumAttemptsRetryPolicy(customRetry, new ExponentialBackoffRetryPolicy(fallbackOptions));
                }
            }
            else
            {
                retryPolicy = customRetry;
                attemptTimeout = (customRetry as ExponentialBackoffRetryPolicy)?.AttemptTimeout;
            }
        }
        else if (defaultRetryValid)
        {
            var effectiveOptions = builder.DefaultRetry;
            if (isSaga && builder.DefaultRetry.MaxAttempts < 5)
            {
                effectiveOptions = new RetryPolicyOptions
                {
                    MaxAttempts = 5,
                    InitialDelay = builder.DefaultRetry.InitialDelay,
                    MaxDelay = builder.DefaultRetry.MaxDelay,
                    BackoffFactor = builder.DefaultRetry.BackoffFactor,
                    JitterFactor = builder.DefaultRetry.JitterFactor,
                    AttemptTimeout = builder.DefaultRetry.AttemptTimeout,
                };
                if (IsBudgetInRange(builder.MaxRetryBudget))
                {
                    ReliabilityValidation.ValidateRetryBudget(effectiveOptions, builder.MaxRetryBudget, $"{context} DefaultRetry (saga minimum 5 attempts)", errors);
                }
            }

            var policy = new ExponentialBackoffRetryPolicy(effectiveOptions);
            retryPolicy = policy;
            attemptTimeout = policy.AttemptTimeout;
        }

        // Delayed redelivery: RedeliveryPolicy > Redelivery > UseRedeliveryPolicy > DefaultRedelivery.
        IRedeliveryPolicy? redeliveryPolicy = null;
        if (cfg?.Redelivery is not null && cfg.RedeliveryPolicy is not null)
        {
            errors.Add($"{context}: Redelivery and RedeliveryPolicy cannot both be set.");
        }
        else if (cfg?.RedeliveryPolicy is { } endpointRedeliveryPolicy)
        {
            var before = errors.Count;
            ReliabilityValidation.ValidateRedeliveryIntervals(endpointRedeliveryPolicy.Intervals, $"{context} RedeliveryPolicy", errors);
            if (errors.Count == before)
            {
                redeliveryPolicy = endpointRedeliveryPolicy;
            }
        }
        else if (cfg?.Redelivery is { } endpointRedelivery)
        {
            var before = errors.Count;
            ReliabilityValidation.ValidateRedeliveryIntervals(endpointRedelivery.Intervals, $"{context} Redelivery", errors);
            if (errors.Count == before)
            {
                redeliveryPolicy = new IntervalRedeliveryPolicy(endpointRedelivery);
            }
        }
        else
        {
            redeliveryPolicy = defaultRedelivery;
        }

        IReadOnlyList<TimeSpan> intervals = redeliveryPolicy is null ? [] : redeliveryPolicy.Intervals.ToArray();
        return new EndpointReliability(retryPolicy, attemptTimeout, redeliveryPolicy, intervals, explicitSingleAttemptWarning);
    }

    private static bool IsBudgetInRange(TimeSpan budget) =>
        budget >= ReliabilityValidation.MinRetryBudget && budget <= ReliabilityValidation.MaxRetryBudget;

    private sealed record EndpointReliability(
        IRetryPolicy RetryPolicy,
        TimeSpan? AttemptTimeout,
        IRedeliveryPolicy? RedeliveryPolicy,
        IReadOnlyList<TimeSpan> Intervals,
        bool ExplicitSingleAttemptWarning);

    private static bool IsValidEndpointName(string? name)
    {
        if (string.IsNullOrEmpty(name))
        {
            return false;
        }

        try
        {
            _ = new EndpointAddress(name);
            return true;
        }
        catch (ArgumentException)
        {
            return false;
        }
    }

    private sealed class SagaMinimumAttemptsRetryPolicy(IRetryPolicy inner, IRetryPolicy fallback) : IRetryPolicy
    {
        public TimeSpan? GetRetryDelay(int failedAttempt, Exception exception)
        {
            var delay = inner.GetRetryDelay(failedAttempt, exception);
            if (delay is null && failedAttempt < 5)
            {
                return fallback.GetRetryDelay(failedAttempt, exception);
            }

            return delay;
        }
    }

    private sealed class AsterMessagingMarker;
}
