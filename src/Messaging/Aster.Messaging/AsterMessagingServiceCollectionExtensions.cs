using System.Collections.Frozen;
using Aster.Messaging;
using Aster.Messaging.Transport;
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

        foreach (var middlewareType in config.ConsumeMiddlewareTypes)
        {
            services.AddScoped(middlewareType);
        }

        services.AddSingleton<MessagingRuntime>();
        services.AddSingleton<IMessageBusProvider>(sp => sp.GetRequiredService<MessagingRuntime>());
        services.AddSingleton<ITransportEnvelopePublisher>(sp => sp.GetRequiredService<MessagingRuntime>());
        services.AddSingleton<IMessageEnvelopeFactory>(sp => sp.GetRequiredService<MessagingRuntime>());
        services.AddSingleton<IMessageBusState>(sp => sp.GetRequiredService<MessagingRuntime>());
        services.AddSingleton<IPublishEndpoint>(sp =>
            sp.GetRequiredService<IMessageBusProvider>().GetPublishEndpoint(config.Topology.DefaultTransport));
        services.AddSingleton<ISendEndpointProvider>(sp =>
            sp.GetRequiredService<IMessageBusProvider>().GetSendEndpointProvider(config.Topology.DefaultTransport));
        services.AddSingleton<IHostedService, AsterMessagingHostedService>();

        return services;
    }

    private static MessagingRuntimeConfiguration ValidateAndBuildConfiguration(AsterMessagingBuilder builder)
    {
        var errors = new List<string>();

        if (builder.MaxMessageBodyBytes <= 0)
        {
            errors.Add($"MaxMessageBodyBytes must be greater than zero (actual: {builder.MaxMessageBodyBytes}).");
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

        void RegisterContractType(Type messageType, string sourceContext)
        {
            object[] attrs;
            try
            {
                attrs = messageType.GetCustomAttributes(typeof(AsterMessageAttribute), inherit: false);
            }
            catch (Exception)
            {
                errors.Add($"{sourceContext}: message type '{messageType.FullName}' has an invalid [{nameof(AsterMessageAttribute)}].");
                return;
            }

            if (attrs.Length == 0)
            {
                errors.Add($"{sourceContext}: message type '{messageType.FullName}' is missing [{nameof(AsterMessageAttribute)}].");
                return;
            }

            var attr = (AsterMessageAttribute)attrs[0];
            var contractId = new MessageContractId(attr.Name, attr.Version);
            var contract = new MessageContract(contractId, messageType);

            if (contractsByType.ContainsKey(messageType))
            {
                return;
            }

            if (contractsById.TryGetValue(contractId, out var existing))
            {
                if (existing.ClrType != messageType)
                {
                    errors.Add(
                        $"Duplicate message contract '{contractId}': both '{existing.ClrType.FullName}' and '{messageType.FullName}' declare the same name and version.");
                }

                return;
            }

            contractsById.Add(contractId, contract);
            contractsByType.Add(messageType, contract);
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

        // 5. Build and validate endpoints.
        var endpoints = new List<EndpointDefinition>();
        var endpointConsumers = new Dictionary<string, Type>(StringComparer.Ordinal);
        var endpointBindings = new List<EndpointBinding>();
        var seenEndpointsPerTransport = new HashSet<string>(StringComparer.OrdinalIgnoreCase);

        foreach (var consumerType in builder.Consumers.Distinct())
        {
            if (!consumerMessageTypes.TryGetValue(consumerType, out var msgTypes))
            {
                continue;
            }

            endpointConfigs.TryGetValue(consumerType, out var cfg);

            var endpointName = cfg?.Name ?? EndpointNaming.GetDefaultEndpointName(consumerType);
            if (!IsValidEndpointName(endpointName))
            {
                errors.Add($"Endpoint name '{endpointName}' for consumer '{consumerType.FullName}' is invalid.");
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
                    errors.Add($"Endpoint '{endpointName}' for consumer '{consumerType.FullName}' references unknown transport '{cfg.Transport}'.");
                }
            }
            else if (validTransports.Count == 1)
            {
                resolvedTransport = validTransports[0].Name;
            }
            else if (validTransports.Count > 1)
            {
                errors.Add($"Endpoint '{endpointName}' for consumer '{consumerType.FullName}' must explicitly specify Transport when multiple transports are registered.");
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
                continue;
            }

            var endpointKey = $"{resolvedTransport}/{endpointName}";
            if (!seenEndpointsPerTransport.Add(endpointKey))
            {
                errors.Add($"Duplicate endpoint name '{endpointName}' on transport '{resolvedTransport}'.");
                continue;
            }

            var boundContracts = new List<MessageContractId>(msgTypes.Count);
            var invokers = new Dictionary<MessageContractId, IConsumerInvoker>(msgTypes.Count);
            foreach (var msgType in msgTypes)
            {
                if (contractsByType.TryGetValue(msgType, out var contract))
                {
                    boundContracts.Add(contract.Id);
                    var invokerType = typeof(ConsumerInvoker<,>).MakeGenericType(consumerType, msgType);
                    invokers[contract.Id] = (IConsumerInvoker)Activator.CreateInstance(invokerType)!;
                }
            }

            var definition = new EndpointDefinition(
                Name: endpointName,
                TransportName: resolvedTransport,
                MessageTypes: boundContracts.ToArray(),
                PrefetchCount: cfg?.PrefetchCount,
                ConcurrentMessageLimit: cfg?.ConcurrentMessageLimit,
                Durable: cfg?.Durable);

            endpoints.Add(definition);
            endpointConsumers[endpointKey] = consumerType;
            endpointBindings.Add(new EndpointBinding(
                definition,
                consumerType,
                boundContracts.ToFrozenSet(),
                invokers.ToFrozenDictionary()));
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

        var orderedMiddlewares = new Type[outerMiddlewares.Count + innermostMiddlewares.Count];
        outerMiddlewares.CopyTo(orderedMiddlewares, 0);
        innermostMiddlewares.CopyTo(orderedMiddlewares, outerMiddlewares.Count);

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
            orderedMiddlewares);
    }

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

    private sealed class AsterMessagingMarker;
}
