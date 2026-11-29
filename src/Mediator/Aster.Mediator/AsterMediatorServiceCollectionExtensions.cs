using System.Reflection;
using Aster.Mediator;
using Aster.Mediator.Internal;
using Microsoft.Extensions.DependencyInjection.Extensions;

namespace Microsoft.Extensions.DependencyInjection;

/// <summary>
/// Extension methods for registering <c>Aster.Mediator</c> services in an <see cref="IServiceCollection"/>.
/// </summary>
public static class AsterMediatorServiceCollectionExtensions
{
    /// <summary>
    /// Adds <c>Aster.Mediator</c> (<see cref="IMediator"/>, <see cref="ISender"/>, <see cref="IPublisher"/>),
    /// scanned request/notification handlers, and configured pipeline behaviors to the service collection.
    /// </summary>
    /// <param name="services">The target service collection.</param>
    /// <param name="configure">The configuration delegate for <see cref="AsterMediatorOptions"/>.</param>
    /// <returns>The same <see cref="IServiceCollection"/> instance for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="services"/> or <paramref name="configure"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException"><c>AddAsterMediator</c> has already been called on <paramref name="services"/>, or multiple handlers are discovered for the same request/response pair.</exception>
    /// <exception cref="ArgumentException"><see cref="AsterMediatorOptions.MediatorLifetime"/> is <see cref="ServiceLifetime.Singleton"/> or an option value is invalid.</exception>
    public static IServiceCollection AddAsterMediator(
        this IServiceCollection services,
        Action<AsterMediatorOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(services);
        ArgumentNullException.ThrowIfNull(configure);

        for (var i = 0; i < services.Count; i++)
        {
            if (services[i].ServiceType == typeof(MediatorRegistry))
            {
                throw new InvalidOperationException(
                    "Aster.Mediator has already been registered in this IServiceCollection.");
            }
        }

        var options = new AsterMediatorOptions();
        configure(options);

        ValidateOptions(options);

        var requestHandlers = new Dictionary<(Type RequestType, Type ResponseType), Type>();
        var notificationHandlers = new List<NotificationHandlerEntry>();
        var handlerConcreteTypes = new HashSet<Type>();

        ScanAssemblies(options.Assemblies, requestHandlers, notificationHandlers, handlerConcreteTypes);

        var registry = new MediatorRegistry(
            requestHandlers,
            [.. notificationHandlers],
            [.. options.Behaviors],
            options.NotificationPublishStrategy);

        services.AddSingleton(registry);
        services.AddSingleton<MediatorDispatchCache>();

        services.Add(new ServiceDescriptor(typeof(Mediator), typeof(Mediator), options.MediatorLifetime));
        services.Add(new ServiceDescriptor(typeof(IMediator), static sp => sp.GetRequiredService<Mediator>(), options.MediatorLifetime));
        services.Add(new ServiceDescriptor(typeof(ISender), static sp => sp.GetRequiredService<Mediator>(), options.MediatorLifetime));
        services.Add(new ServiceDescriptor(typeof(IPublisher), static sp => sp.GetRequiredService<Mediator>(), options.MediatorLifetime));

        foreach (var handlerType in handlerConcreteTypes)
        {
            services.TryAdd(new ServiceDescriptor(handlerType, handlerType, options.HandlerLifetime));
        }

        foreach (var behavior in options.Behaviors)
        {
            services.TryAdd(new ServiceDescriptor(behavior.BehaviorType, behavior.BehaviorType, options.HandlerLifetime));
        }

        return services;
    }

    private static void ValidateOptions(AsterMediatorOptions options)
    {
        if (options.MediatorLifetime == ServiceLifetime.Singleton)
        {
            throw new ArgumentException(
                "MediatorLifetime cannot be Singleton because handlers and behaviors may depend on scoped services. Use Scoped or Transient.",
                nameof(options));
        }

        if (options.MediatorLifetime is not (ServiceLifetime.Scoped or ServiceLifetime.Transient))
        {
            throw new ArgumentOutOfRangeException(
                nameof(options),
                options.MediatorLifetime,
                "Invalid MediatorLifetime value.");
        }

        if (options.HandlerLifetime is not (ServiceLifetime.Transient or ServiceLifetime.Scoped or ServiceLifetime.Singleton))
        {
            throw new ArgumentOutOfRangeException(
                nameof(options),
                options.HandlerLifetime,
                "Invalid HandlerLifetime value.");
        }

        if (options.NotificationPublishStrategy is not (NotificationPublishStrategy.Sequential or NotificationPublishStrategy.Parallel))
        {
            throw new ArgumentOutOfRangeException(
                nameof(options),
                options.NotificationPublishStrategy,
                "Invalid NotificationPublishStrategy value.");
        }
    }

    private static void ScanAssemblies(
        IReadOnlyList<Assembly> assemblies,
        Dictionary<(Type RequestType, Type ResponseType), Type> requestHandlers,
        List<NotificationHandlerEntry> notificationHandlers,
        HashSet<Type> handlerConcreteTypes)
    {
        for (var i = 0; i < assemblies.Count; i++)
        {
            var types = assemblies[i].GetTypes();
            Array.Sort(types, static (left, right) =>
                StringComparer.Ordinal.Compare(left.FullName, right.FullName));

            for (var j = 0; j < types.Length; j++)
            {
                var type = types[j];
                if (!type.IsClass || type.IsAbstract || type.IsGenericTypeDefinition || type.ContainsGenericParameters)
                {
                    continue;
                }

                var interfaces = type.GetInterfaces();
                List<Type>? declaredNotifications = null;

                for (var k = 0; k < interfaces.Length; k++)
                {
                    var iface = interfaces[k];
                    if (!iface.IsGenericType)
                    {
                        continue;
                    }

                    var genericDef = iface.GetGenericTypeDefinition();
                    if (genericDef == typeof(IRequestHandler<,>))
                    {
                        var args = iface.GetGenericArguments();
                        var key = (args[0], args[1]);

                        if (requestHandlers.TryGetValue(key, out var existingHandler))
                        {
                            throw new InvalidOperationException(
                                $"Multiple request handlers registered for request '{key.Item1.FullName ?? key.Item1.Name}' (response '{key.Item2.FullName ?? key.Item2.Name}'): '{existingHandler.FullName ?? existingHandler.Name}' and '{type.FullName ?? type.Name}'.");
                        }

                        requestHandlers.Add(key, type);
                        handlerConcreteTypes.Add(type);
                    }
                    else if (genericDef == typeof(INotificationHandler<>))
                    {
                        declaredNotifications ??= [];
                        declaredNotifications.Add(iface.GetGenericArguments()[0]);
                        handlerConcreteTypes.Add(type);
                    }
                }

                if (declaredNotifications is not null)
                {
                    if (declaredNotifications.Count > 1)
                    {
                        declaredNotifications.Sort(static (left, right) =>
                            StringComparer.Ordinal.Compare(left.FullName, right.FullName));
                    }

                    for (var n = 0; n < declaredNotifications.Count; n++)
                    {
                        notificationHandlers.Add(new NotificationHandlerEntry(declaredNotifications[n], type));
                    }
                }
            }
        }
    }
}
