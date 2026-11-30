using System.Reflection;
using Aster.Mediator.Internal;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Mediator;

/// <summary>
/// Configures handler scanning, pipeline behaviors, service lifetimes, and notification publishing for <c>Aster.Mediator</c>.
/// </summary>
/// <remarks>
/// Open generic request and notification handlers are skipped during scanning in v1.
/// Handlers registered manually in <see cref="IServiceCollection"/> outside <c>AddAsterMediator</c> are not dispatched.
/// </remarks>
public sealed class AsterMediatorOptions
{
    private readonly List<Assembly> _assemblies = [];
    private readonly HashSet<Assembly> _assemblySet = [];
    private readonly List<BehaviorDescriptor> _behaviors = [];
    private readonly HashSet<Type> _behaviorSet = [];

    /// <summary>
    /// Initializes a new instance of the <see cref="AsterMediatorOptions"/> class.
    /// </summary>
    public AsterMediatorOptions()
    {
    }

    internal IReadOnlyList<Assembly> Assemblies => _assemblies;

    internal IReadOnlyList<BehaviorDescriptor> Behaviors => _behaviors;

    /// <summary>
    /// Gets or sets the <see cref="ServiceLifetime"/> for <see cref="IMediator"/>, <see cref="ISender"/>, and <see cref="IPublisher"/>.
    /// Defaults to <see cref="ServiceLifetime.Scoped"/>. <see cref="ServiceLifetime.Singleton"/> is not permitted.
    /// </summary>
    /// <remarks>
    /// Warning: when using <see cref="ServiceLifetime.Transient"/>, do not inject <see cref="IMediator"/>,
    /// <see cref="ISender"/>, or <see cref="IPublisher"/> into a singleton service. Doing so creates a captive
    /// dependency bound to the root <see cref="IServiceProvider"/>, which prevents handlers and behaviors from
    /// safely resolving scoped services. Prefer <see cref="ServiceLifetime.Scoped"/> or create an explicit
    /// <see cref="IServiceScope"/> from a singleton.
    /// </remarks>
    public ServiceLifetime MediatorLifetime { get; set; } = ServiceLifetime.Scoped;

    /// <summary>
    /// Gets or sets the <see cref="ServiceLifetime"/> for discovered request handlers, notification handlers, and pipeline behaviors.
    /// Defaults to <see cref="ServiceLifetime.Transient"/>.
    /// </summary>
    public ServiceLifetime HandlerLifetime { get; set; } = ServiceLifetime.Transient;

    /// <summary>
    /// Gets or sets the strategy used when publishing notifications to multiple handlers.
    /// Defaults to <see cref="NotificationPublishStrategy.Sequential"/>.
    /// </summary>
    public NotificationPublishStrategy NotificationPublishStrategy { get; set; } = NotificationPublishStrategy.Sequential;

    /// <summary>
    /// Gets or sets a value indicating whether assembly scanning uses compile-time registration modules emitted by
    /// <c>Aster.Mediator.SourceGenerator</c> when available. Defaults to <see langword="true"/>.
    /// </summary>
    /// <remarks>
    /// An assembly without a usable module (no module attribute, or an unsupported contract version) is scanned with
    /// reflection. Set this to <see langword="false"/> when some handlers are produced by another source generator,
    /// because generated registration modules cannot see code emitted by other generators.
    /// </remarks>
    public bool UseGeneratedRegistrations { get; set; } = true;

    internal int ReflectionScanCount { get; set; }

    internal int GeneratedModuleUseCount { get; set; }

    /// <summary>
    /// Registers concrete request and notification handlers found in the specified assembly.
    /// Duplicate assemblies are ignored while preserving the first registration order.
    /// </summary>
    /// <param name="assembly">The assembly to scan.</param>
    /// <returns>This <see cref="AsterMediatorOptions"/> instance for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="assembly"/> is <see langword="null"/>.</exception>
    public AsterMediatorOptions RegisterServicesFromAssembly(Assembly assembly)
    {
        ArgumentNullException.ThrowIfNull(assembly);

        if (_assemblySet.Add(assembly))
        {
            _assemblies.Add(assembly);
        }

        return this;
    }

    /// <summary>
    /// Registers concrete request and notification handlers found in the specified assemblies.
    /// Duplicate assemblies are ignored while preserving the first registration order.
    /// </summary>
    /// <param name="assemblies">The assemblies to scan.</param>
    /// <returns>This <see cref="AsterMediatorOptions"/> instance for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="assemblies"/> or any element in it is <see langword="null"/>.</exception>
    public AsterMediatorOptions RegisterServicesFromAssemblies(params Assembly[] assemblies)
    {
        ArgumentNullException.ThrowIfNull(assemblies);

        foreach (var assembly in assemblies)
        {
            RegisterServicesFromAssembly(assembly);
        }

        return this;
    }

    /// <summary>
    /// Registers concrete request and notification handlers found in the assembly containing <typeparamref name="T"/>.
    /// </summary>
    /// <typeparam name="T">A marker type whose containing assembly will be scanned.</typeparam>
    /// <returns>This <see cref="AsterMediatorOptions"/> instance for chaining.</returns>
    public AsterMediatorOptions RegisterServicesFromAssemblyContaining<T>() =>
        RegisterServicesFromAssembly(typeof(T).Assembly);

    /// <summary>
    /// Registers an open generic pipeline behavior implementing <see cref="IPipelineBehavior{TRequest, TResponse}"/>.
    /// Behaviors execute in registration order, with the first registered behavior outermost.
    /// Duplicate behavior types are ignored while preserving the first registration position.
    /// </summary>
    /// <param name="openBehaviorType">An open generic class definition implementing <see cref="IPipelineBehavior{TRequest, TResponse}"/>.</param>
    /// <returns>This <see cref="AsterMediatorOptions"/> instance for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="openBehaviorType"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="openBehaviorType"/> is not a concrete open generic class implementing <see cref="IPipelineBehavior{TRequest, TResponse}"/>.</exception>
    public AsterMediatorOptions AddOpenBehavior(Type openBehaviorType)
    {
        ArgumentNullException.ThrowIfNull(openBehaviorType);

        if (!openBehaviorType.IsClass || openBehaviorType.IsAbstract || !openBehaviorType.IsGenericTypeDefinition)
        {
            throw new ArgumentException(
                $"Type '{openBehaviorType.FullName ?? openBehaviorType.Name}' must be a non-abstract open generic class implementing IPipelineBehavior<,>.",
                nameof(openBehaviorType));
        }

        var (hasPipelineInterface, matchingInterfaces) = FindBindableOpenPipelineInterfaces(openBehaviorType);
        if (!hasPipelineInterface)
        {
            throw new ArgumentException(
                $"Type '{openBehaviorType.FullName ?? openBehaviorType.Name}' does not implement IPipelineBehavior<,>.",
                nameof(openBehaviorType));
        }

        if (matchingInterfaces.Length == 0)
        {
            throw new ArgumentException(
                $"Type '{openBehaviorType.FullName ?? openBehaviorType.Name}' has generic type parameters that cannot be inferred from IPipelineBehavior<TRequest, TResponse>.",
                nameof(openBehaviorType));
        }

        if (_behaviorSet.Add(openBehaviorType))
        {
            _behaviors.Add(BehaviorDescriptor.CreateOpen(openBehaviorType, matchingInterfaces));
        }

        return this;
    }

    /// <summary>
    /// Registers a closed pipeline behavior class for every closed <see cref="IPipelineBehavior{TRequest, TResponse}"/> interface it implements.
    /// Behaviors execute in registration order, with the first registered behavior outermost.
    /// Duplicate behavior types are ignored while preserving the first registration position.
    /// </summary>
    /// <typeparam name="TBehavior">A concrete class implementing at least one closed <see cref="IPipelineBehavior{TRequest, TResponse}"/>.</typeparam>
    /// <returns>This <see cref="AsterMediatorOptions"/> instance for chaining.</returns>
    /// <exception cref="ArgumentException"><typeparamref name="TBehavior"/> is abstract or does not implement any closed <see cref="IPipelineBehavior{TRequest, TResponse}"/>.</exception>
    public AsterMediatorOptions AddBehavior<TBehavior>()
        where TBehavior : class
    {
        var behaviorType = typeof(TBehavior);
        if (!behaviorType.IsClass || behaviorType.IsAbstract || behaviorType.IsGenericTypeDefinition || behaviorType.ContainsGenericParameters)
        {
            throw new ArgumentException(
                $"Type '{behaviorType.FullName ?? behaviorType.Name}' must be a concrete closed class implementing IPipelineBehavior<,>.",
                nameof(TBehavior));
        }

        var pairs = behaviorType.GetInterfaces()
            .Where(static i => i.IsGenericType && i.GetGenericTypeDefinition() == typeof(IPipelineBehavior<,>))
            .Select(static i =>
            {
                var args = i.GetGenericArguments();
                return (args[0], args[1]);
            })
            .ToArray();

        if (pairs.Length == 0)
        {
            throw new ArgumentException(
                $"Type '{behaviorType.FullName ?? behaviorType.Name}' does not implement any closed IPipelineBehavior<,> interface.",
                nameof(TBehavior));
        }

        if (_behaviorSet.Add(behaviorType))
        {
            _behaviors.Add(BehaviorDescriptor.CreateClosed(behaviorType, pairs));
        }

        return this;
    }

    private static (bool HasPipelineInterface, Type[][] BindableInterfaces) FindBindableOpenPipelineInterfaces(Type openBehaviorType)
    {
        var genericParamCount = openBehaviorType.GetGenericArguments().Length;
        var hasPipelineInterface = false;
        var results = new List<Type[]>();

        foreach (var iface in openBehaviorType.GetInterfaces())
        {
            if (!iface.IsGenericType || iface.GetGenericTypeDefinition() != typeof(IPipelineBehavior<,>))
            {
                continue;
            }

            hasPipelineInterface = true;
            var ifaceArgs = iface.GetGenericArguments();
            if (CanBindAllGenericParameters(openBehaviorType, genericParamCount, ifaceArgs[0], ifaceArgs[1]))
            {
                results.Add(ifaceArgs);
            }
        }

        return (hasPipelineInterface, [.. results]);
    }

    private static bool CanBindAllGenericParameters(
        Type openBehaviorType,
        int genericParamCount,
        Type requestArg,
        Type responseArg)
    {
        var bound = new bool[genericParamCount];
        CollectGenericParameterPositions(openBehaviorType, requestArg, bound);
        CollectGenericParameterPositions(openBehaviorType, responseArg, bound);

        for (var i = 0; i < bound.Length; i++)
        {
            if (!bound[i])
            {
                return false;
            }
        }

        return true;
    }

    private static void CollectGenericParameterPositions(Type openBehaviorType, Type pattern, bool[] bound)
    {
        if (pattern.IsGenericParameter)
        {
            if (pattern.DeclaringType == openBehaviorType)
            {
                bound[pattern.GenericParameterPosition] = true;
            }

            return;
        }

        if (!pattern.ContainsGenericParameters)
        {
            return;
        }

        if (pattern.IsArray || pattern.IsByRef || pattern.IsPointer)
        {
            if (pattern.GetElementType() is { } elementType)
            {
                CollectGenericParameterPositions(openBehaviorType, elementType, bound);
            }

            return;
        }

        if (pattern.IsGenericType)
        {
            foreach (var arg in pattern.GetGenericArguments())
            {
                CollectGenericParameterPositions(openBehaviorType, arg, bound);
            }
        }
    }
}
