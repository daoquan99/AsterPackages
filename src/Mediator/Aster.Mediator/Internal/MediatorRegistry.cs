using System.Diagnostics.CodeAnalysis;

namespace Aster.Mediator.Internal;

internal sealed class BehaviorDescriptor
{
    private readonly Type[][]? _openInterfaceArgs;
    private readonly (Type RequestType, Type ResponseType)[]? _closedPairs;

    private BehaviorDescriptor(
        Type behaviorType,
        bool isOpenGeneric,
        Type[][]? openInterfaceArgs,
        (Type RequestType, Type ResponseType)[]? closedPairs)
    {
        BehaviorType = behaviorType;
        IsOpenGeneric = isOpenGeneric;
        _openInterfaceArgs = openInterfaceArgs;
        _closedPairs = closedPairs;
    }

    public Type BehaviorType { get; }

    public bool IsOpenGeneric { get; }

    public static BehaviorDescriptor CreateOpen(Type openBehaviorType, Type[][] openInterfaceArgs) =>
        new(openBehaviorType, isOpenGeneric: true, openInterfaceArgs, closedPairs: null);

    public static BehaviorDescriptor CreateClosed(Type closedBehaviorType, (Type RequestType, Type ResponseType)[] closedPairs) =>
        new(closedBehaviorType, isOpenGeneric: false, openInterfaceArgs: null, closedPairs);

    public bool TryResolveClosedBehavior(Type requestType, Type responseType, [NotNullWhen(true)] out Type? closedBehaviorType)
    {
        if (!IsOpenGeneric)
        {
            foreach (var (req, resp) in _closedPairs!)
            {
                if (req == requestType && resp == responseType)
                {
                    closedBehaviorType = BehaviorType;
                    return true;
                }
            }

            closedBehaviorType = null;
            return false;
        }

        var arity = BehaviorType.GetGenericArguments().Length;
        var expectedInterface = typeof(IPipelineBehavior<,>).MakeGenericType(requestType, responseType);

        foreach (var ifaceArgs in _openInterfaceArgs!)
        {
            if (!TryMapTypeArguments(BehaviorType, arity, ifaceArgs[0], ifaceArgs[1], requestType, responseType, out var typeArgs))
            {
                continue;
            }

            if (TryMakeGenericType(BehaviorType, typeArgs, out var candidate) && expectedInterface.IsAssignableFrom(candidate))
            {
                closedBehaviorType = candidate;
                return true;
            }
        }

        closedBehaviorType = null;
        return false;
    }

    private static bool TryMapTypeArguments(
        Type openBehaviorType,
        int arity,
        Type requestArg,
        Type responseArg,
        Type requestType,
        Type responseType,
        [NotNullWhen(true)] out Type[]? typeArgs)
    {
        var mapped = new Type?[arity];

        if (!TryUnify(openBehaviorType, requestArg, requestType, mapped) ||
            !TryUnify(openBehaviorType, responseArg, responseType, mapped))
        {
            typeArgs = null;
            return false;
        }

        var resolved = new Type[arity];
        for (var i = 0; i < arity; i++)
        {
            if (mapped[i] is null)
            {
                typeArgs = null;
                return false;
            }

            resolved[i] = mapped[i]!;
        }

        typeArgs = resolved;
        return true;
    }

    private static bool TryUnify(Type openBehaviorType, Type pattern, Type concrete, Type?[] mapped)
    {
        if (pattern.IsGenericParameter)
        {
            if (pattern.DeclaringType != openBehaviorType)
            {
                return false;
            }

            var pos = pattern.GenericParameterPosition;
            if (mapped[pos] is null)
            {
                mapped[pos] = concrete;
                return true;
            }

            return mapped[pos] == concrete;
        }

        if (!pattern.ContainsGenericParameters)
        {
            return pattern == concrete;
        }

        if (pattern.IsArray)
        {
            return concrete.IsArray
                && pattern.GetArrayRank() == concrete.GetArrayRank()
                && TryUnify(openBehaviorType, pattern.GetElementType()!, concrete.GetElementType()!, mapped);
        }

        if (pattern.IsGenericType)
        {
            if (!concrete.IsGenericType || pattern.GetGenericTypeDefinition() != concrete.GetGenericTypeDefinition())
            {
                return false;
            }

            var patternArgs = pattern.GetGenericArguments();
            var concreteArgs = concrete.GetGenericArguments();
            if (patternArgs.Length != concreteArgs.Length)
            {
                return false;
            }

            for (var i = 0; i < patternArgs.Length; i++)
            {
                if (!TryUnify(openBehaviorType, patternArgs[i], concreteArgs[i], mapped))
                {
                    return false;
                }
            }

            return true;
        }

        return false;
    }

    private static bool TryMakeGenericType(Type openGenericType, Type[] typeArgs, [NotNullWhen(true)] out Type? closedType)
    {
        try
        {
            closedType = openGenericType.MakeGenericType(typeArgs);
            return true;
        }
        catch (ArgumentException)
        {
            closedType = null;
            return false;
        }
    }
}

/// <summary>
/// A notification handler and its declared notification types (ordinal by <c>FullName</c>). When the registration comes
/// from a generated module, <see cref="InvokerFactories"/> is parallel to <see cref="DeclaredNotificationTypes"/>.
/// </summary>
internal readonly record struct NotificationHandlerRegistration(
    Type HandlerType,
    Type[] DeclaredNotificationTypes,
    Func<NotificationInvokerBase>[]? InvokerFactories = null);

internal sealed class MediatorRegistry
{
    private readonly Dictionary<(Type RequestType, Type ResponseType), Type> _requestHandlers;
    private readonly Dictionary<Type, List<Type>> _responseTypesByRequest;
    private readonly NotificationHandlerRegistration[] _notificationHandlers;
    private readonly BehaviorDescriptor[] _behaviors;
    private readonly Dictionary<(Type RequestType, Type ResponseType), Func<Type[], RequestDispatcherBase>>? _requestDispatcherFactories;

    public MediatorRegistry(
        Dictionary<(Type RequestType, Type ResponseType), Type> requestHandlers,
        NotificationHandlerRegistration[] notificationHandlers,
        BehaviorDescriptor[] behaviors,
        NotificationPublishStrategy notificationPublishStrategy,
        Dictionary<(Type RequestType, Type ResponseType), Func<Type[], RequestDispatcherBase>>? requestDispatcherFactories = null)
    {
        _requestHandlers = requestHandlers;
        _requestDispatcherFactories = requestDispatcherFactories is { Count: > 0 } ? requestDispatcherFactories : null;
        _notificationHandlers = notificationHandlers;
        _behaviors = behaviors;
        NotificationPublishStrategy = notificationPublishStrategy;

        _responseTypesByRequest = new Dictionary<Type, List<Type>>();
        foreach (var (reqType, respType) in requestHandlers.Keys)
        {
            if (!_responseTypesByRequest.TryGetValue(reqType, out var list))
            {
                list = [];
                _responseTypesByRequest[reqType] = list;
            }

            list.Add(respType);
        }
    }

    public NotificationPublishStrategy NotificationPublishStrategy { get; }

    public ReadOnlySpan<NotificationHandlerRegistration> NotificationHandlers => _notificationHandlers;

    public IReadOnlyDictionary<(Type RequestType, Type ResponseType), Type> RequestHandlers => _requestHandlers;

    public bool TryGetRequestDispatcherFactory(
        (Type RequestType, Type ResponseType) key,
        [NotNullWhen(true)] out Func<Type[], RequestDispatcherBase>? factory)
    {
        if (_requestDispatcherFactories is null)
        {
            factory = null;
            return false;
        }

        return _requestDispatcherFactories.TryGetValue(key, out factory);
    }

    public bool TryGetRequestHandler((Type RequestType, Type ResponseType) key, [NotNullWhen(true)] out Type? handlerType) =>
        _requestHandlers.TryGetValue(key, out handlerType);

    public bool TryGetRegisteredResponseTypes(Type requestType, [NotNullWhen(true)] out IReadOnlyList<Type>? responseTypes)
    {
        if (_responseTypesByRequest.TryGetValue(requestType, out var list))
        {
            responseTypes = list;
            return true;
        }

        responseTypes = null;
        return false;
    }

    public Type[] ResolveBehaviorTypes(Type requestType, Type responseType)
    {
        if (_behaviors.Length == 0)
        {
            return [];
        }

        List<Type>? resolved = null;
        HashSet<Type>? seen = null;

        for (var i = 0; i < _behaviors.Length; i++)
        {
            if (_behaviors[i].TryResolveClosedBehavior(requestType, responseType, out var closedBehaviorType))
            {
                seen ??= [];
                if (seen.Add(closedBehaviorType))
                {
                    resolved ??= [];
                    resolved.Add(closedBehaviorType);
                }
            }
        }

        return resolved is null ? [] : [.. resolved];
    }
}
