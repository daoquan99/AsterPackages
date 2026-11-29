using System.Diagnostics.CodeAnalysis;

namespace Aster.Mediator;

/// <summary>
/// Marker interface representing a request with a response of type <typeparamref name="TResponse"/>.
/// </summary>
/// <typeparam name="TResponse">The response type returned when the request is handled.</typeparam>
public interface IRequest<out TResponse>
{
}

/// <summary>
/// Marker interface representing a request that does not return a meaningful response (returns <see cref="Unit"/>).
/// </summary>
public interface IRequest : IRequest<Unit>
{
}

/// <summary>
/// Handles a request of type <typeparamref name="TRequest"/> and produces a response of type <typeparamref name="TResponse"/>.
/// </summary>
/// <typeparam name="TRequest">The request type.</typeparam>
/// <typeparam name="TResponse">The response type.</typeparam>
public interface IRequestHandler<in TRequest, TResponse>
    where TRequest : IRequest<TResponse>
{
    /// <summary>
    /// Handles the specified request.
    /// </summary>
    /// <param name="request">The request instance.</param>
    /// <param name="ct">A token to monitor for cancellation requests.</param>
    /// <returns>A task representing the asynchronous operation and containing the response.</returns>
    Task<TResponse> Handle(TRequest request, CancellationToken ct);
}

/// <summary>
/// Handles a request of type <typeparamref name="TRequest"/> that returns <see cref="Unit"/>.
/// </summary>
/// <typeparam name="TRequest">The request type.</typeparam>
public interface IRequestHandler<in TRequest> : IRequestHandler<TRequest, Unit>
    where TRequest : IRequest
{
}

/// <summary>
/// Marker interface representing an in-process notification dispatched to zero or more handlers.
/// </summary>
public interface INotification
{
}

/// <summary>
/// Handles notifications of type <typeparamref name="TNotification"/>.
/// </summary>
/// <typeparam name="TNotification">The notification type.</typeparam>
public interface INotificationHandler<in TNotification>
    where TNotification : INotification
{
    /// <summary>
    /// Handles the specified notification.
    /// </summary>
    /// <param name="notification">The notification instance.</param>
    /// <param name="ct">A token to monitor for cancellation requests.</param>
    /// <returns>A task representing the asynchronous operation.</returns>
    Task Handle(TNotification notification, CancellationToken ct);
}

/// <summary>
/// Dispatches requests to a single registered request handler through the configured behavior pipeline.
/// </summary>
/// <remarks>
/// Only handlers discovered during <c>AddAsterMediator</c> assembly scanning are dispatched;
/// handlers registered manually outside <c>AddAsterMediator</c> are not used.
/// </remarks>
public interface ISender
{
    /// <summary>
    /// Sends a request to its registered handler and returns the response.
    /// </summary>
    /// <typeparam name="TResponse">The expected response type.</typeparam>
    /// <param name="request">The request to dispatch.</param>
    /// <param name="ct">A token to monitor for cancellation requests.</param>
    /// <returns>A task representing the asynchronous operation and containing the response.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="request"/> is <see langword="null"/>.</exception>
    /// <exception cref="OperationCanceledException"><paramref name="ct"/> is already cancelled before dispatch.</exception>
    /// <exception cref="InvalidOperationException">No handler is registered for the runtime request type and response type.</exception>
    Task<TResponse> Send<TResponse>(IRequest<TResponse> request, CancellationToken ct = default);
}

/// <summary>
/// Publishes notifications to all registered notification handlers.
/// </summary>
/// <remarks>
/// Only handlers discovered during <c>AddAsterMediator</c> assembly scanning are invoked;
/// handlers registered manually outside <c>AddAsterMediator</c> are not used.
/// Dispatch is polymorphic: handlers registered for base classes or interfaces assignable from
/// the notification's runtime type are invoked. If a handler type implements multiple matching
/// <see cref="INotificationHandler{TNotification}"/> interfaces and one is uniquely most specific,
/// it is invoked once via that interface; if multiple equally specific interfaces match (ambiguous),
/// <see cref="Publish"/> faults with <see cref="InvalidOperationException"/>.
/// </remarks>
public interface IPublisher
{
    /// <summary>
    /// Publishes a notification polymorphically to all matching notification handlers using the configured <see cref="NotificationPublishStrategy"/>.
    /// </summary>
    /// <remarks>
    /// Dispatch is polymorphic by runtime notification type: any registered handler whose declared
    /// <c>TNotification</c> is assignable from <paramref name="notification"/>'s runtime type is invoked.
    /// If a single handler class implements multiple matching <see cref="INotificationHandler{TNotification}"/>
    /// interfaces (for example, both a base type and a derived type) and one is uniquely most specific, it is
    /// invoked once per publish via that interface. If multiple equally specific interfaces match with no
    /// unique most specific interface (for example, sibling interfaces), dispatch is ambiguous and fails with
    /// <see cref="InvalidOperationException"/>.
    /// </remarks>
    /// <param name="notification">The notification to publish.</param>
    /// <param name="ct">A token to monitor for cancellation requests.</param>
    /// <returns>A task representing the asynchronous publish operation.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="notification"/> is <see langword="null"/>.</exception>
    /// <exception cref="OperationCanceledException"><paramref name="ct"/> is already cancelled before dispatch.</exception>
    /// <exception cref="InvalidOperationException">A registered handler implements multiple equally specific matching <see cref="INotificationHandler{TNotification}"/> interfaces for the notification's runtime type.</exception>
    Task Publish(INotification notification, CancellationToken ct = default);
}

/// <summary>
/// Combines request dispatching (<see cref="ISender"/>) and notification publishing (<see cref="IPublisher"/>).
/// </summary>
public interface IMediator : ISender, IPublisher
{
}

/// <summary>
/// Represents the next delegate in a request handling pipeline.
/// </summary>
/// <typeparam name="TResponse">The response type.</typeparam>
/// <returns>A task representing the next pipeline stage and containing the response.</returns>
[SuppressMessage(
    "Naming",
    "CA1711:Identifiers should not have incorrect suffix",
    Justification = "Frozen public API delegate name per docs/specs/aster/tech-design.md §2.1.")]
public delegate Task<TResponse> RequestHandlerDelegate<TResponse>();

/// <summary>
/// Defines a pipeline behavior that wraps execution of a request handler.
/// </summary>
/// <typeparam name="TRequest">The request type.</typeparam>
/// <typeparam name="TResponse">The response type.</typeparam>
public interface IPipelineBehavior<TRequest, TResponse>
    where TRequest : IRequest<TResponse>
{
    /// <summary>
    /// Executes behavior logic around the invocation of <paramref name="next"/>.
    /// </summary>
    /// <param name="request">The request being handled.</param>
    /// <param name="next">The delegate invoking the next behavior or the request handler.</param>
    /// <param name="ct">A token to monitor for cancellation requests.</param>
    /// <returns>A task representing the asynchronous operation and containing the response.</returns>
    Task<TResponse> Handle(TRequest request, RequestHandlerDelegate<TResponse> next, CancellationToken ct);
}

/// <summary>
/// Controls how multiple notification handlers are invoked when publishing a notification.
/// </summary>
public enum NotificationPublishStrategy
{
    /// <summary>
    /// Invokes handlers sequentially in deterministic order and stops on the first exception.
    /// </summary>
    Sequential = 0,

    /// <summary>
    /// Invokes all handlers concurrently and aggregates all failures into an <see cref="AggregateException"/>.
    /// </summary>
    Parallel = 1,
}
