namespace Aster.Messaging;

/// <summary>
/// Specifies the relative position of an <see cref="IConsumeMiddleware"/> in the message consumption pipeline.
/// </summary>
public enum ConsumeMiddlewarePosition
{
    /// <summary>
    /// Runs in the outer consume pipeline in registration order, outside all <see cref="Innermost"/> middleware.
    /// </summary>
    Outer = 0,

    /// <summary>
    /// Runs closest to the consumer invocation, inside all <see cref="Outer"/> middleware.
    /// Intended for transactional inbox and consumer-boundary infrastructure.
    /// </summary>
    Innermost = 1,
}

/// <summary>
/// Middleware resolved from the per-message dependency injection scope and executed around consumer invocation.
/// Registered middleware runs in registration order (outermost first), after envelope validation and deserialization.
/// Unhandled exceptions follow the transport acknowledgment contract.
/// </summary>
public interface IConsumeMiddleware
{
    /// <summary>
    /// Executes the middleware for the current incoming message.
    /// </summary>
    /// <param name="context">The consume pipeline context providing message metadata and per-message scoped services.</param>
    /// <param name="next">The delegate invoking the next middleware in the pipeline or the target consumer.</param>
    /// <returns>A task representing the asynchronous middleware execution.</returns>
    Task Invoke(ConsumeMiddlewareContext context, Func<Task> next);
}

/// <summary>
/// Carries the typed <see cref="Aster.Messaging.ConsumeContext"/>, endpoint metadata, and per-message scoped
/// <see cref="IServiceProvider"/> into an <see cref="IConsumeMiddleware"/> invocation.
/// </summary>
public sealed class ConsumeMiddlewareContext
{
    /// <summary>
    /// Initializes a new instance of the <see cref="ConsumeMiddlewareContext"/> class.
    /// </summary>
    /// <param name="consumeContext">The <see cref="Aster.Messaging.ConsumeContext"/> created for the current message.</param>
    /// <param name="consumerType">The concrete CLR type of the target consumer.</param>
    /// <param name="endpointName">The logical endpoint name receiving the message.</param>
    /// <param name="transportName">The registered transport name delivering the message.</param>
    /// <param name="services">The per-message scoped <see cref="IServiceProvider"/> shared with the consumer.</param>
    /// <exception cref="ArgumentNullException">Any argument is <see langword="null"/>.</exception>
    public ConsumeMiddlewareContext(
        ConsumeContext consumeContext,
        Type consumerType,
        string endpointName,
        string transportName,
        IServiceProvider services)
    {
        ArgumentNullException.ThrowIfNull(consumeContext);
        ArgumentNullException.ThrowIfNull(consumerType);
        ArgumentNullException.ThrowIfNull(endpointName);
        ArgumentNullException.ThrowIfNull(transportName);
        ArgumentNullException.ThrowIfNull(services);

        ConsumeContext = consumeContext;
        ConsumerType = consumerType;
        EndpointName = endpointName;
        TransportName = transportName;
        Services = services;
    }

    /// <summary>
    /// Gets the <see cref="Aster.Messaging.ConsumeContext"/> for the current message.
    /// </summary>
    public ConsumeContext ConsumeContext { get; }

    /// <summary>
    /// Gets the concrete CLR type of the consumer handling the message.
    /// </summary>
    public Type ConsumerType { get; }

    /// <summary>
    /// Gets the logical endpoint name receiving the message.
    /// </summary>
    public string EndpointName { get; }

    /// <summary>
    /// Gets the registered transport name delivering the message.
    /// </summary>
    public string TransportName { get; }

    /// <summary>
    /// Gets the per-message scoped <see cref="IServiceProvider"/> shared across middleware and the consumer.
    /// </summary>
    public IServiceProvider Services { get; }
}
