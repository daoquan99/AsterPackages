using Aster.Messaging.RequestReply;
using Aster.Messaging.Sagas;
using Aster.Messaging.Transport;

namespace Aster.Messaging;

/// <summary>
/// Configures transports, consumers, endpoints, message contracts, and serialization for ASTER Messaging.
/// </summary>
public sealed class AsterMessagingBuilder
{
    private const int DefaultMaxMessageBodyBytes = 4 * 1024 * 1024;

    internal List<TransportRegistration> Transports { get; } = [];
    internal List<Type> Consumers { get; } = [];
    internal List<(Type ConsumerType, Action<EndpointConfigurator> Configure)> EndpointConfigurators { get; } = [];
    internal List<Type> ExplicitContracts { get; } = [];
    internal List<(Type MiddlewareType, ConsumeMiddlewarePosition Position)> ConsumeMiddlewares { get; } = [];
    internal List<RawRequestClientRegistration> RequestClients { get; } = [];
    internal List<RawSagaRegistration> Sagas { get; } = [];
    internal string? DefaultTransportName { get; private set; }
    internal bool DefaultTransportExplicitlySet { get; private set; }
    internal IMessageSerializer? Serializer { get; private set; }
    internal IErrorClassifier ErrorClassifier { get; private set; } = DefaultErrorClassifier.Instance;
    internal IRetryPolicy? CustomRetryPolicy { get; private set; }
    internal IRedeliveryPolicy? CustomRedeliveryPolicy { get; private set; }
    internal List<Type> DeadLetterObservers { get; } = [];

    internal AsterMessagingBuilder()
    {
    }

    /// <summary>
    /// Gets or sets the maximum permitted serialized message body size in bytes. Defaults to 4 MiB (4,194,304 bytes).
    /// Must be greater than zero.
    /// </summary>
    public int MaxMessageBodyBytes { get; set; } = DefaultMaxMessageBodyBytes;

    /// <summary>
    /// Gets the default immediate in-process retry options applied to endpoints that do not override retry settings.
    /// </summary>
    public RetryPolicyOptions DefaultRetry { get; } = new();

    /// <summary>
    /// Gets the default delayed redelivery options applied to endpoints that do not override redelivery settings.
    /// </summary>
    public RedeliveryPolicyOptions DefaultRedelivery { get; } = new();

    /// <summary>
    /// Gets the dead-letter metadata options applied by the runtime.
    /// </summary>
    public DeadLetterOptions DeadLetter { get; } = new();

    /// <summary>
    /// Gets the OpenTelemetry instrumentation options for the runtime.
    /// </summary>
    public MessagingTelemetryOptions Telemetry { get; } = new();

    /// <summary>
    /// Gets or sets the maximum total wall-clock time budget permitted for immediate in-process retries per delivery.
    /// Range: 1 minute to 25 minutes. Defaults to 15 minutes.
    /// </summary>
    public TimeSpan MaxRetryBudget { get; set; } = TimeSpan.FromMinutes(15);

    /// <summary>
    /// Registers a named transport implementation.
    /// </summary>
    /// <typeparam name="TTransport">The concrete <see cref="IMessageTransport"/> type.</typeparam>
    /// <param name="name">The unique logical transport name (case-insensitive ordinal).</param>
    /// <param name="configure">Optional callback invoked after instantiating the transport before startup.</param>
    /// <returns>This builder instance for chaining.</returns>
    public AsterMessagingBuilder AddTransport<TTransport>(string name, Action<TTransport>? configure = null)
        where TTransport : class, IMessageTransport
    {
        Action<IMessageTransport>? untypedConfigure = configure is null
            ? null
            : transport => configure((TTransport)transport);

        Transports.Add(new TransportRegistration(name, typeof(TTransport), untypedConfigure));
        return this;
    }

    /// <summary>
    /// Explicitly selects the default transport used by <see cref="IPublishEndpoint"/> and <see cref="ISendEndpointProvider"/>.
    /// Required when more than one transport is registered.
    /// </summary>
    /// <param name="name">The registered name of the default transport.</param>
    /// <returns>This builder instance for chaining.</returns>
    public AsterMessagingBuilder UseDefaultTransport(string name)
    {
        DefaultTransportName = name;
        DefaultTransportExplicitlySet = true;
        return this;
    }

    /// <summary>
    /// Registers a consumer type implementing one or more <see cref="IConsumer{TMessage}"/> interfaces.
    /// Consumers are registered with scoped lifetime and executed in an isolated scope per message.
    /// </summary>
    /// <typeparam name="TConsumer">The concrete consumer class.</typeparam>
    /// <returns>This builder instance for chaining.</returns>
    public AsterMessagingBuilder AddConsumer<TConsumer>()
        where TConsumer : class
    {
        Consumers.Add(typeof(TConsumer));
        return this;
    }

    /// <summary>
    /// Overrides endpoint settings for a registered consumer.
    /// </summary>
    /// <typeparam name="TConsumer">The consumer class previously added via <see cref="AddConsumer{TConsumer}"/>.</typeparam>
    /// <param name="configure">Callback to configure endpoint options.</param>
    /// <returns>This builder instance for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="configure"/> is <see langword="null"/>.</exception>
    public AsterMessagingBuilder ConfigureEndpoint<TConsumer>(Action<EndpointConfigurator> configure)
        where TConsumer : class
    {
        ArgumentNullException.ThrowIfNull(configure);
        EndpointConfigurators.Add((typeof(TConsumer), configure));
        return this;
    }

    /// <summary>
    /// Explicitly adds a message contract type to the deserialization allow-list registry.
    /// </summary>
    /// <typeparam name="TMessage">The message CLR type decorated with <see cref="AsterMessageAttribute"/>.</typeparam>
    /// <returns>This builder instance for chaining.</returns>
    public AsterMessagingBuilder AddMessageContract<TMessage>()
    {
        ExplicitContracts.Add(typeof(TMessage));
        return this;
    }

    /// <summary>
    /// Overrides the message serializer used for outgoing and incoming envelopes.
    /// </summary>
    /// <param name="serializer">The serializer implementation.</param>
    /// <returns>This builder instance for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="serializer"/> is <see langword="null"/>.</exception>
    public AsterMessagingBuilder UseSerializer(IMessageSerializer serializer)
    {
        ArgumentNullException.ThrowIfNull(serializer);
        Serializer = serializer;
        return this;
    }

    /// <summary>
    /// Registers a scoped <see cref="IConsumeMiddleware"/> in the outer consume pipeline (registration order = outermost first).
    /// Middleware runs after envelope validation and deserialization and before consumer invocation within the per-message scope.
    /// </summary>
    /// <typeparam name="TMiddleware">The concrete middleware class implementing <see cref="IConsumeMiddleware"/>.</typeparam>
    /// <returns>This builder instance for chaining.</returns>
    public AsterMessagingBuilder UseConsumeMiddleware<TMiddleware>()
        where TMiddleware : class, IConsumeMiddleware =>
        UseConsumeMiddleware<TMiddleware>(ConsumeMiddlewarePosition.Outer);

    /// <summary>
    /// Registers a scoped <see cref="IConsumeMiddleware"/> at the specified pipeline <paramref name="position"/>.
    /// <see cref="ConsumeMiddlewarePosition.Outer"/> middleware runs in registration order outside all
    /// <see cref="ConsumeMiddlewarePosition.Innermost"/> middleware, which runs closest to the consumer.
    /// </summary>
    /// <typeparam name="TMiddleware">The concrete middleware class implementing <see cref="IConsumeMiddleware"/>.</typeparam>
    /// <param name="position">The relative pipeline position for this middleware.</param>
    /// <returns>This builder instance for chaining.</returns>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="position"/> is not a defined <see cref="ConsumeMiddlewarePosition"/> value.</exception>
    public AsterMessagingBuilder UseConsumeMiddleware<TMiddleware>(ConsumeMiddlewarePosition position)
        where TMiddleware : class, IConsumeMiddleware
    {
        if (!Enum.IsDefined(position))
        {
            throw new ArgumentOutOfRangeException(nameof(position), position, "Invalid ConsumeMiddlewarePosition value.");
        }

        ConsumeMiddlewares.Add((typeof(TMiddleware), position));
        return this;
    }

    /// <summary>
    /// Replaces the default error classifier used to distinguish transient from permanent consumption failures.
    /// To extend the default behavior, delegate to <see cref="DefaultErrorClassifier.Instance"/> from the custom classifier.
    /// A classifier that throws is treated as returning <see cref="ErrorDisposition.Permanent"/>.
    /// </summary>
    /// <param name="classifier">The custom error classifier.</param>
    /// <returns>This builder instance for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="classifier"/> is <see langword="null"/>.</exception>
    public AsterMessagingBuilder UseErrorClassifier(IErrorClassifier classifier)
    {
        ArgumentNullException.ThrowIfNull(classifier);
        ErrorClassifier = classifier;
        return this;
    }

    /// <summary>
    /// Replaces the default immediate retry policy derived from <see cref="DefaultRetry"/>.
    /// Endpoints that set <see cref="EndpointConfigurator.Retry"/> or <see cref="EndpointConfigurator.RetryPolicy"/> keep their own setting.
    /// The runtime still enforces <see cref="MaxRetryBudget"/> and a hard limit of 10 attempts per delivery.
    /// </summary>
    /// <param name="policy">The custom immediate retry policy.</param>
    /// <returns>This builder instance for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="policy"/> is <see langword="null"/>.</exception>
    public AsterMessagingBuilder UseRetryPolicy(IRetryPolicy policy)
    {
        ArgumentNullException.ThrowIfNull(policy);
        CustomRetryPolicy = policy;
        return this;
    }

    /// <summary>
    /// Replaces the default delayed redelivery policy derived from <see cref="DefaultRedelivery"/>.
    /// Endpoints that set <see cref="EndpointConfigurator.Redelivery"/> or <see cref="EndpointConfigurator.RedeliveryPolicy"/> keep their own setting.
    /// The policy's <see cref="IRedeliveryPolicy.Intervals"/> are validated like <see cref="RedeliveryPolicyOptions.Intervals"/>.
    /// </summary>
    /// <param name="policy">The custom delayed redelivery policy.</param>
    /// <returns>This builder instance for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="policy"/> is <see langword="null"/>.</exception>
    public AsterMessagingBuilder UseRedeliveryPolicy(IRedeliveryPolicy policy)
    {
        ArgumentNullException.ThrowIfNull(policy);
        CustomRedeliveryPolicy = policy;
        return this;
    }

    /// <summary>
    /// Registers a singleton <see cref="IDeadLetterObserver"/> invoked before messages are dead-lettered.
    /// Observers run sequentially in registration order with a 5 second timeout each; their failures are logged and swallowed.
    /// </summary>
    /// <typeparam name="TObserver">The concrete observer type.</typeparam>
    /// <returns>This builder instance for chaining.</returns>
    public AsterMessagingBuilder AddDeadLetterObserver<TObserver>()
        where TObserver : class, IDeadLetterObserver
    {
        DeadLetterObservers.Add(typeof(TObserver));
        return this;
    }

    /// <summary>
    /// Registers a typed singleton <see cref="IRequestClient{TRequest, TResponse}"/> targeting a configured endpoint.
    /// </summary>
    /// <remarks>
    /// Request/reply correlation always uses a runtime-generated <see cref="MessageEnvelope.MessageId"/> (GUID v7 on .NET 9+);
    /// any caller-supplied <see cref="MessageOptions.MessageId"/> on <see cref="RequestOptions"/> is ignored for request correlation.
    /// Timed-out requests do not roll back work performed by the remote consumer.
    /// </remarks>
    /// <typeparam name="TRequest">The request message contract CLR type.</typeparam>
    /// <typeparam name="TResponse">The response message contract CLR type.</typeparam>
    /// <param name="configure">Callback to configure destination, transport, and default timeout.</param>
    /// <returns>This builder instance for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="configure"/> is <see langword="null"/>.</exception>
    public AsterMessagingBuilder AddRequestClient<TRequest, TResponse>(Action<RequestClientOptions> configure)
        where TRequest : notnull
        where TResponse : notnull
    {
        ArgumentNullException.ThrowIfNull(configure);
        RequestClients.Add(new RawRequestClientRegistration(typeof(TRequest), typeof(TResponse), configure));
        return this;
    }

    /// <summary>
    /// Registers a stateful saga endpoint backed by an <see cref="ISagaStore"/>.
    /// </summary>
    /// <typeparam name="TSaga">The concrete saga handler class.</typeparam>
    /// <typeparam name="TData">The serializable saga state payload type.</typeparam>
    /// <param name="configure">Callback to configure saga name, events, correlation, and allowed states.</param>
    /// <returns>This builder instance for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="configure"/> is <see langword="null"/>.</exception>
    public AsterMessagingBuilder AddSaga<TSaga, TData>(Action<SagaConfigurator<TData>> configure)
        where TSaga : class
        where TData : class, new()
    {
        ArgumentNullException.ThrowIfNull(configure);
        Sagas.Add(new RawSagaRegistration(
            typeof(TSaga),
            typeof(TData),
            args => SagaValidator.ValidateAndBuild<TSaga, TData>(configure, args)));
        return this;
    }
}

/// <summary>
/// Configures endpoint naming, transport binding, and transport capability options for a consumer.
/// </summary>
public sealed class EndpointConfigurator
{
    internal EndpointConfigurator()
    {
    }

    /// <summary>
    /// Gets or sets an explicit endpoint name overriding the convention-based default.
    /// </summary>
    public string? Name { get; set; }

    /// <summary>
    /// Gets or sets the registered transport name hosting this endpoint. Required when multiple transports are registered.
    /// </summary>
    public string? Transport { get; set; }

    /// <summary>
    /// Gets or sets the optional prefetch count. Requires <see cref="ITransportCapabilities.Prefetch"/>.
    /// </summary>
    public int? PrefetchCount { get; set; }

    /// <summary>
    /// Gets or sets the optional maximum concurrent message executions. Values greater than 1 require <see cref="ITransportCapabilities.ConcurrentConsumers"/>.
    /// </summary>
    public int? ConcurrentMessageLimit { get; set; }

    /// <summary>
    /// Gets or sets whether the endpoint requires durable storage. Setting <see langword="true"/> requires <see cref="ITransportCapabilities.Durable"/>.
    /// </summary>
    public bool? Durable { get; set; }

    /// <summary>
    /// Gets or sets endpoint-specific immediate retry options overriding <see cref="AsterMessagingBuilder.DefaultRetry"/>.
    /// Cannot be combined with <see cref="RetryPolicy"/>.
    /// </summary>
    public RetryPolicyOptions? Retry { get; set; }

    /// <summary>
    /// Gets or sets an endpoint-specific immediate retry policy overriding <see cref="AsterMessagingBuilder.DefaultRetry"/>.
    /// Cannot be combined with <see cref="Retry"/>.
    /// </summary>
    public IRetryPolicy? RetryPolicy { get; set; }

    /// <summary>
    /// Gets or sets endpoint-specific delayed redelivery options overriding <see cref="AsterMessagingBuilder.DefaultRedelivery"/>.
    /// Cannot be combined with <see cref="RedeliveryPolicy"/>.
    /// </summary>
    public RedeliveryPolicyOptions? Redelivery { get; set; }

    /// <summary>
    /// Gets or sets an endpoint-specific delayed redelivery policy overriding <see cref="AsterMessagingBuilder.DefaultRedelivery"/>.
    /// Cannot be combined with <see cref="Redelivery"/>.
    /// </summary>
    public IRedeliveryPolicy? RedeliveryPolicy { get; set; }
}

internal sealed record TransportRegistration(
    string Name,
    Type TransportType,
    Action<IMessageTransport>? Configure);
