using System.Collections.Concurrent;
using System.Net.Security;
using System.Security.Authentication;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;

namespace Aster.Messaging.Transport.RabbitMQ;

/// <summary>
/// RabbitMQ transport for ASTER Messaging built on RabbitMQ.Client 7 with publisher confirms, mandatory point-to-point routing,
/// quorum queues with explicit dead-lettering, and automatic connection/channel/consumer recovery.
/// <para>
/// <b>Delivery semantics:</b> At-least-once (not exactly-once); consumers must be idempotent.
/// </para>
/// <para>
/// <b>Topology:</b> Provisioning an endpoint declares a durable quorum queue and binds it to durable fanout exchanges
/// named <c>aster.&lt;name&gt;.v&lt;version&gt;</c>. Re-provisioning the same endpoint name with the same contract set is idempotent;
/// existing bindings on the broker are never deleted automatically.
/// </para>
/// </summary>
public sealed class RabbitMqTransport : IMessageTransport
{
    private enum TransportState
    {
        Created = 0,
        Starting = 1,
        Started = 2,
        Faulted = 3,
        Stopping = 4,
        Stopped = 5,
        Disposed = 6,
    }

    private static readonly TimeSpan MaxConnectRetryDelay = TimeSpan.FromSeconds(30);

    private readonly ILogger<RabbitMqTransport> _logger;
    private readonly object _gate = new();
    private readonly CancellationTokenSource _shutdownCts = new();
    private readonly Dictionary<string, ProvisionedEndpointRecord> _endpoints = new(StringComparer.Ordinal);
    private readonly List<RabbitMqTransportConsumer> _consumers = [];
    private readonly ConcurrentDictionary<string, byte> _declaredExchanges = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, byte> _declaredEndpoints = new(StringComparer.Ordinal);
    private readonly SemaphoreSlim _topologyGate = new(1, 1);

    private TransportState _state = TransportState.Created;
    private string _transportName = string.Empty;
    private string? _connectionUriString;
    private RabbitMqTlsOptions? _tlsOptions;
    private bool _publisherConfirms = true;
    private bool _automaticRecovery = true;
    private string? _clientProvidedName;
    private TimeSpan _initialConnectRetryDelay = TimeSpan.FromSeconds(1);
    private TimeSpan _publishTimeout = TimeSpan.FromSeconds(30);
    private int _publisherChannelCount = Math.Clamp(Environment.ProcessorCount, 1, 16);
    private StartupConnectMode _startupConnectMode = StartupConnectMode.Block;
    private int _maxMessageSizeBytes = 16 * 1024 * 1024;
    private TransportCapabilities? _frozenCapabilities;

    private IConnection? _connection;
    private PublisherChannelSlot[] _publisherSlots = [];
    private PublisherChannelSlot? _deadLetterSlot;
    private int _nextPublisherSlot = -1;
    private Task? _backgroundConnectTask;
    private int _inFlightPublishes;
    private TaskCompletionSource? _inFlightPublishesDrainedTcs;

    /// <summary>
    /// Initializes a new instance of the <see cref="RabbitMqTransport"/> class.
    /// </summary>
    /// <param name="logger">Optional logger for safe diagnostic metadata (payloads, URIs, and credentials are never logged).</param>
    public RabbitMqTransport(ILogger<RabbitMqTransport>? logger = null)
    {
        _logger = logger ?? NullLogger<RabbitMqTransport>.Instance;
        Publisher = new RabbitMqTransportPublisher(this);
        Provisioner = new RabbitMqEndpointProvisioner(this);
    }

    /// <summary>
    /// Gets or sets a value indicating whether broker publisher confirms are enabled. Defaults to <see langword="true"/>.
    /// Disabling publisher confirms is intended only for testing; when <see langword="false"/>, <see cref="ITransportCapabilities.PublisherConfirms"/>
    /// is <see langword="false"/> and publish/send operations return <c>Confirmed = false</c> causing the messaging runtime to throw.
    /// </summary>
    /// <exception cref="InvalidOperationException">Assigned after the transport has started.</exception>
    public bool PublisherConfirms
    {
        get
        {
            lock (_gate)
            {
                return _publisherConfirms;
            }
        }
        set
        {
            lock (_gate)
            {
                EnsureMutableLocked(nameof(PublisherConfirms));
                _publisherConfirms = value;
            }
        }
    }

    /// <summary>
    /// Gets or sets a value indicating whether automatic connection and topology recovery are enabled. Defaults to <see langword="true"/>.
    /// When <see langword="false"/>, an unexpected connection loss transitions the transport to a faulted state.
    /// </summary>
    /// <exception cref="InvalidOperationException">Assigned after the transport has started.</exception>
    public bool AutomaticRecovery
    {
        get
        {
            lock (_gate)
            {
                return _automaticRecovery;
            }
        }
        set
        {
            lock (_gate)
            {
                EnsureMutableLocked(nameof(AutomaticRecovery));
                _automaticRecovery = value;
            }
        }
    }

    /// <summary>
    /// Gets or sets an optional client-provided connection name reported to the RabbitMQ broker.
    /// </summary>
    /// <exception cref="InvalidOperationException">Assigned after the transport has started.</exception>
    public string? ClientProvidedName
    {
        get
        {
            lock (_gate)
            {
                return _clientProvidedName;
            }
        }
        set
        {
            lock (_gate)
            {
                EnsureMutableLocked(nameof(ClientProvidedName));
                _clientProvidedName = value;
            }
        }
    }

    /// <summary>
    /// Gets or sets the initial delay between connection retry attempts during startup. Defaults to 1 second, doubling up to 30 seconds.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Assigned value is less than or equal to <see cref="TimeSpan.Zero"/>.</exception>
    /// <exception cref="InvalidOperationException">Assigned after the transport has started.</exception>
    public TimeSpan InitialConnectRetryDelay
    {
        get
        {
            lock (_gate)
            {
                return _initialConnectRetryDelay;
            }
        }
        set
        {
            if (value <= TimeSpan.Zero)
            {
                throw new ArgumentOutOfRangeException(nameof(value), "InitialConnectRetryDelay must be greater than zero.");
            }

            lock (_gate)
            {
                EnsureMutableLocked(nameof(InitialConnectRetryDelay));
                _initialConnectRetryDelay = value;
            }
        }
    }

    /// <summary>
    /// Gets or sets the maximum time to wait for a publish or send operation to be confirmed by the broker. Defaults to 30 seconds.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Assigned value is less than or equal to <see cref="TimeSpan.Zero"/>.</exception>
    /// <exception cref="InvalidOperationException">Assigned after the transport has started.</exception>
    public TimeSpan PublishTimeout
    {
        get
        {
            lock (_gate)
            {
                return _publishTimeout;
            }
        }
        set
        {
            if (value <= TimeSpan.Zero)
            {
                throw new ArgumentOutOfRangeException(nameof(value), "PublishTimeout must be greater than zero.");
            }

            lock (_gate)
            {
                EnsureMutableLocked(nameof(PublishTimeout));
                _publishTimeout = value;
            }
        }
    }

    /// <summary>
    /// Gets or sets the number of pooled publisher channels. Defaults to <c>Math.Clamp(Environment.ProcessorCount, 1, 16)</c>.
    /// Each publisher channel is guarded so only one publish executes on a given channel at a time.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Assigned value is less than 1.</exception>
    /// <exception cref="InvalidOperationException">Assigned after the transport has started.</exception>
    public int PublisherChannelCount
    {
        get
        {
            lock (_gate)
            {
                return _publisherChannelCount;
            }
        }
        set
        {
            if (value < 1)
            {
                throw new ArgumentOutOfRangeException(nameof(value), "PublisherChannelCount must be at least 1.");
            }

            lock (_gate)
            {
                EnsureMutableLocked(nameof(PublisherChannelCount));
                _publisherChannelCount = value;
            }
        }
    }

    /// <summary>
    /// Gets or sets how <see cref="Start"/> behaves while establishing the initial broker connection. Defaults to <see cref="StartupConnectMode.Block"/>.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Assigned value is not a defined <see cref="StartupConnectMode"/>.</exception>
    /// <exception cref="InvalidOperationException">Assigned after the transport has started.</exception>
    public StartupConnectMode StartupConnectMode
    {
        get
        {
            lock (_gate)
            {
                return _startupConnectMode;
            }
        }
        set
        {
            if (!Enum.IsDefined(value))
            {
                throw new ArgumentOutOfRangeException(nameof(value), "StartupConnectMode must be a valid enum value.");
            }

            lock (_gate)
            {
                EnsureMutableLocked(nameof(StartupConnectMode));
                _startupConnectMode = value;
            }
        }
    }

    /// <summary>
    /// Gets or sets the maximum message payload size in bytes enforced by this transport. Defaults to 16 MiB.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Assigned value is less than or equal to 0.</exception>
    /// <exception cref="InvalidOperationException">Assigned after the transport has started.</exception>
    public int MaxMessageSizeBytes
    {
        get
        {
            lock (_gate)
            {
                return _maxMessageSizeBytes;
            }
        }
        set
        {
            if (value <= 0)
            {
                throw new ArgumentOutOfRangeException(nameof(value), "MaxMessageSizeBytes must be greater than zero.");
            }

            lock (_gate)
            {
                EnsureMutableLocked(nameof(MaxMessageSizeBytes));
                _maxMessageSizeBytes = value;
            }
        }
    }

    internal RabbitMqTestHooks? TestHooks { get; set; }

    internal string TransportName
    {
        get
        {
            lock (_gate)
            {
                return _transportName;
            }
        }
    }

    internal int MaxObservedConcurrentChannelUsage
    {
        get
        {
            PublisherChannelSlot[] slots;
            PublisherChannelSlot? dlqSlot;
            lock (_gate)
            {
                slots = _publisherSlots;
                dlqSlot = _deadLetterSlot;
            }

            var max = 0;
            foreach (var slot in slots)
            {
                var observed = slot.Guard.MaxObservedInUse;
                if (observed > max)
                {
                    max = observed;
                }
            }

            if (dlqSlot is not null && dlqSlot.Guard.MaxObservedInUse > max)
            {
                max = dlqSlot.Guard.MaxObservedInUse;
            }

            return max;
        }
    }

    /// <inheritdoc />
    public ITransportCapabilities Capabilities
    {
        get
        {
            lock (_gate)
            {
                return _frozenCapabilities ?? BuildCapabilitiesLocked();
            }
        }
    }

    /// <inheritdoc />
    public ITransportPublisher Publisher { get; }

    /// <inheritdoc />
    public IEndpointProvisioner Provisioner { get; }

    /// <summary>
    /// Configures the AMQP/AMQPS connection URI used to connect to the RabbitMQ broker.
    /// The URI and any embedded credentials are never logged or included in exception messages.
    /// </summary>
    /// <param name="uri">An <c>amqp://</c> or <c>amqps://</c> connection URI.</param>
    /// <returns>This <see cref="RabbitMqTransport"/> instance for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="uri"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException">Called after the transport has started.</exception>
    public RabbitMqTransport ConnectionString(string uri)
    {
        ArgumentNullException.ThrowIfNull(uri);

        lock (_gate)
        {
            EnsureMutableLocked(nameof(ConnectionString));
            _connectionUriString = uri;
        }

        return this;
    }

    /// <summary>
    /// Configures TLS options for <c>amqps://</c> or explicit TLS connections.
    /// Certificate validation cannot be disabled.
    /// </summary>
    /// <param name="configure">Callback that configures <see cref="RabbitMqTlsOptions"/>.</param>
    /// <returns>This <see cref="RabbitMqTransport"/> instance for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="configure"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException">Called after the transport has started.</exception>
    public RabbitMqTransport ConfigureTls(Action<RabbitMqTlsOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);

        lock (_gate)
        {
            EnsureMutableLocked(nameof(ConfigureTls));
            _tlsOptions ??= new RabbitMqTlsOptions();
            configure(_tlsOptions);
        }

        return this;
    }

    /// <inheritdoc />
    public async Task Start(string transportName, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(transportName);
        cancellationToken.ThrowIfCancellationRequested();

        string? uriString;
        StartupConnectMode connectMode;
        ConnectionFactory factory;

        lock (_gate)
        {
            if (_state != TransportState.Created)
            {
                throw new InvalidOperationException("RabbitMqTransport has already been started, stopped, or disposed and cannot be restarted.");
            }

            uriString = _connectionUriString;
            connectMode = _startupConnectMode;
            _transportName = transportName;
            _frozenCapabilities = BuildCapabilitiesLocked();
            _state = TransportState.Starting;
        }

        try
        {
            var validatedUri = RabbitMqValidation.ValidateAndParseUri(uriString);
            factory = BuildConnectionFactory(validatedUri, transportName);

            InitializePublisherPool();

            if (connectMode == StartupConnectMode.Background)
            {
                lock (_gate)
                {
                    if (_state == TransportState.Starting)
                    {
                        _state = TransportState.Started;
                        _backgroundConnectTask = Task.Run(() => BackgroundConnectLoopAsync(factory), CancellationToken.None);
                    }
                }

                return;
            }

            using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _shutdownCts.Token);
            var connection = await ConnectWithRetryAsync(factory, linkedCts.Token).ConfigureAwait(false);
            await AttachConnectionAsync(connection, linkedCts.Token).ConfigureAwait(false);

            lock (_gate)
            {
                if (_state == TransportState.Starting)
                {
                    _state = TransportState.Started;
                }
            }
        }
        catch
        {
            lock (_gate)
            {
                if (_state == TransportState.Starting)
                {
                    _state = TransportState.Stopped;
                }
            }

            await DisposeConnectionAndPoolsAsync().ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async Task Stop(CancellationToken cancellationToken = default)
    {
        RabbitMqTransportConsumer[] consumers;
        Task? backgroundConnectTask;
        Task? inFlightPublishesTask = null;

        lock (_gate)
        {
            if (_state is TransportState.Stopped or TransportState.Disposed)
            {
                return;
            }

            if (_state == TransportState.Created)
            {
                _state = TransportState.Stopped;
                return;
            }

            _state = TransportState.Stopping;
            consumers = _consumers.ToArray();
            backgroundConnectTask = _backgroundConnectTask;
            if (_inFlightPublishes > 0)
            {
                _inFlightPublishesDrainedTcs ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                inFlightPublishesTask = _inFlightPublishesDrainedTcs.Task;
            }
        }

        CancelShutdownToken();

        if (inFlightPublishesTask is not null && !inFlightPublishesTask.IsCompleted)
        {
            try
            {
                await inFlightPublishesTask.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                // Stop cancellation requested; proceed to tear down immediately.
            }
        }

        foreach (var consumer in consumers)
        {
            await consumer.Stop(cancellationToken).ConfigureAwait(false);
        }

        if (backgroundConnectTask is not null)
        {
            try
            {
                await backgroundConnectTask.ConfigureAwait(false);
            }
            catch
            {
                // Ignore background connect cancellation during shutdown.
            }
        }

        await DisposeConnectionAndPoolsAsync().ConfigureAwait(false);

        lock (_gate)
        {
            if (_state == TransportState.Stopping)
            {
                _state = TransportState.Stopped;
            }
        }
    }

    /// <inheritdoc />
    public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        ArgumentNullException.ThrowIfNull(handler);
        RabbitMqValidation.ValidateEndpointDefinition(endpoint);

        lock (_gate)
        {
            EnsureOperationalLocked();

            if (!_endpoints.ContainsKey(endpoint.Name))
            {
                throw new InvalidOperationException($"Endpoint '{endpoint.Name}' has not been provisioned on transport '{_transportName}'.");
            }

            var consumer = new RabbitMqTransportConsumer(this, endpoint, handler, _logger);
            _consumers.Add(consumer);
            return consumer;
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        RabbitMqTransportConsumer[] consumers;
        Task? backgroundConnectTask;

        lock (_gate)
        {
            if (_state == TransportState.Disposed)
            {
                return;
            }

            _state = TransportState.Disposed;
            consumers = _consumers.ToArray();
            backgroundConnectTask = _backgroundConnectTask;
        }

        CancelShutdownToken();

        foreach (var consumer in consumers)
        {
            await consumer.DisposeAsync().ConfigureAwait(false);
        }

        await DisposeConnectionAndPoolsAsync().ConfigureAwait(false);

        if (backgroundConnectTask is not null)
        {
            try
            {
                await backgroundConnectTask.ConfigureAwait(false);
            }
            catch
            {
            }
        }

        _shutdownCts.Dispose();
        _topologyGate.Dispose();
    }

    internal IConnection? TryGetOpenConnection()
    {
        lock (_gate)
        {
            return _connection is { IsOpen: true } ? _connection : null;
        }
    }

    internal void InvalidateEndpointTopologyCache(string endpointName)
    {
        _declaredEndpoints.TryRemove(endpointName, out _);
        _declaredExchanges.Clear();
    }

    internal async Task EnsureEndpointProvisionedOnBrokerAsync(EndpointDefinition endpoint, CancellationToken cancellationToken)
    {
        if (_declaredEndpoints.ContainsKey(endpoint.Name))
        {
            return;
        }

        await _topologyGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_declaredEndpoints.ContainsKey(endpoint.Name))
            {
                return;
            }

            var connection = TryGetOpenConnection()
                ?? throw new MessagingException("RabbitMQ transport is not currently connected to the broker.");

            var channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken).ConfigureAwait(false);
            await using (channel.ConfigureAwait(false))
            {
                try
                {
                    // 1. Declare direct dead-letter exchange and durable dead-letter queue bound by endpoint name.
                    await channel.ExchangeDeclareAsync(
                        exchange: RabbitMqEnvelopeMapper.DeadLetterExchangeName,
                        type: ExchangeType.Direct,
                        durable: true,
                        autoDelete: false,
                        arguments: null,
                        cancellationToken: cancellationToken).ConfigureAwait(false);

                    var dlqName = string.Concat(endpoint.Name, RabbitMqValidation.DeadLetterSuffix);
                    var dlqArgs = new Dictionary<string, object?>
                    {
                        ["x-queue-type"] = "quorum",
                    };

                    await channel.QueueDeclareAsync(
                        queue: dlqName,
                        durable: true,
                        exclusive: false,
                        autoDelete: false,
                        arguments: dlqArgs,
                        cancellationToken: cancellationToken).ConfigureAwait(false);

                    await channel.QueueBindAsync(
                        queue: dlqName,
                        exchange: RabbitMqEnvelopeMapper.DeadLetterExchangeName,
                        routingKey: endpoint.Name,
                        arguments: null,
                        cancellationToken: cancellationToken).ConfigureAwait(false);

                    // 2. Declare main endpoint queue as durable quorum queue with fixed DLX & overflow args (tech-design-p4-p5 §6.3).
                    var queueArgs = new Dictionary<string, object?>
                    {
                        ["x-queue-type"] = "quorum",
                        ["x-dead-letter-exchange"] = RabbitMqEnvelopeMapper.DeadLetterExchangeName,
                        ["x-dead-letter-routing-key"] = endpoint.Name,
                        ["x-dead-letter-strategy"] = "at-least-once",
                        ["x-overflow"] = "reject-publish",
                    };

                    await channel.QueueDeclareAsync(
                        queue: endpoint.Name,
                        durable: true,
                        exclusive: false,
                        autoDelete: false,
                        arguments: queueArgs,
                        cancellationToken: cancellationToken).ConfigureAwait(false);

                    // 3. Declare fanout contract exchanges and bind endpoint queue to each contract.
                    foreach (var contract in endpoint.MessageTypes)
                    {
                        var exchangeName = RabbitMqValidation.FormatContractExchangeName(contract.Name, contract.Version);
                        await channel.ExchangeDeclareAsync(
                            exchange: exchangeName,
                            type: ExchangeType.Fanout,
                            durable: true,
                            autoDelete: false,
                            arguments: null,
                            cancellationToken: cancellationToken).ConfigureAwait(false);

                        await channel.QueueBindAsync(
                            queue: endpoint.Name,
                            exchange: exchangeName,
                            routingKey: string.Empty,
                            arguments: null,
                            cancellationToken: cancellationToken).ConfigureAwait(false);

                        _declaredExchanges.TryAdd(exchangeName, 0);
                    }

                    _declaredEndpoints.TryAdd(endpoint.Name, 0);
                }
                catch (OperationInterruptedException ex) when (ex.ShutdownReason?.ReplyCode == Constants.PreconditionFailed)
                {
                    throw new MessagingConfigurationException(
                        [$"RabbitMQ topology declaration failed with PRECONDITION_FAILED (406) for endpoint '{endpoint.Name}'. An existing queue or exchange has incompatible arguments."]);
                }
            }
        }
        finally
        {
            _topologyGate.Release();
        }
    }

    internal async Task PublishDeadLetterAsync(
        string endpointName,
        BasicProperties properties,
        ReadOnlyMemory<byte> body,
        CancellationToken cancellationToken)
    {
        var slot = _deadLetterSlot ?? throw new MessagingException("RabbitMQ dead-letter channel pool is not initialized.");

        using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeoutCts.CancelAfter(_publishTimeout);
        var ct = timeoutCts.Token;

        await slot.Gate.WaitAsync(ct).ConfigureAwait(false);
        try
        {
            using var guard = slot.Guard.Enter();
            var channel = await slot.GetOrCreateChannelAsync(this, ct).ConfigureAwait(false);

            await channel.BasicPublishAsync(
                exchange: RabbitMqEnvelopeMapper.DeadLetterExchangeName,
                routingKey: endpointName,
                mandatory: true,
                basicProperties: properties,
                body: body,
                cancellationToken: ct).ConfigureAwait(false);
        }
        catch (OperationInterruptedException)
        {
            await slot.ResetChannelAsync().ConfigureAwait(false);
            throw;
        }
        finally
        {
            slot.Gate.Release();
        }
    }

    private TransportCapabilities BuildCapabilitiesLocked() => new()
    {
        PublisherConfirms = _publisherConfirms,
        DelayedDelivery = false,
        NativeDeadLettering = true,
        Ordering = false,
        Partitioning = false,
        Transactions = false,
        Durable = true,
        Prefetch = true,
        ConcurrentConsumers = true,
        MaxPayloadBytes = _maxMessageSizeBytes,
        MaxHeaderCount = null,
    };

    private void EnsureMutableLocked(string memberName)
    {
        if (_state != TransportState.Created)
        {
            throw new InvalidOperationException($"{memberName} cannot be changed after RabbitMqTransport has started.");
        }
    }

    private void EnsureOperationalLocked()
    {
        if (_state == TransportState.Faulted)
        {
            throw new MessagingException($"RabbitMqTransport '{_transportName}' is faulted due to connection loss.");
        }

        if (_state != TransportState.Started)
        {
            throw new InvalidOperationException($"RabbitMqTransport is in state '{_state}' and is not accepting operations.");
        }
    }

    private ConnectionFactory BuildConnectionFactory(Uri validatedUri, string transportName)
    {
        var factory = new ConnectionFactory
        {
            Uri = validatedUri,
            AutomaticRecoveryEnabled = _automaticRecovery,
            TopologyRecoveryEnabled = _automaticRecovery,
            NetworkRecoveryInterval = TimeSpan.FromSeconds(1),
            RequestedHeartbeat = TimeSpan.FromSeconds(30),
            ClientProvidedName = string.IsNullOrWhiteSpace(_clientProvidedName)
                ? $"aster-{transportName}"
                : _clientProvidedName,
        };

        var useTls = string.Equals(validatedUri.Scheme, "amqps", StringComparison.OrdinalIgnoreCase)
            || _tlsOptions is not null;

        if (useTls)
        {
            factory.Ssl.Enabled = true;
            factory.Ssl.ServerName = !string.IsNullOrWhiteSpace(_tlsOptions?.ServerName)
                ? _tlsOptions.ServerName
                : validatedUri.Host;
            factory.Ssl.Version = _tlsOptions?.SslProtocols ?? SslProtocols.None;
            // Certificate validation is strictly enforced and cannot be disabled.
            factory.Ssl.AcceptablePolicyErrors = SslPolicyErrors.None;
            factory.Ssl.CheckCertificateRevocation = true;

            if (!string.IsNullOrWhiteSpace(_tlsOptions?.ClientCertificatePath))
            {
                factory.Ssl.CertPath = _tlsOptions.ClientCertificatePath;
                if (_tlsOptions.ClientCertificatePasswordProvider is not null)
                {
                    factory.Ssl.CertPassphrase = _tlsOptions.ClientCertificatePasswordProvider();
                }
            }
        }

        return factory;
    }

    private void InitializePublisherPool()
    {
        var slots = new PublisherChannelSlot[_publisherChannelCount];
        for (var i = 0; i < slots.Length; i++)
        {
            slots[i] = new PublisherChannelSlot(confirmsEnabled: _publisherConfirms);
        }

        var dlqSlot = new PublisherChannelSlot(confirmsEnabled: true);

        lock (_gate)
        {
            _publisherSlots = slots;
            _deadLetterSlot = dlqSlot;
        }
    }

    private async Task<IConnection> ConnectWithRetryAsync(ConnectionFactory factory, CancellationToken cancellationToken)
    {
        var attempt = 0;
        var delay = _initialConnectRetryDelay;

        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            attempt++;
            TestHooks?.OnConnectAttempt?.Invoke(attempt);

            try
            {
                var connection = await factory.CreateConnectionAsync(cancellationToken).ConfigureAwait(false);
                RabbitMqTransportLog.Connected(_logger, _transportName);
                return connection;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex)
            {
                // Never log raw URI, credentials, or exception messages that might carry endpoint credentials.
                RabbitMqTransportLog.ConnectAttemptFailed(
                    _logger,
                    _transportName,
                    attempt,
                    ex.GetType().FullName ?? ex.GetType().Name,
                    delay.TotalMilliseconds);

                await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
                delay = TimeSpan.FromTicks(Math.Min(delay.Ticks * 2, MaxConnectRetryDelay.Ticks));
            }
        }
    }

    private async Task BackgroundConnectLoopAsync(ConnectionFactory factory)
    {
        try
        {
            var connection = await ConnectWithRetryAsync(factory, _shutdownCts.Token).ConfigureAwait(false);
            await AttachConnectionAsync(connection, _shutdownCts.Token).ConfigureAwait(false);

            ProvisionedEndpointRecord[] endpoints;
            RabbitMqTransportConsumer[] consumers;
            lock (_gate)
            {
                if (_state != TransportState.Started)
                {
                    return;
                }

                endpoints = _endpoints.Values.ToArray();
                consumers = _consumers.ToArray();
            }

            foreach (var ep in endpoints)
            {
                await EnsureEndpointProvisionedOnBrokerAsync(ep.Definition, _shutdownCts.Token).ConfigureAwait(false);
            }

            foreach (var consumer in consumers)
            {
                await consumer.OnConnectionReadyAsync(_shutdownCts.Token).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (_shutdownCts.IsCancellationRequested)
        {
            // Normal shutdown while connecting in background.
        }
        catch (Exception ex)
        {
            RabbitMqTransportLog.ConnectAttemptFailed(
                _logger,
                _transportName,
                0,
                ex.GetType().FullName ?? ex.GetType().Name,
                0);
        }
    }

    private async Task AttachConnectionAsync(IConnection connection, CancellationToken cancellationToken)
    {
        connection.ConnectionShutdownAsync += OnConnectionShutdownAsync;
        connection.RecoverySucceededAsync += OnConnectionRecoverySucceededAsync;

        bool keep;
        lock (_gate)
        {
            keep = _state is TransportState.Starting or TransportState.Started;
            if (keep)
            {
                _connection = connection;
            }
        }

        if (!keep)
        {
            connection.ConnectionShutdownAsync -= OnConnectionShutdownAsync;
            connection.RecoverySucceededAsync -= OnConnectionRecoverySucceededAsync;
            await CloseConnectionSafeAsync(connection).ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();
        }
    }

    private Task OnConnectionShutdownAsync(object sender, ShutdownEventArgs e)
    {
        if (e.Initiator == ShutdownInitiator.Application)
        {
            return Task.CompletedTask;
        }

        lock (_gate)
        {
            if (_state != TransportState.Started)
            {
                return Task.CompletedTask;
            }

            if (!_automaticRecovery)
            {
                _state = TransportState.Faulted;
                RabbitMqTransportLog.ConnectionFaulted(_logger, _transportName, e.ReplyCode);
            }
        }

        return Task.CompletedTask;
    }

    private Task OnConnectionRecoverySucceededAsync(object sender, AsyncEventArgs e)
    {
        RabbitMqTransportLog.ConnectionRecovered(_logger, _transportName);
        _declaredExchanges.Clear();
        _declaredEndpoints.Clear();

        RabbitMqTransportConsumer[] consumers;
        lock (_gate)
        {
            consumers = _consumers.ToArray();
        }

        foreach (var consumer in consumers)
        {
            consumer.OnConnectionRecovered();
        }

        return Task.CompletedTask;
    }

    private async Task ProvisionCore(EndpointDefinition endpoint, CancellationToken cancellationToken)
    {
        RabbitMqValidation.ValidateEndpointDefinition(endpoint);
        cancellationToken.ThrowIfCancellationRequested();

        var newContractSet = new HashSet<MessageContractId>(endpoint.MessageTypes);
        var shouldDeclareNow = false;

        lock (_gate)
        {
            EnsureOperationalLocked();

            if (_endpoints.TryGetValue(endpoint.Name, out var existing))
            {
                if (existing.MessageTypes.SetEquals(newContractSet))
                {
                    shouldDeclareNow = !_declaredEndpoints.ContainsKey(endpoint.Name) && _connection is { IsOpen: true };
                }
                else
                {
                    throw new InvalidOperationException(
                        $"Endpoint '{endpoint.Name}' is already provisioned with a different set of message contracts.");
                }
            }
            else
            {
                shouldDeclareNow = _connection is { IsOpen: true };
            }
        }

        if (shouldDeclareNow)
        {
            await EnsureEndpointProvisionedOnBrokerAsync(endpoint, cancellationToken).ConfigureAwait(false);
        }

        lock (_gate)
        {
            if (!_endpoints.ContainsKey(endpoint.Name))
            {
                _endpoints.Add(endpoint.Name, new ProvisionedEndpointRecord(endpoint, newContractSet));
            }
        }
    }

    private async Task<TransportPublishResult> PublishCore(MessageEnvelope envelope, CancellationToken cancellationToken)
    {
        RabbitMqValidation.ValidateOutgoingEnvelope(envelope, _maxMessageSizeBytes, validateExchangeName: true);
        cancellationToken.ThrowIfCancellationRequested();

        var exchangeName = RabbitMqValidation.FormatContractExchangeName(envelope.MessageType, envelope.SchemaVersion);
        var props = RabbitMqEnvelopeMapper.ToBasicProperties(envelope);

        EnterInFlightPublish();
        try
        {
            var slot = SelectPublisherSlot();
            using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeoutCts.CancelAfter(_publishTimeout);
            var ct = timeoutCts.Token;

            for (var attempt = 0; attempt < 2; attempt++)
            {
                await slot.Gate.WaitAsync(ct).ConfigureAwait(false);
                try
                {
                    using var guard = slot.Guard.Enter();
                    var channel = await slot.GetOrCreateChannelAsync(this, ct).ConfigureAwait(false);

                    if (!_declaredExchanges.ContainsKey(exchangeName))
                    {
                        await channel.ExchangeDeclareAsync(
                            exchange: exchangeName,
                            type: ExchangeType.Fanout,
                            durable: true,
                            autoDelete: false,
                            arguments: null,
                            cancellationToken: ct).ConfigureAwait(false);
                        _declaredExchanges.TryAdd(exchangeName, 0);
                    }

                    await channel.BasicPublishAsync(
                        exchange: exchangeName,
                        routingKey: string.Empty,
                        mandatory: false,
                        basicProperties: props,
                        body: envelope.Body,
                        cancellationToken: ct).ConfigureAwait(false);

                    return _publisherConfirms
                        ? new TransportPublishResult(Confirmed: true, Routed: true)
                        : new TransportPublishResult(Confirmed: false, Routed: true, Reason: "Publisher confirms are disabled.");
                }
                catch (PublishException)
                {
                    return new TransportPublishResult(Confirmed: false, Routed: true, Reason: "Broker negatively acknowledged the publish.");
                }
                catch (OperationInterruptedException ex) when (ex.ShutdownReason?.ReplyCode == Constants.NotFound && attempt == 0)
                {
                    // Exchange was deleted out-of-band: clear cache, recreate channel, re-declare exchange once.
                    _declaredExchanges.TryRemove(exchangeName, out _);
                    await slot.ResetChannelAsync().ConfigureAwait(false);
                }
                catch (AlreadyClosedException) when (attempt == 0 && !IsStoppingOrStopped())
                {
                    _declaredExchanges.TryRemove(exchangeName, out _);
                    await slot.ResetChannelAsync().ConfigureAwait(false);
                }
                catch (Exception ex) when (IsStoppingOrStopped() && ex is not OperationCanceledException)
                {
                    throw new InvalidOperationException("RabbitMqTransport is stopping or stopped.");
                }
                catch (AlreadyClosedException)
                {
                    _declaredExchanges.Clear();
                    await slot.ResetChannelAsync().ConfigureAwait(false);
                    throw new MessagingException("RabbitMQ transport channel or connection is closed.");
                }
                catch (OperationInterruptedException ex)
                {
                    _declaredExchanges.TryRemove(exchangeName, out _);
                    await slot.ResetChannelAsync().ConfigureAwait(false);
                    throw new MessagingException($"RabbitMQ publish failed (replyCode={ex.ShutdownReason?.ReplyCode ?? 0}).");
                }
                finally
                {
                    slot.Gate.Release();
                }
            }

            throw new MessagingException("RabbitMQ publish failed after channel recovery retry.");
        }
        finally
        {
            ExitInFlightPublish();
        }
    }

    private async Task<TransportPublishResult> SendCore(MessageEnvelope envelope, string destination, CancellationToken cancellationToken)
    {
        RabbitMqValidation.ValidateOutgoingEnvelope(envelope, _maxMessageSizeBytes, validateExchangeName: false);
        RabbitMqValidation.ValidateRoutingKey(destination, nameof(destination));
        cancellationToken.ThrowIfCancellationRequested();

        var props = RabbitMqEnvelopeMapper.ToBasicProperties(envelope);

        EnterInFlightPublish();
        try
        {
            var slot = SelectPublisherSlot();
            using var timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            timeoutCts.CancelAfter(_publishTimeout);
            var ct = timeoutCts.Token;

            await slot.Gate.WaitAsync(ct).ConfigureAwait(false);
            try
            {
                using var guard = slot.Guard.Enter();
                var channel = await slot.GetOrCreateChannelAsync(this, ct).ConfigureAwait(false);

                await channel.BasicPublishAsync(
                    exchange: string.Empty,
                    routingKey: destination,
                    mandatory: true,
                    basicProperties: props,
                    body: envelope.Body,
                    cancellationToken: ct).ConfigureAwait(false);

                return _publisherConfirms
                    ? new TransportPublishResult(Confirmed: true, Routed: true)
                    : new TransportPublishResult(Confirmed: false, Routed: true, Reason: "Publisher confirms are disabled.");
            }
            catch (PublishException ex) when (ex.IsReturn)
            {
                return new TransportPublishResult(
                    Confirmed: _publisherConfirms,
                    Routed: false,
                    Reason: "Destination endpoint is unroutable.");
            }
            catch (PublishException)
            {
                return new TransportPublishResult(
                    Confirmed: false,
                    Routed: false,
                    Reason: "Broker negatively acknowledged the send.");
            }
            catch (Exception ex) when (IsStoppingOrStopped() && ex is not OperationCanceledException)
            {
                throw new InvalidOperationException("RabbitMqTransport is stopping or stopped.");
            }
            catch (AlreadyClosedException)
            {
                await slot.ResetChannelAsync().ConfigureAwait(false);
                throw new MessagingException("RabbitMQ transport channel or connection is closed.");
            }
            catch (OperationInterruptedException ex)
            {
                await slot.ResetChannelAsync().ConfigureAwait(false);
                throw new MessagingException($"RabbitMQ send failed (replyCode={ex.ShutdownReason?.ReplyCode ?? 0}).");
            }
            finally
            {
                slot.Gate.Release();
            }
        }
        finally
        {
            ExitInFlightPublish();
        }
    }

    private void EnterInFlightPublish()
    {
        lock (_gate)
        {
            EnsureOperationalLocked();
            _inFlightPublishes++;
        }
    }

    private void ExitInFlightPublish()
    {
        lock (_gate)
        {
            _inFlightPublishes--;
            if (_inFlightPublishes == 0 && _state is TransportState.Stopping or TransportState.Stopped or TransportState.Disposed)
            {
                _inFlightPublishesDrainedTcs?.TrySetResult();
            }
        }
    }

    private bool IsStoppingOrStopped()
    {
        lock (_gate)
        {
            return _state is TransportState.Stopping or TransportState.Stopped or TransportState.Disposed;
        }
    }

    private PublisherChannelSlot SelectPublisherSlot()
    {
        var slots = _publisherSlots;
        if (slots.Length == 0)
        {
            throw new InvalidOperationException("RabbitMqTransport publisher pool is not initialized.");
        }

        var index = (int)((uint)Interlocked.Increment(ref _nextPublisherSlot) % (uint)slots.Length);
        return slots[index];
    }

    private async Task DisposeConnectionAndPoolsAsync()
    {
        PublisherChannelSlot[] slots;
        PublisherChannelSlot? dlqSlot;
        IConnection? connection;

        lock (_gate)
        {
            slots = _publisherSlots;
            dlqSlot = _deadLetterSlot;
            connection = _connection;
            _connection = null;
        }

        foreach (var slot in slots)
        {
            await slot.DisposeAsync().ConfigureAwait(false);
        }

        if (dlqSlot is not null)
        {
            await dlqSlot.DisposeAsync().ConfigureAwait(false);
        }

        if (connection is not null)
        {
            connection.ConnectionShutdownAsync -= OnConnectionShutdownAsync;
            connection.RecoverySucceededAsync -= OnConnectionRecoverySucceededAsync;
            await CloseConnectionSafeAsync(connection).ConfigureAwait(false);
        }
    }

    private static async Task CloseConnectionSafeAsync(IConnection connection)
    {
        try
        {
            if (connection.IsOpen)
            {
                await connection.CloseAsync(CancellationToken.None).ConfigureAwait(false);
            }
        }
        catch
        {
            // Best-effort cleanup.
        }

        try
        {
            await connection.DisposeAsync().ConfigureAwait(false);
        }
        catch
        {
            // Best-effort cleanup.
        }
    }

    private void CancelShutdownToken()
    {
        try
        {
            _shutdownCts.Cancel();
        }
        catch (ObjectDisposedException)
        {
        }
    }

    private sealed record ProvisionedEndpointRecord(EndpointDefinition Definition, HashSet<MessageContractId> MessageTypes);

    private sealed class RabbitMqTransportPublisher(RabbitMqTransport owner) : ITransportPublisher
    {
        public Task<TransportPublishResult> Publish(MessageEnvelope envelope, CancellationToken cancellationToken = default) =>
            owner.PublishCore(envelope, cancellationToken);

        public Task<TransportPublishResult> Send(MessageEnvelope envelope, string destination, CancellationToken cancellationToken = default) =>
            owner.SendCore(envelope, destination, cancellationToken);
    }

    private sealed class RabbitMqEndpointProvisioner(RabbitMqTransport owner) : IEndpointProvisioner
    {
        public Task Provision(EndpointDefinition endpoint, CancellationToken cancellationToken = default) =>
            owner.ProvisionCore(endpoint, cancellationToken);
    }

    private sealed class PublisherChannelSlot : IAsyncDisposable
    {
        private readonly bool _confirmsEnabled;
        private IChannel? _channel;
        private RabbitMqTransport? _owner;

        public PublisherChannelSlot(bool confirmsEnabled)
        {
            _confirmsEnabled = confirmsEnabled;
        }

        public SemaphoreSlim Gate { get; } = new(1, 1);

        public ChannelGuard Guard { get; } = new();

        public async Task<IChannel> GetOrCreateChannelAsync(RabbitMqTransport owner, CancellationToken cancellationToken)
        {
            _owner = owner;

            if (_channel is { IsOpen: true })
            {
                return _channel;
            }

            await ResetChannelAsync().ConfigureAwait(false);

            var connection = owner.TryGetOpenConnection()
                ?? throw new MessagingException("RabbitMQ transport is not currently connected to the broker.");

            var options = new CreateChannelOptions(
                publisherConfirmationsEnabled: _confirmsEnabled,
                publisherConfirmationTrackingEnabled: _confirmsEnabled);

            var channel = await connection.CreateChannelAsync(options, cancellationToken).ConfigureAwait(false);
            channel.ChannelShutdownAsync += OnPublisherChannelShutdownAsync;
            _channel = channel;
            return channel;
        }

        public async Task ResetChannelAsync()
        {
            var existing = _channel;
            _channel = null;

            if (existing is null)
            {
                return;
            }

            existing.ChannelShutdownAsync -= OnPublisherChannelShutdownAsync;
            try
            {
                if (existing.IsOpen)
                {
                    await existing.CloseAsync(CancellationToken.None).ConfigureAwait(false);
                }
            }
            catch
            {
            }

            try
            {
                await existing.DisposeAsync().ConfigureAwait(false);
            }
            catch
            {
            }
        }

        public async ValueTask DisposeAsync()
        {
            await ResetChannelAsync().ConfigureAwait(false);
            Gate.Dispose();
        }

        private Task OnPublisherChannelShutdownAsync(object sender, ShutdownEventArgs e)
        {
            if (e.Initiator == ShutdownInitiator.Application)
            {
                return Task.CompletedTask;
            }

            var owner = _owner;
            if (owner is not null)
            {
                owner._declaredExchanges.Clear();
                RabbitMqTransportLog.PublisherChannelShutdown(owner._logger, owner._transportName, e.ReplyCode);
            }

            return Task.CompletedTask;
        }
    }
}
