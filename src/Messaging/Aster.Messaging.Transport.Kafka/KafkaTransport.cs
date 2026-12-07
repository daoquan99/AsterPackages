using System.Collections;
using System.Collections.Concurrent;
using System.Collections.Frozen;
using System.Diagnostics.CodeAnalysis;
using System.Globalization;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;

namespace Aster.Messaging.Transport.Kafka;

/// <summary>
/// Apache Kafka transport for ASTER Messaging providing at-least-once delivery (not exactly-once),
/// per-partition ordering, explicit dead-letter topic routing, health probing, and DLQ administration.
/// </summary>
public sealed class KafkaTransport : IMessageTransport, ITransportHealthProbe, IDeadLetterQueueAdmin
{
    private enum TransportState
    {
        Created = 0,
        Starting = 1,
        Started = 2,
        Stopping = 3,
        Stopped = 4,
        Disposed = 5,
    }

    private static readonly TimeSpan MetadataRequestTimeout = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan LeaderWaitTimeout = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan LeaderPollInterval = TimeSpan.FromMilliseconds(100);
    private static readonly TimeSpan MaxRetryBackoff = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan InitialRecoveryBackoff = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan SendDescribeTimeout = TimeSpan.FromSeconds(2);
    private static readonly TimeSpan NegativeSendCacheTtl = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan PositiveSendCacheTtl = TimeSpan.FromMinutes(5);
    private static readonly TimeSpan ProducerFlushTimeout = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan AdminConsumeTimeout = TimeSpan.FromSeconds(2);

    private readonly ILogger<KafkaTransport> _logger;
    private readonly KafkaSecurityOptions _securityOptions = new();
    private readonly LockableClientProperties _clientProperties;
    private readonly KafkaTransportCapabilities _capabilities;
    private readonly KafkaTransportPublisher _publisher;
    private readonly KafkaEndpointProvisioner _provisioner;
    private readonly ConcurrentDictionary<string, FrozenSet<string>> _provisionedEndpoints = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, EndpointDefinition> _provisionedDefinitions = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, byte> _appliedProvisions = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, byte> _knownTopics = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, DateTimeOffset> _positiveSendCache = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, DateTimeOffset> _negativeSendCache = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, SemaphoreSlim> _adminLocks = new(StringComparer.Ordinal);
    private readonly List<EndpointDefinition> _pendingProvisions = [];
    private readonly List<KafkaTransportConsumer> _consumers = [];
    private readonly object _gate = new();

    private string? _bootstrapServers;
    private string? _clientId;
    private string? _consumerGroupPrefix;
    private KafkaStartupConnectMode _startupConnectMode = KafkaStartupConnectMode.Block;
    private TimeSpan _initialConnectRetryDelay = TimeSpan.FromSeconds(1);
    private TimeSpan _publishTimeout = TimeSpan.FromSeconds(30);
    private int _maxMessageBytes = 4_521_984;
    private int _defaultPartitionCount = 3;
    private short _replicationFactor = -1;
    private bool _createTopics = true;
    private TimeSpan _commitInterval = TimeSpan.FromSeconds(5);
    private TimeSpan _healthInterval = TimeSpan.FromSeconds(30);
    private TimeSpan? _producerLinger;
    private int? _producerBatchSizeBytes;
    private KafkaCompression _producerCompression = KafkaCompression.None;
    private int _partitionQueueCapacity = KafkaValidation.DefaultPartitionQueueCapacity;

    private TransportState _state = TransportState.Created;
    private string _transportName = "kafka";
    private AdminClientConfig? _adminConfig;
    private ProducerConfig? _producerConfig;
    private ConsumerConfig? _consumerConfigTemplate;
    private IKafkaAdminPort? _adminPort;
    private IKafkaProducerPort? _producerPort;
    private CancellationTokenSource? _backgroundLoopsCts;
    private Task? _connectTask;
    private Task? _healthTask;
    private Task? _producerRecoveryTask;
    private int _producerRecoveryScheduled;
    private int _inFlightPublishes;
    private TaskCompletionSource? _inFlightDrainedTcs;
    private Task? _stopTask;
    private bool _metadataReady;
    private bool _nonFatalErrorActive;
    private bool _fatalErrorActive;
    private long _lastMetadataSuccessUtcTicks;

    /// <summary>
    /// Initializes a new instance of <see cref="KafkaTransport"/>.
    /// </summary>
    /// <param name="logger">Optional logger for transport diagnostics and safety warnings.</param>
    public KafkaTransport(ILogger<KafkaTransport>? logger = null)
    {
        _logger = logger ?? NullLogger<KafkaTransport>.Instance;
        _clientProperties = new LockableClientProperties(this);
        _capabilities = new KafkaTransportCapabilities(this);
        _publisher = new KafkaTransportPublisher(this);
        _provisioner = new KafkaEndpointProvisioner(this);
    }

    /// <summary>
    /// Configures the comma-separated list of Kafka bootstrap brokers (<c>host:port</c>).
    /// </summary>
    /// <param name="servers">Comma-separated <c>host:port</c> entries without URI schemes or credentials.</param>
    /// <returns>The current <see cref="KafkaTransport"/> instance for chaining.</returns>
    public KafkaTransport BootstrapServers(string servers)
    {
        ArgumentNullException.ThrowIfNull(servers);

        lock (_gate)
        {
            EnsureCreatedLocked();
            _bootstrapServers = servers;
        }

        return this;
    }

    /// <summary>
    /// Configures authentication and TLS security options for Kafka connections.
    /// </summary>
    /// <param name="configure">Callback to configure <see cref="KafkaSecurityOptions"/>.</param>
    /// <returns>The current <see cref="KafkaTransport"/> instance for chaining.</returns>
    public KafkaTransport ConfigureSecurity(Action<KafkaSecurityOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);

        lock (_gate)
        {
            EnsureCreatedLocked();
            configure(_securityOptions);
        }

        return this;
    }

    /// <summary>
    /// Gets or sets the optional librdkafka <c>client.id</c> value. Defaults to <see langword="null"/>.
    /// </summary>
    public string? ClientId
    {
        get
        {
            lock (_gate)
            {
                return _clientId;
            }
        }
        set
        {
            lock (_gate)
            {
                EnsureCreatedLocked();
                _clientId = value;
            }
        }
    }

    /// <summary>
    /// Gets or sets the optional prefix prepended to endpoint names when forming Kafka consumer group IDs. Defaults to <see langword="null"/>.
    /// </summary>
    public string? ConsumerGroupPrefix
    {
        get
        {
            lock (_gate)
            {
                return _consumerGroupPrefix;
            }
        }
        set
        {
            lock (_gate)
            {
                EnsureCreatedLocked();
                _consumerGroupPrefix = value;
            }
        }
    }

    /// <summary>
    /// Gets or sets how <see cref="Start"/> behaves when initial broker metadata is unreachable. Defaults to <see cref="KafkaStartupConnectMode.Block"/>.
    /// </summary>
    public KafkaStartupConnectMode StartupConnectMode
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
            lock (_gate)
            {
                EnsureCreatedLocked();
                _startupConnectMode = value;
            }
        }
    }

    /// <summary>
    /// Gets or sets the initial delay between startup metadata connection retries (doubles up to 30 seconds). Defaults to 1 second.
    /// </summary>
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
            lock (_gate)
            {
                EnsureCreatedLocked();
                _initialConnectRetryDelay = value;
            }
        }
    }

    /// <summary>
    /// Gets or sets the producer delivery timeout (<c>message.timeout.ms</c>). Defaults to 30 seconds.
    /// </summary>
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
            lock (_gate)
            {
                EnsureCreatedLocked();
                _publishTimeout = value;
            }
        }
    }

    /// <summary>
    /// Gets or sets the maximum Kafka message size in bytes (1,376,256 to 104,857,600; default 4,521,984).
    /// </summary>
    public int MaxMessageBytes
    {
        get
        {
            lock (_gate)
            {
                return _maxMessageBytes;
            }
        }
        set
        {
            lock (_gate)
            {
                EnsureCreatedLocked();
                _maxMessageBytes = value;
            }
        }
    }

    /// <summary>
    /// Gets or sets the partition count used when provisioning new Kafka topics (1 to 1000; default 3).
    /// </summary>
    public int DefaultPartitionCount
    {
        get
        {
            lock (_gate)
            {
                return _defaultPartitionCount;
            }
        }
        set
        {
            lock (_gate)
            {
                EnsureCreatedLocked();
                _defaultPartitionCount = value;
            }
        }
    }

    /// <summary>
    /// Gets or sets the replication factor used when creating Kafka topics (-1 uses the broker default).
    /// </summary>
    public short ReplicationFactor
    {
        get
        {
            lock (_gate)
            {
                return _replicationFactor;
            }
        }
        set
        {
            lock (_gate)
            {
                EnsureCreatedLocked();
                _replicationFactor = value;
            }
        }
    }

    /// <summary>
    /// Gets or sets a value indicating whether missing topics are automatically created during provisioning and publishing. Defaults to <see langword="true"/>.
    /// </summary>
    public bool CreateTopics
    {
        get
        {
            lock (_gate)
            {
                return _createTopics;
            }
        }
        set
        {
            lock (_gate)
            {
                EnsureCreatedLocked();
                _createTopics = value;
            }
        }
    }

    /// <summary>
    /// Gets or sets the periodic offset auto-commit interval (<c>auto.commit.interval.ms</c>, 100 ms to 60 s). Defaults to 5 seconds.
    /// </summary>
    public TimeSpan CommitInterval
    {
        get
        {
            lock (_gate)
            {
                return _commitInterval;
            }
        }
        set
        {
            lock (_gate)
            {
                EnsureCreatedLocked();
                _commitInterval = value;
            }
        }
    }

    /// <summary>
    /// Gets or sets the periodic broker metadata probe interval for <see cref="GetHealth"/>. Defaults to 30 seconds.
    /// </summary>
    public TimeSpan HealthInterval
    {
        get
        {
            lock (_gate)
            {
                return _healthInterval;
            }
        }
        set
        {
            lock (_gate)
            {
                EnsureCreatedLocked();
                _healthInterval = value;
            }
        }
    }

    /// <summary>
    /// Gets the dictionary of advanced librdkafka properties merged into underlying clients, excluding protected properties.
    /// </summary>
    public IDictionary<string, string> ClientProperties => _clientProperties;

    /// <summary>
    /// Gets or sets the optional producer linger duration (<c>linger.ms</c>, 0 to 1000 whole milliseconds).
    /// When <see langword="null"/> (default), librdkafka uses its default value.
    /// </summary>
    public TimeSpan? ProducerLinger
    {
        get
        {
            lock (_gate)
            {
                return _producerLinger;
            }
        }
        set
        {
            if (value is { } linger
                && (linger < TimeSpan.Zero || linger > KafkaValidation.MaxProducerLinger || linger.Ticks % TimeSpan.TicksPerMillisecond != 0))
            {
                throw new ArgumentOutOfRangeException(
                    nameof(value),
                    value,
                    "ProducerLinger must be between 0 and 1000 whole milliseconds.");
            }

            lock (_gate)
            {
                EnsureCreatedLocked();
                _producerLinger = value;
            }
        }
    }

    /// <summary>
    /// Gets or sets the optional producer batch size in bytes (<c>batch.size</c>, 1024 to <see cref="MaxMessageBytes"/>).
    /// When <see langword="null"/> (default), librdkafka uses its default value.
    /// </summary>
    public int? ProducerBatchSizeBytes
    {
        get
        {
            lock (_gate)
            {
                return _producerBatchSizeBytes;
            }
        }
        set
        {
            if (value is < KafkaValidation.MinProducerBatchSizeBytes)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(value),
                    value,
                    $"ProducerBatchSizeBytes must be at least {KafkaValidation.MinProducerBatchSizeBytes} bytes.");
            }

            lock (_gate)
            {
                EnsureCreatedLocked();
                _producerBatchSizeBytes = value;
            }
        }
    }

    /// <summary>
    /// Gets or sets the producer compression codec (<c>compression.type</c>). Defaults to <see cref="KafkaCompression.None"/>.
    /// </summary>
    public KafkaCompression ProducerCompression
    {
        get
        {
            lock (_gate)
            {
                return _producerCompression;
            }
        }
        set
        {
            if (!Enum.IsDefined(value))
            {
                throw new ArgumentOutOfRangeException(nameof(value), value, "ProducerCompression must be a valid KafkaCompression value.");
            }

            lock (_gate)
            {
                EnsureCreatedLocked();
                _producerCompression = value;
            }
        }
    }

    /// <summary>
    /// Gets or sets the maximum number of prefetched records buffered per assigned partition before pausing consumption
    /// (1 to 65,536; defaults to 256). Consumption pauses when the per-partition queue reaches this high-water mark and
    /// resumes once it drains to half capacity (low-water hysteresis). Total managed buffer memory across assigned
    /// partitions is approximately <c>partitions × (PartitionQueueCapacity + 1) × averageMessageBytes</c>, and in the
    /// worst case up to <c>partitions × (PartitionQueueCapacity + 1) × MaxMessageBytes</c>.
    /// </summary>
    public int PartitionQueueCapacity
    {
        get
        {
            lock (_gate)
            {
                return _partitionQueueCapacity;
            }
        }
        set
        {
            if (value is < KafkaValidation.MinPartitionQueueCapacity or > KafkaValidation.MaxPartitionQueueCapacity)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(value),
                    value,
                    $"PartitionQueueCapacity must be between {KafkaValidation.MinPartitionQueueCapacity} and {KafkaValidation.MaxPartitionQueueCapacity}.");
            }

            lock (_gate)
            {
                EnsureCreatedLocked();
                _partitionQueueCapacity = value;
            }
        }
    }

    internal KafkaTestHooks? TestHooks { get; set; }

    internal IKafkaPortFactory PortFactory { get; set; } = DefaultKafkaPortFactory.Instance;

    internal TimeProvider TimeProvider { get; set; } = TimeProvider.System;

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

    internal bool IsMetadataReady => Volatile.Read(ref _metadataReady);

    internal async Task CommitNow()
    {
        KafkaTransportConsumer[] snapshot;
        lock (_gate)
        {
            snapshot = [.. _consumers];
        }

        foreach (var consumer in snapshot)
        {
            await consumer.CommitNowAsync().ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public ITransportCapabilities Capabilities => _capabilities;

    /// <inheritdoc />
    public ITransportPublisher Publisher => _publisher;

    /// <inheritdoc />
    public IEndpointProvisioner Provisioner => _provisioner;

    /// <inheritdoc />
    public async Task Start(string transportName, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(transportName);
        cancellationToken.ThrowIfCancellationRequested();

        string bootstrapServers;
        string? clientId;
        string? prefix;
        KafkaStartupConnectMode connectMode;
        TimeSpan retryDelay;
        TimeSpan publishTimeout;
        int maxMessageBytes;
        int partitionCount;
        short replicationFactor;
        TimeSpan commitInterval;
        TimeSpan healthInterval;
        KafkaSecurityOptions securitySnapshot;
        KeyValuePair<string, string>[] clientPropsSnapshot;
        TimeSpan? producerLinger;
        int? producerBatchSizeBytes;
        KafkaCompression producerCompression;
        int partitionQueueCapacity;

        lock (_gate)
        {
            if (_state != TransportState.Created)
            {
                throw new InvalidOperationException("Kafka transport has already been started or stopped.");
            }

            _state = TransportState.Starting;
            _transportName = transportName;
            bootstrapServers = _bootstrapServers ?? string.Empty;
            clientId = _clientId;
            prefix = _consumerGroupPrefix;
            connectMode = _startupConnectMode;
            retryDelay = _initialConnectRetryDelay;
            publishTimeout = _publishTimeout;
            maxMessageBytes = _maxMessageBytes;
            partitionCount = _defaultPartitionCount;
            replicationFactor = _replicationFactor;
            commitInterval = _commitInterval;
            healthInterval = _healthInterval;
            securitySnapshot = CloneSecurityOptions(_securityOptions);
            clientPropsSnapshot = _clientProperties.SnapshotLocked();
            producerLinger = _producerLinger;
            producerBatchSizeBytes = _producerBatchSizeBytes;
            producerCompression = _producerCompression;
            partitionQueueCapacity = _partitionQueueCapacity;
        }

        var propsDict = clientPropsSnapshot.ToDictionary(static kvp => kvp.Key, static kvp => kvp.Value, StringComparer.Ordinal);
        bool debugEnabled;
        string? saslPassword = null;
        string? sslKeyPassword = null;

        try
        {
            (saslPassword, sslKeyPassword) = KafkaValidation.ValidateAndResolveSecrets(
                string.IsNullOrEmpty(bootstrapServers) ? null : bootstrapServers,
                clientId,
                prefix,
                connectMode,
                retryDelay,
                publishTimeout,
                maxMessageBytes,
                partitionCount,
                replicationFactor,
                commitInterval,
                healthInterval,
                securitySnapshot,
                propsDict,
                out debugEnabled,
                producerLinger,
                producerBatchSizeBytes,
                producerCompression,
                partitionQueueCapacity);

            var adminCfg = BuildAdminConfig(bootstrapServers, clientId, securitySnapshot, propsDict, saslPassword, sslKeyPassword);
            var producerCfg = BuildProducerConfig(
                bootstrapServers,
                clientId,
                publishTimeout,
                maxMessageBytes,
                securitySnapshot,
                propsDict,
                saslPassword,
                sslKeyPassword,
                producerLinger,
                producerBatchSizeBytes,
                producerCompression);
            var consumerTemplate = BuildConsumerConfigTemplate(bootstrapServers, clientId, commitInterval, securitySnapshot, propsDict, saslPassword, sslKeyPassword);

            saslPassword = null;
            sslKeyPassword = null;

            if (debugEnabled)
            {
                KafkaTransportLog.DebugLoggingEnabled(_logger, transportName);
            }

            if (prefix is null)
            {
                KafkaTransportLog.ConsumerGroupPrefixNull(_logger, transportName);
            }

            var loopCts = new CancellationTokenSource();
            var admin = PortFactory.CreateAdmin(
                adminCfg,
                err => RecordClientError("admin", err),
                HandleClientLog);

            lock (_gate)
            {
                _adminConfig = adminCfg;
                _producerConfig = producerCfg;
                _consumerConfigTemplate = consumerTemplate;
                _adminPort = admin;
                _backgroundLoopsCts = loopCts;
            }

            if (connectMode == KafkaStartupConnectMode.Block)
            {
                using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, loopCts.Token);
                await WaitForInitialMetadataAsync(admin, retryDelay, linkedCts.Token).ConfigureAwait(false);

                var producer = CreateTrackedProducer(producerCfg);

                lock (_gate)
                {
                    if (_state != TransportState.Starting)
                    {
                        DisposePortSafe(producer);
                        throw new OperationCanceledException(cancellationToken);
                    }

                    _producerPort = producer;
                    _state = TransportState.Started;
                }

                Volatile.Write(ref _metadataReady, true);
                RecordHealthyTraffic();
                KafkaTransportLog.Connected(_logger, transportName);
            }
            else
            {
                var producer = CreateTrackedProducer(producerCfg);

                lock (_gate)
                {
                    _producerPort = producer;
                    _state = TransportState.Started;
                    _connectTask = ConnectBackgroundLoopAsync(admin, retryDelay, loopCts.Token);
                }
            }

            lock (_gate)
            {
                if (_state == TransportState.Started)
                {
                    _healthTask = HealthProbeLoopAsync(loopCts.Token);
                }
            }
        }
        catch
        {
            saslPassword = null;
            sslKeyPassword = null;
            CleanupFailedStart();
            throw;
        }
    }

    /// <inheritdoc />
    public Task Stop(CancellationToken cancellationToken = default)
    {
        Task? existingStop;
        lock (_gate)
        {
            if (_state is TransportState.Stopped or TransportState.Disposed)
            {
                return Task.CompletedTask;
            }

            if (_state == TransportState.Created)
            {
                _state = TransportState.Stopped;
                return Task.CompletedTask;
            }

            if (_stopTask is not null)
            {
                existingStop = _stopTask;
            }
            else
            {
                _state = TransportState.Stopping;
                _stopTask = StopCoreAsync(cancellationToken);
                existingStop = _stopTask;
            }
        }

        return existingStop;
    }

    /// <inheritdoc />
    public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        ArgumentNullException.ThrowIfNull(handler);

        lock (_gate)
        {
            EnsureOperationalLocked();
            if (!_provisionedEndpoints.ContainsKey(endpoint.Name))
            {
                throw new InvalidOperationException($"Endpoint '{endpoint.Name}' must be provisioned before creating a consumer.");
            }

            var consumer = new KafkaTransportConsumer(this, endpoint, handler, _logger);
            _consumers.Add(consumer);
            return consumer;
        }
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        bool needsStop;
        KafkaTransportConsumer[] consumersToAbort;
        lock (_gate)
        {
            if (_state == TransportState.Disposed)
            {
                return;
            }

            needsStop = _state is TransportState.Starting or TransportState.Started or TransportState.Stopping;
            consumersToAbort = [.. _consumers];
        }

        if (needsStop)
        {
            // Dispose (unlike Stop) aborts in-flight handlers: their token is cancelled first, then the stop below waits for
            // their async cleanup to finish (Pha 3 §8.3). Abandoned records keep their offset uncommitted (at-least-once).
            foreach (var consumer in consumersToAbort)
            {
                consumer.AbortInFlight();
            }

            try
            {
                await Stop(CancellationToken.None).ConfigureAwait(false);
            }
            catch
            {
                // Best-effort cleanup during DisposeAsync.
            }
        }

        CancellationTokenSource? loopCts;
        SemaphoreSlim[] semaphores;
        lock (_gate)
        {
            _state = TransportState.Disposed;
            loopCts = _backgroundLoopsCts;
            _backgroundLoopsCts = null;
            semaphores = [.. _adminLocks.Values];
            _adminLocks.Clear();
            _consumers.Clear();
        }

        DisposeSafe(loopCts);
        foreach (var sem in semaphores)
        {
            DisposeSafe(sem);
        }
    }

    /// <inheritdoc />
    public TransportHealth GetHealth()
    {
        TransportState state;
        KafkaTransportConsumer[] consumersSnapshot;
        TimeSpan healthInterval;

        lock (_gate)
        {
            state = _state;
            consumersSnapshot = [.. _consumers];
            healthInterval = _healthInterval;
        }

        if (state is TransportState.Created or TransportState.Stopping or TransportState.Stopped or TransportState.Disposed)
        {
            return new TransportHealth(TransportHealthStatus.Unhealthy, state == TransportState.Created ? "not-started" : "stopped");
        }

        for (var i = 0; i < consumersSnapshot.Length; i++)
        {
            if (consumersSnapshot[i].HasBlockedPartitions)
            {
                return new TransportHealth(TransportHealthStatus.Unhealthy, "dead-letter-blocked");
            }
        }

        if (Volatile.Read(ref _fatalErrorActive))
        {
            return new TransportHealth(TransportHealthStatus.Unhealthy, "broker-fatal-error");
        }

        for (var i = 0; i < consumersSnapshot.Length; i++)
        {
            if (consumersSnapshot[i].IsFatalFaulted)
            {
                return new TransportHealth(TransportHealthStatus.Unhealthy, "consumer-fatal-error");
            }
        }

        if (!Volatile.Read(ref _metadataReady))
        {
            return new TransportHealth(TransportHealthStatus.Degraded, "connecting");
        }

        if (Volatile.Read(ref _nonFatalErrorActive))
        {
            return new TransportHealth(TransportHealthStatus.Degraded, "broker-degraded");
        }

        var lastTicks = Volatile.Read(ref _lastMetadataSuccessUtcTicks);
        if (lastTicks > 0)
        {
            var elapsed = TimeProvider.GetUtcNow().UtcTicks - lastTicks;
            if (elapsed > healthInterval.Ticks * 2)
            {
                return new TransportHealth(TransportHealthStatus.Degraded, "metadata-stale");
            }
        }

        return new TransportHealth(TransportHealthStatus.Healthy, "healthy");
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<DeadLetterMessageInfo>> Inspect(
        string endpointName,
        int maxMessages,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        if (maxMessages is < 1 or > 10_000)
        {
            throw new ArgumentOutOfRangeException(nameof(maxMessages), "maxMessages must be between 1 and 10000.");
        }

        cancellationToken.ThrowIfCancellationRequested();
        EnsureProvisionedAndReadyForAdmin(endpointName, out var admin, out var consumerCfgTemplate, out var prefix, out _);

        var gate = _adminLocks.GetOrAdd(endpointName, static _ => new SemaphoreSlim(1, 1));
        await gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            EnsureProvisionedAndReadyForAdmin(endpointName, out admin, out consumerCfgTemplate, out prefix, out _);

            var dlqTopic = KafkaValidation.FormatDeadLetterTopicName(endpointName);
            var descriptions = await DescribeTopicsSafeAsync(admin, [dlqTopic], MetadataRequestTimeout, cancellationToken).ConfigureAwait(false);
            if (!descriptions.TryGetValue(dlqTopic, out var dlqDesc)
                || dlqDesc.Error.Code == ErrorCode.UnknownTopicOrPart
                || dlqDesc.Partitions.Count == 0)
            {
                return [];
            }

            var inspectGroupId = string.Create(CultureInfo.InvariantCulture, $"{prefix ?? string.Empty}aster.dlq-inspect.{Guid.NewGuid():N}");
            var inspectConfig = CloneConsumerConfig(consumerCfgTemplate, inspectGroupId);
            inspectConfig.EnableAutoCommit = false;
            inspectConfig.EnableAutoOffsetStore = false;
            inspectConfig.AutoOffsetReset = AutoOffsetReset.Earliest;
            inspectConfig.IsolationLevel = IsolationLevel.ReadCommitted;
            inspectConfig.EnablePartitionEof = true;

            using var consumer = PortFactory.CreateConsumer(
                inspectConfig,
                err => RecordClientError("dlq-inspect", err),
                HandleClientLog,
                assignedHandler: null,
                revokedHandler: null,
                lostHandler: null,
                offsetsCommittedHandler: null);

            var partitionIds = dlqDesc.Partitions.Select(static p => p.Partition).OrderBy(static id => id).ToArray();
            var targets = new List<(TopicPartition Partition, long Low, long High)>();

            await Task.Run(() =>
            {
                foreach (var pid in partitionIds)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var tp = new TopicPartition(dlqTopic, pid);
                    var wm = consumer.QueryWatermarkOffsets(tp, MetadataRequestTimeout);
                    if (wm.High.Value > wm.Low.Value)
                    {
                        targets.Add((tp, wm.Low.Value, wm.High.Value));
                    }
                }
            }, cancellationToken).ConfigureAwait(false);

            if (targets.Count == 0)
            {
                return [];
            }

            var results = new List<DeadLetterMessageInfo>(Math.Min(maxMessages, 128));
            await Task.Run(() =>
            {
                consumer.Assign(targets.Select(static t => new TopicPartitionOffset(t.Partition, new Offset(t.Low))));
                var remaining = targets.ToDictionary(static t => t.Partition, static t => t.High);
                var consecutiveNulls = 0;

                while (results.Count < maxMessages && remaining.Count > 0)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var record = consumer.Consume(AdminConsumeTimeout);
                    if (record is null)
                    {
                        if (++consecutiveNulls >= 3)
                        {
                            break;
                        }

                        continue;
                    }

                    consecutiveNulls = 0;
                    if (record.IsPartitionEOF)
                    {
                        remaining.Remove(record.TopicPartition);
                        continue;
                    }

                    if (!remaining.TryGetValue(record.TopicPartition, out var targetHigh))
                    {
                        continue;
                    }

                    if (record.Offset.Value >= targetHigh)
                    {
                        remaining.Remove(record.TopicPartition);
                        continue;
                    }

                    if (record.Message is not null)
                    {
                        results.Add(KafkaEnvelopeMapper.ToDeadLetterMessageInfo(record));
                    }

                    if (record.Offset.Value + 1 >= targetHigh)
                    {
                        remaining.Remove(record.TopicPartition);
                    }
                }
            }, cancellationToken).ConfigureAwait(false);

            return results;
        }
        finally
        {
            gate.Release();
        }
    }

    /// <inheritdoc />
    public async Task<int> Requeue(
        string endpointName,
        int maxMessages,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(endpointName);
        if (maxMessages is < 1 or > 10_000)
        {
            throw new ArgumentOutOfRangeException(nameof(maxMessages), "maxMessages must be between 1 and 10000.");
        }

        cancellationToken.ThrowIfCancellationRequested();
        EnsureProvisionedAndReadyForAdmin(endpointName, out var admin, out var consumerCfgTemplate, out var prefix, out _);

        var gate = _adminLocks.GetOrAdd(endpointName, static _ => new SemaphoreSlim(1, 1));
        await gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            EnsureProvisionedAndReadyForAdmin(endpointName, out admin, out consumerCfgTemplate, out prefix, out _);

            var dlqTopic = KafkaValidation.FormatDeadLetterTopicName(endpointName);
            var descriptions = await DescribeTopicsSafeAsync(admin, [dlqTopic], MetadataRequestTimeout, cancellationToken).ConfigureAwait(false);
            if (!descriptions.TryGetValue(dlqTopic, out var dlqDesc)
                || dlqDesc.Error.Code == ErrorCode.UnknownTopicOrPart
                || dlqDesc.Partitions.Count == 0)
            {
                return 0;
            }

            var adminGroupId = KafkaValidation.FormatDeadLetterAdminGroupId(prefix, endpointName);
            var adminConsumerConfig = CloneConsumerConfig(consumerCfgTemplate, adminGroupId);
            adminConsumerConfig.EnableAutoCommit = false;
            adminConsumerConfig.EnableAutoOffsetStore = false;
            adminConsumerConfig.AutoOffsetReset = AutoOffsetReset.Earliest;
            adminConsumerConfig.IsolationLevel = IsolationLevel.ReadCommitted;
            adminConsumerConfig.EnablePartitionEof = true;

            using var consumer = PortFactory.CreateConsumer(
                adminConsumerConfig,
                err => RecordClientError("dlq-requeue", err),
                HandleClientLog,
                assignedHandler: null,
                revokedHandler: null,
                lostHandler: null,
                offsetsCommittedHandler: null);

            var partitionIds = dlqDesc.Partitions.Select(static p => p.Partition).OrderBy(static id => id).ToArray();
            var targetHighs = new Dictionary<TopicPartition, long>();

            await Task.Run(() =>
            {
                foreach (var pid in partitionIds)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var tp = new TopicPartition(dlqTopic, pid);
                    var wm = consumer.QueryWatermarkOffsets(tp, MetadataRequestTimeout);
                    if (wm.High.Value > wm.Low.Value)
                    {
                        targetHighs[tp] = wm.High.Value;
                    }
                }
            }, cancellationToken).ConfigureAwait(false);

            if (targetHighs.Count == 0)
            {
                return 0;
            }

            var remaining = new HashSet<TopicPartition>(targetHighs.Keys);
            consumer.Assign(remaining);

            var nextCommitOffsets = new Dictionary<TopicPartition, long>();
            var requeued = 0;
            var consecutiveNulls = 0;

            try
            {
                while (requeued < maxMessages && remaining.Count > 0)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var record = await Task.Run(() => consumer.Consume(AdminConsumeTimeout), cancellationToken).ConfigureAwait(false);
                    if (record is null)
                    {
                        if (++consecutiveNulls >= 3)
                        {
                            break;
                        }

                        continue;
                    }

                    consecutiveNulls = 0;
                    if (record.IsPartitionEOF)
                    {
                        remaining.Remove(record.TopicPartition);
                        continue;
                    }

                    if (!targetHighs.TryGetValue(record.TopicPartition, out var targetHigh))
                    {
                        continue;
                    }

                    if (record.Offset.Value >= targetHigh)
                    {
                        remaining.Remove(record.TopicPartition);
                        continue;
                    }

                    if (record.Message is null)
                    {
                        continue;
                    }

                    if (KafkaEnvelopeMapper.IsDeadLetterBodyDropped(record))
                    {
                        if (record.Offset.Value + 1 >= targetHigh)
                        {
                            remaining.Remove(record.TopicPartition);
                        }

                        continue;
                    }

                    var requeueMessage = KafkaEnvelopeMapper.CreateRequeueMessage(record);
                    var producer = GetProducerPort();
                    using var produceTimeoutCts = new CancellationTokenSource(_publishTimeout, TimeProvider);
                    using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, produceTimeoutCts.Token);

                    DeliveryResult<byte[]?, byte[]> deliveryResult;
                    try
                    {
                        deliveryResult = await producer.ProduceAsync(endpointName, requeueMessage, linkedCts.Token).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested && produceTimeoutCts.IsCancellationRequested)
                    {
                        throw new TransportUnavailableException("Timed out producing requeued message to Kafka endpoint.");
                    }
                    catch (ProduceException<byte[]?, byte[]> pe)
                    {
                        throw KafkaErrorMapper.ToException(pe.Error);
                    }
                    catch (KafkaException ke)
                    {
                        throw KafkaErrorMapper.ToException(ke.Error);
                    }

                    if (deliveryResult.Status != PersistenceStatus.Persisted)
                    {
                        throw new MessagingException("Kafka requeue delivery was not persisted by all replicas.");
                    }

                    requeued++;
                    nextCommitOffsets[record.TopicPartition] = record.Offset.Value + 1;

                    if (record.Offset.Value + 1 >= targetHigh)
                    {
                        remaining.Remove(record.TopicPartition);
                    }
                }
            }
            catch
            {
                CommitOffsetsBestEffort(consumer, nextCommitOffsets);
                ClosePortSafe(consumer);
                throw;
            }

            if (nextCommitOffsets.Count > 0)
            {
                try
                {
                    var commitList = nextCommitOffsets.Select(static kvp => new TopicPartitionOffset(kvp.Key, new Offset(kvp.Value))).ToArray();
                    await Task.Run(() => consumer.Commit(commitList), cancellationToken).ConfigureAwait(false);
                }
                catch (KafkaException ke)
                {
                    ClosePortSafe(consumer);
                    throw KafkaErrorMapper.ToException(ke.Error);
                }
            }

            ClosePortSafe(consumer);
            return requeued;
        }
        finally
        {
            gate.Release();
        }
    }

    internal ConsumerConfig BuildEndpointConsumerConfig(string groupId)
    {
        ConsumerConfig template;
        lock (_gate)
        {
            template = _consumerConfigTemplate ?? throw new InvalidOperationException("Kafka transport has not been started.");
        }

        return CloneConsumerConfig(template, groupId);
    }

    internal IKafkaProducerPort GetProducerPort()
    {
        lock (_gate)
        {
            return _producerPort ?? throw new InvalidOperationException("Kafka transport producer is not initialized.");
        }
    }

    private IKafkaProducerPort? TryGetCurrentProducerPortExcluding(IKafkaProducerPort current)
    {
        lock (_gate)
        {
            if (_state != TransportState.Started || _producerPort is null || ReferenceEquals(_producerPort, current))
            {
                return null;
            }

            return _producerPort;
        }
    }

    private TrackedProducerPort CreateTrackedProducer(ProducerConfig producerCfg) =>
        new(this, PortFactory.CreateProducer(
            producerCfg,
            err => RecordClientError("producer", err),
            HandleClientLog));

    internal IKafkaAdminPort GetAdminPort()
    {
        lock (_gate)
        {
            return _adminPort ?? throw new InvalidOperationException("Kafka transport admin client is not initialized.");
        }
    }

    internal void HandleClientLog(LogMessage logMessage)
    {
        var formatted = KafkaLogFilter.Format(logMessage);
        if (formatted is null)
        {
            return;
        }

        var (level, message) = formatted.Value;
        KafkaTransportLog.ClientLog(_logger, level, TransportName, message);
    }

    internal void RecordClientError(string component, Error error)
    {
        if (error.IsFatal)
        {
            if (!component.StartsWith("consumer:", StringComparison.Ordinal))
            {
                Volatile.Write(ref _fatalErrorActive, true);
            }

            KafkaTransportLog.ClientFatalError(_logger, TransportName, component, error.Code, error.IsBrokerError);

            if (string.Equals(component, "producer", StringComparison.Ordinal))
            {
                ScheduleProducerRecovery();
            }
        }
        else
        {
            Volatile.Write(ref _nonFatalErrorActive, true);
            KafkaTransportLog.ClientError(_logger, TransportName, component, error.Code, error.IsBrokerError);
        }
    }

    internal void RecordHealthyTraffic()
    {
        Volatile.Write(ref _lastMetadataSuccessUtcTicks, TimeProvider.GetUtcNow().UtcTicks);
        Volatile.Write(ref _nonFatalErrorActive, false);
    }

    private async Task<TransportPublishResult> PublishCoreAsync(MessageEnvelope envelope, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();

        if (!TryEnterInFlightPublish(out var producer, out var admin, out var maxMessageBytes, out var publishTimeout, out var createTopics, out var loopToken))
        {
            throw new InvalidOperationException("Kafka transport is not started or is stopping.");
        }

        try
        {
            if (!IsMetadataReady)
            {
                throw new TransportUnavailableException("Kafka transport has not connected to broker metadata yet.");
            }

            KafkaValidation.ValidateOutgoingEnvelope(envelope, maxMessageBytes, maxMessageBytes - KafkaValidation.HeaderBudgetBytes);
            var topic = KafkaValidation.FormatContractTopicName(envelope.MessageType, envelope.SchemaVersion);
            if (!KafkaValidation.IsValidKafkaTopicName(topic))
            {
                throw new MessagingConfigurationException([$"Contract topic '{topic}' is not a valid Kafka topic name."]);
            }

            if (createTopics && !_knownTopics.ContainsKey(topic))
            {
                await EnsureTopicsReadyAsync(admin, [topic], checkMaxMessageBytes: false, cancellationToken).ConfigureAwait(false);
            }

            var kafkaMessage = KafkaEnvelopeMapper.ToKafkaMessage(envelope);
            var result = await ProduceWithMissingTopicRetryAsync(producer, admin, topic, kafkaMessage, createTopics, publishTimeout, cancellationToken, loopToken).ConfigureAwait(false);

            KafkaActivityEnricher.EnrichCurrentProducerSpan(result.Partition.Value);
            var confirmed = result.Status == PersistenceStatus.Persisted;
            return new TransportPublishResult(
                Confirmed: confirmed,
                Routed: true,
                Reason: confirmed ? null : "Kafka delivery was not persisted by all replicas.");
        }
        finally
        {
            ExitInFlightPublish();
        }
    }

    private async Task<TransportPublishResult> SendCoreAsync(MessageEnvelope envelope, string destination, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(destination);
        cancellationToken.ThrowIfCancellationRequested();

        if (!TryEnterInFlightPublish(out var producer, out var admin, out var maxMessageBytes, out var publishTimeout, out _, out var loopToken))
        {
            throw new InvalidOperationException("Kafka transport is not started or is stopping.");
        }

        try
        {
            if (!IsMetadataReady)
            {
                throw new TransportUnavailableException("Kafka transport has not connected to broker metadata yet.");
            }

            KafkaValidation.ValidateOutgoingEnvelope(envelope, maxMessageBytes, maxMessageBytes - KafkaValidation.HeaderBudgetBytes);
            if (!KafkaValidation.IsValidKafkaTopicName(destination))
            {
                throw new ArgumentException($"Destination '{destination}' is not a valid Kafka topic name.", nameof(destination));
            }

            var exists = await CheckDestinationExistsAsync(admin, destination, cancellationToken, loopToken).ConfigureAwait(false);
            if (!exists)
            {
                return new TransportPublishResult(Confirmed: false, Routed: false, Reason: "Destination topic not found.");
            }

            var kafkaMessage = KafkaEnvelopeMapper.ToKafkaMessage(envelope);
            using var timeoutCts = new CancellationTokenSource(publishTimeout, TimeProvider);
            using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCts.Token, loopToken);

            DeliveryResult<byte[]?, byte[]> result;
            try
            {
                result = await producer.ProduceAsync(destination, kafkaMessage, linkedCts.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested && timeoutCts.IsCancellationRequested)
            {
                throw new TransportUnavailableException("Kafka send timed out.");
            }
            catch (ProduceException<byte[]?, byte[]> pe)
            {
                if (pe.Error.Code == ErrorCode.UnknownTopicOrPart)
                {
                    _positiveSendCache.TryRemove(destination, out _);
                }

                throw KafkaErrorMapper.ToException(pe.Error);
            }
            catch (KafkaException ke)
            {
                throw KafkaErrorMapper.ToException(ke.Error);
            }

            KafkaActivityEnricher.EnrichCurrentProducerSpan(result.Partition.Value);
            var confirmed = result.Status == PersistenceStatus.Persisted;
            return new TransportPublishResult(
                Confirmed: confirmed,
                Routed: true,
                Reason: confirmed ? null : "Kafka delivery was not persisted by all replicas.");
        }
        finally
        {
            ExitInFlightPublish();
        }
    }

    private async Task<IReadOnlyList<TransportBatchResult>> PublishBatchCoreAsync(
        IReadOnlyList<TransportBatchItem> items,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(items);
        if (items.Count is 0 or > TransportBatch.MaxItems)
        {
            throw new ArgumentOutOfRangeException(
                nameof(items),
                items.Count,
                $"PublishBatch accepts between 1 and {TransportBatch.MaxItems} items.");
        }

        cancellationToken.ThrowIfCancellationRequested();

        if (!TryEnterInFlightPublish(out var producer, out var admin, out var maxMessageBytes, out var publishTimeout, out var createTopics, out var loopToken))
        {
            throw new InvalidOperationException("Kafka transport is not started or is stopping.");
        }

        try
        {
            if (!IsMetadataReady)
            {
                throw new TransportUnavailableException("Kafka transport has not connected to broker metadata yet.");
            }

            var count = items.Count;
            var results = new TransportBatchResult?[count];
            var topics = new string?[count];
            var isSend = new bool[count];
            var kafkaMessages = new Message<byte[]?, byte[]>?[count];
            var sendDestinations = new HashSet<string>(StringComparer.Ordinal);
            var publishTopics = new HashSet<string>(StringComparer.Ordinal);
            var maxPayloadBytes = maxMessageBytes - KafkaValidation.HeaderBudgetBytes;

            // Validate every item upfront before producing any message (§4.6, §1.1).
            for (var i = 0; i < count; i++)
            {
                var item = items[i];
                if (item.Envelope is null)
                {
                    results[i] = new TransportBatchResult(new ArgumentNullException(nameof(items), $"Batch item at index {i} has a null envelope."));
                    continue;
                }

                try
                {
                    KafkaValidation.ValidateOutgoingEnvelope(item.Envelope, maxMessageBytes, maxPayloadBytes);
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    results[i] = new TransportBatchResult(ex);
                    continue;
                }

                if (item.Destination is { } destination)
                {
                    isSend[i] = true;
                    if (string.IsNullOrWhiteSpace(destination) || !KafkaValidation.IsValidKafkaTopicName(destination))
                    {
                        results[i] = new TransportBatchResult(
                            new ArgumentException($"Destination '{destination}' is not a valid Kafka topic name.", nameof(items)));
                        continue;
                    }

                    topics[i] = destination;
                    sendDestinations.Add(destination);
                }
                else
                {
                    var topic = KafkaValidation.FormatContractTopicName(item.Envelope.MessageType, item.Envelope.SchemaVersion);
                    if (!KafkaValidation.IsValidKafkaTopicName(topic))
                    {
                        results[i] = new TransportBatchResult(
                            new MessagingConfigurationException([$"Contract topic '{topic}' is not a valid Kafka topic name."]));
                        continue;
                    }

                    topics[i] = topic;
                    if (createTopics && !_knownTopics.ContainsKey(topic))
                    {
                        publishTopics.Add(topic);
                    }
                }

                kafkaMessages[i] = KafkaEnvelopeMapper.ToKafkaMessage(item.Envelope);
            }

            // Check each distinct Send destination once via existing metadata cache (§4.6).
            if (sendDestinations.Count > 0)
            {
                var missingDestinations = new HashSet<string>(StringComparer.Ordinal);
                var destinationErrors = new Dictionary<string, Exception>(StringComparer.Ordinal);

                foreach (var dest in sendDestinations)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    try
                    {
                        var exists = await CheckDestinationExistsAsync(admin, dest, cancellationToken, loopToken).ConfigureAwait(false);
                        if (!exists)
                        {
                            missingDestinations.Add(dest);
                        }
                    }
                    catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                    {
                        throw;
                    }
                    catch (TransportUnavailableException)
                    {
                        throw;
                    }
                    catch (Exception ex)
                    {
                        destinationErrors[dest] = ex;
                    }
                }

                if (missingDestinations.Count > 0 || destinationErrors.Count > 0)
                {
                    for (var i = 0; i < count; i++)
                    {
                        if (results[i] is not null || !isSend[i])
                        {
                            continue;
                        }

                        var dest = topics[i]!;
                        if (destinationErrors.TryGetValue(dest, out var destErr))
                        {
                            results[i] = new TransportBatchResult(destErr);
                        }
                        else if (missingDestinations.Contains(dest))
                        {
                            results[i] = new TransportBatchResult(
                                new TransportPublishResult(Confirmed: false, Routed: false, Reason: "Destination topic not found."));
                        }
                    }
                }
            }

            if (publishTopics.Count > 0)
            {
                var topicErrors = await EnsureBatchPublishTopicsReadyAsync(admin, [.. publishTopics], cancellationToken).ConfigureAwait(false);
                if (topicErrors.Count > 0)
                {
                    for (var i = 0; i < count; i++)
                    {
                        if (results[i] is null && !isSend[i] && topics[i] is { } topic && topicErrors.TryGetValue(topic, out var topicErr))
                        {
                            results[i] = new TransportBatchResult(topicErr);
                        }
                    }
                }
            }

            using var timeoutCts = new CancellationTokenSource(publishTimeout, TimeProvider);
            using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCts.Token, loopToken);
            var produceTasks = new Task<DeliveryResult<byte[]?, byte[]>>?[count];

            for (var i = 0; i < count; i++)
            {
                if (results[i] is not null)
                {
                    continue;
                }

                produceTasks[i] = StartProduceSafeAsync(producer, topics[i]!, kafkaMessages[i]!, linkedCts.Token);
            }

            var callerCancelled = false;
            for (var i = 0; i < count; i++)
            {
                var task = produceTasks[i];
                if (task is null)
                {
                    continue;
                }

                if (callerCancelled)
                {
                    // Observe all remaining pending produce tasks to avoid UnobservedTaskException before rethrowing OCE.
                    try
                    {
                        await task.ConfigureAwait(false);
                    }
                    catch
                    {
                        // Ignored while unwinding caller cancellation.
                    }

                    continue;
                }

                try
                {
                    var deliveryResult = await task.ConfigureAwait(false);
                    var confirmed = deliveryResult.Status == PersistenceStatus.Persisted;
                    results[i] = new TransportBatchResult(new TransportPublishResult(
                        Confirmed: confirmed,
                        Routed: true,
                        Reason: confirmed ? null : "Kafka delivery was not persisted by all replicas."));
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    callerCancelled = true;
                }
                catch (OperationCanceledException) when (timeoutCts.IsCancellationRequested)
                {
                    results[i] = new TransportBatchResult(
                        new TransportUnavailableException(isSend[i] ? "Kafka send timed out." : "Kafka publish timed out."));
                }
                catch (OperationCanceledException) when (loopToken.IsCancellationRequested)
                {
                    results[i] = new TransportBatchResult(
                        new TransportUnavailableException("Kafka transport is stopping or stopped."));
                }
                catch (ProduceException<byte[]?, byte[]> pe)
                {
                    if (isSend[i])
                    {
                        if (pe.Error.Code == ErrorCode.UnknownTopicOrPart)
                        {
                            _positiveSendCache.TryRemove(topics[i]!, out _);
                        }

                        results[i] = new TransportBatchResult(KafkaErrorMapper.ToException(pe.Error));
                    }
                    else if (createTopics && pe.Error.Code == ErrorCode.UnknownTopicOrPart)
                    {
                        _knownTopics.TryRemove(topics[i]!, out _);
                        try
                        {
                            await EnsureTopicsReadyAsync(admin, [topics[i]!], checkMaxMessageBytes: false, cancellationToken).ConfigureAwait(false);
                            var retryResult = await ProduceWithMissingTopicRetryAsync(
                                producer,
                                admin,
                                topics[i]!,
                                kafkaMessages[i]!,
                                createTopics,
                                publishTimeout,
                                cancellationToken,
                                loopToken).ConfigureAwait(false);
                            var retryConfirmed = retryResult.Status == PersistenceStatus.Persisted;
                            results[i] = new TransportBatchResult(new TransportPublishResult(
                                Confirmed: retryConfirmed,
                                Routed: true,
                                Reason: retryConfirmed ? null : "Kafka delivery was not persisted by all replicas."));
                        }
                        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                        {
                            callerCancelled = true;
                        }
                        catch (Exception retryEx)
                        {
                            results[i] = new TransportBatchResult(retryEx);
                        }
                    }
                    else
                    {
                        results[i] = new TransportBatchResult(KafkaErrorMapper.ToException(pe.Error));
                    }
                }
                catch (KafkaException ke)
                {
                    results[i] = new TransportBatchResult(KafkaErrorMapper.ToException(ke.Error));
                }
                catch (Exception ex)
                {
                    results[i] = new TransportBatchResult(ex);
                }
            }

            if (callerCancelled)
            {
                throw new OperationCanceledException(cancellationToken);
            }

            return Array.ConvertAll(results, static r => r!);
        }
        finally
        {
            ExitInFlightPublish();
        }
    }

    private static Task<DeliveryResult<byte[]?, byte[]>> StartProduceSafeAsync(
        IKafkaProducerPort producer,
        string topic,
        Message<byte[]?, byte[]> message,
        CancellationToken cancellationToken)
    {
        try
        {
            return producer.ProduceAsync(topic, message, cancellationToken);
        }
        catch (Exception ex)
        {
            return Task.FromException<DeliveryResult<byte[]?, byte[]>>(ex);
        }
    }

    private async Task<DeliveryResult<byte[]?, byte[]>> ProduceWithMissingTopicRetryAsync(
        IKafkaProducerPort producer,
        IKafkaAdminPort admin,
        string topic,
        Message<byte[]?, byte[]> kafkaMessage,
        bool createTopics,
        TimeSpan publishTimeout,
        CancellationToken cancellationToken,
        CancellationToken loopToken)
    {
        for (var attempt = 0; attempt < 2; attempt++)
        {
            using var timeoutCts = new CancellationTokenSource(publishTimeout, TimeProvider);
            using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCts.Token, loopToken);
            try
            {
                return await producer.ProduceAsync(topic, kafkaMessage, linkedCts.Token).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested && timeoutCts.IsCancellationRequested)
            {
                throw new TransportUnavailableException("Kafka publish timed out.");
            }
            catch (ProduceException<byte[]?, byte[]> pe) when (attempt == 0 && createTopics && pe.Error.Code == ErrorCode.UnknownTopicOrPart)
            {
                _knownTopics.TryRemove(topic, out _);
                await EnsureTopicsReadyAsync(admin, [topic], checkMaxMessageBytes: false, cancellationToken).ConfigureAwait(false);
            }
            catch (ProduceException<byte[]?, byte[]> pe)
            {
                throw KafkaErrorMapper.ToException(pe.Error);
            }
            catch (KafkaException ke)
            {
                throw KafkaErrorMapper.ToException(ke.Error);
            }
        }

        throw new MessagingException("Kafka publish failed unexpectedly.");
    }

    private async Task<bool> CheckDestinationExistsAsync(
        IKafkaAdminPort admin,
        string destination,
        CancellationToken cancellationToken,
        CancellationToken loopToken)
    {
        var now = TimeProvider.GetUtcNow();
        if (_positiveSendCache.TryGetValue(destination, out var posExpiry) && now < posExpiry)
        {
            return true;
        }

        if (_negativeSendCache.TryGetValue(destination, out var negExpiry) && now < negExpiry)
        {
            return false;
        }

        using var timeoutCts = new CancellationTokenSource(SendDescribeTimeout, TimeProvider);
        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCts.Token, loopToken);

        try
        {
            var result = await admin.DescribeTopicsAsync(
                TopicCollection.OfTopicNames([destination]),
                new DescribeTopicsOptions { RequestTimeout = SendDescribeTimeout }).WaitAsync(linkedCts.Token).ConfigureAwait(false);

            var desc = result.TopicDescriptions.FirstOrDefault(d => string.Equals(d.Name, destination, StringComparison.Ordinal));
            if (desc is null || desc.Error.Code == ErrorCode.UnknownTopicOrPart)
            {
                CacheNegativeSend(destination);
                return false;
            }

            if (desc.Error.Code != ErrorCode.NoError)
            {
                throw KafkaErrorMapper.ToException(desc.Error);
            }

            CachePositiveSend(destination);
            RecordHealthyTraffic();
            return true;
        }
        catch (DescribeTopicsException ex)
        {
            var desc = ex.Results?.TopicDescriptions?.FirstOrDefault(d => string.Equals(d.Name, destination, StringComparison.Ordinal));
            if (desc is null || desc.Error.Code == ErrorCode.UnknownTopicOrPart)
            {
                CacheNegativeSend(destination);
                return false;
            }

            throw KafkaErrorMapper.ToException(desc.Error);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested && !loopToken.IsCancellationRequested && timeoutCts.IsCancellationRequested)
        {
            // Timeout must not pollute the negative cache (§R1.5 NIT12).
            throw new TransportUnavailableException("Timed out verifying destination Kafka topic metadata.");
        }
        catch (KafkaException ex)
        {
            throw KafkaErrorMapper.ToException(ex.Error);
        }
    }

    private async Task ProvisionCoreAsync(EndpointDefinition endpoint, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(endpoint);
        cancellationToken.ThrowIfCancellationRequested();

        string? prefix;
        IKafkaAdminPort admin;
        bool metadataReady;
        FrozenSet<string> contractTopics;

        lock (_gate)
        {
            EnsureOperationalLocked();
            prefix = _consumerGroupPrefix;
            KafkaValidation.ValidateEndpointDefinition(endpoint, prefix);

            contractTopics = endpoint.MessageTypes
                .Select(static c => KafkaValidation.FormatContractTopicName(c.Name, c.Version))
                .ToFrozenSet(StringComparer.Ordinal);

            if (_provisionedEndpoints.TryGetValue(endpoint.Name, out var existingContracts))
            {
                if (!existingContracts.SetEquals(contractTopics))
                {
                    throw new InvalidOperationException(
                        $"Endpoint '{endpoint.Name}' was already provisioned on transport '{_transportName}' with a different contract set.");
                }

                if (_appliedProvisions.ContainsKey(endpoint.Name))
                {
                    return;
                }
            }

            _provisionedEndpoints[endpoint.Name] = contractTopics;
            _provisionedDefinitions[endpoint.Name] = endpoint;

            metadataReady = Volatile.Read(ref _metadataReady);
            if (!metadataReady)
            {
                if (!_pendingProvisions.Any(p => string.Equals(p.Name, endpoint.Name, StringComparison.Ordinal)))
                {
                    _pendingProvisions.Add(endpoint);
                }

                return;
            }

            admin = _adminPort!;
        }

        await ApplyEndpointTopicsAsync(admin, endpoint, contractTopics, cancellationToken).ConfigureAwait(false);
        _appliedProvisions[endpoint.Name] = 0;
    }

    private Task ApplyEndpointTopicsAsync(
        IKafkaAdminPort admin,
        EndpointDefinition endpoint,
        FrozenSet<string> contractTopics,
        CancellationToken cancellationToken)
    {
        var topicsNeeded = new List<string>(2 + contractTopics.Count)
        {
            endpoint.Name,
            KafkaValidation.FormatDeadLetterTopicName(endpoint.Name),
        };
        foreach (var ctTopic in contractTopics)
        {
            if (!topicsNeeded.Contains(ctTopic, StringComparer.Ordinal))
            {
                topicsNeeded.Add(ctTopic);
            }
        }

        return EnsureTopicsReadyAsync(admin, topicsNeeded, checkMaxMessageBytes: true, cancellationToken);
    }

    private async Task<Dictionary<string, Exception>> EnsureBatchPublishTopicsReadyAsync(
        IKafkaAdminPort admin,
        List<string> topicNames,
        CancellationToken cancellationToken)
    {
        var topicErrors = new Dictionary<string, Exception>(StringComparer.Ordinal);
        if (topicNames.Count == 0)
        {
            return topicErrors;
        }

        Dictionary<string, TopicDescription> descriptions;
        try
        {
            descriptions = await DescribeTopicsSafeAsync(admin, topicNames, MetadataRequestTimeout, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (TransportUnavailableException)
        {
            throw;
        }
        catch (Exception ex)
        {
            foreach (var topic in topicNames)
            {
                topicErrors[topic] = ex;
            }

            return topicErrors;
        }

        var missing = new List<string>();
        var readyCandidates = new List<string>();

        foreach (var topic in topicNames)
        {
            if (!descriptions.TryGetValue(topic, out var desc) || desc.Error.Code == ErrorCode.UnknownTopicOrPart)
            {
                missing.Add(topic);
            }
            else if (desc.Error.Code != ErrorCode.NoError)
            {
                topicErrors[topic] = KafkaErrorMapper.ToException(desc.Error);
            }
            else
            {
                readyCandidates.Add(topic);
            }
        }

        if (missing.Count > 0)
        {
            if (!_createTopics)
            {
                foreach (var topic in missing)
                {
                    topicErrors[topic] = new MessagingConfigurationException(
                        [$"Required Kafka topic '{topic}' does not exist and CreateTopics is false."]);
                }
            }
            else
            {
                var specs = BuildTopicSpecifications(missing);

                try
                {
                    await admin.CreateTopicsAsync(specs, new CreateTopicsOptions { RequestTimeout = LeaderWaitTimeout })
                        .WaitAsync(cancellationToken)
                        .ConfigureAwait(false);
                    readyCandidates.AddRange(missing);
                }
                catch (CreateTopicsException ex)
                {
                    var handled = new HashSet<string>(StringComparer.Ordinal);
                    if (ex.Results is not null)
                    {
                        foreach (var report in ex.Results)
                        {
                            if (string.IsNullOrEmpty(report.Topic))
                            {
                                continue;
                            }

                            handled.Add(report.Topic);
                            if (report.Error.Code is ErrorCode.NoError or ErrorCode.TopicAlreadyExists)
                            {
                                readyCandidates.Add(report.Topic);
                            }
                            else
                            {
                                topicErrors[report.Topic] = KafkaErrorMapper.ToException(report.Error);
                            }
                        }
                    }

                    foreach (var topic in missing)
                    {
                        if (!handled.Contains(topic))
                        {
                            topicErrors[topic] = KafkaErrorMapper.ToException(ex.Error);
                        }
                    }
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    var mapped = ex is KafkaException ke ? KafkaErrorMapper.ToException(ke.Error) : ex;
                    if (mapped is TransportUnavailableException)
                    {
                        throw mapped;
                    }

                    foreach (var topic in missing)
                    {
                        topicErrors[topic] = mapped;
                    }
                }
            }
        }

        if (readyCandidates.Count > 0)
        {
            var pending = new List<string>(readyCandidates);
            var deadline = TimeProvider.GetUtcNow() + LeaderWaitTimeout;
            var anyTopicReady = false;

            while (pending.Count > 0)
            {
                cancellationToken.ThrowIfCancellationRequested();

                Dictionary<string, TopicDescription> leaderDescriptions;
                try
                {
                    leaderDescriptions = await DescribeTopicsSafeAsync(admin, pending, MetadataRequestTimeout, cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    throw;
                }
                catch (TransportUnavailableException)
                {
                    throw;
                }
                catch (Exception ex)
                {
                    foreach (var topic in pending)
                    {
                        topicErrors[topic] = ex;
                    }

                    pending.Clear();
                    break;
                }

                for (var i = pending.Count - 1; i >= 0; i--)
                {
                    var topic = pending[i];
                    if (!leaderDescriptions.TryGetValue(topic, out var desc))
                    {
                        continue;
                    }

                    if (desc.Error.Code == ErrorCode.NoError)
                    {
                        if (desc.Partitions.Count > 0 && desc.Partitions.All(static p => p.Leader is not null && p.Leader.Id >= 0))
                        {
                            _knownTopics[topic] = 0;
                            CachePositiveSend(topic);
                            anyTopicReady = true;
                            pending.RemoveAt(i);
                        }
                    }
                    else if (desc.Error.Code is not (ErrorCode.UnknownTopicOrPart or ErrorCode.LeaderNotAvailable))
                    {
                        topicErrors[topic] = KafkaErrorMapper.ToException(desc.Error);
                        pending.RemoveAt(i);
                    }
                }

                if (pending.Count == 0)
                {
                    break;
                }

                if (TimeProvider.GetUtcNow() >= deadline)
                {
                    foreach (var topic in pending)
                    {
                        topicErrors[topic] = new TransportUnavailableException("Timed out waiting for Kafka partition leaders to become ready.");
                    }

                    break;
                }

                await Task.Delay(LeaderPollInterval, TimeProvider, cancellationToken).ConfigureAwait(false);
            }

            if (anyTopicReady)
            {
                RecordHealthyTraffic();
            }
        }

        return topicErrors;
    }

    private TopicSpecification[] BuildTopicSpecifications(List<string> topics) =>
        topics.Select(topic => new TopicSpecification
        {
            Name = topic,
            NumPartitions = _defaultPartitionCount,
            ReplicationFactor = _replicationFactor,
            Configs = new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["max.message.bytes"] = _maxMessageBytes.ToString(CultureInfo.InvariantCulture),
            },
        }).ToArray();

    private async Task EnsureTopicsReadyAsync(
        IKafkaAdminPort admin,
        List<string> topicNames,
        bool checkMaxMessageBytes,
        CancellationToken cancellationToken)
    {
        if (topicNames.Count == 0)
        {
            return;
        }

        var descriptions = await DescribeTopicsSafeAsync(admin, topicNames, MetadataRequestTimeout, cancellationToken).ConfigureAwait(false);
        var missing = new List<string>();
        var existing = new List<string>();

        foreach (var topic in topicNames)
        {
            if (!descriptions.TryGetValue(topic, out var desc) || desc.Error.Code == ErrorCode.UnknownTopicOrPart)
            {
                missing.Add(topic);
            }
            else if (desc.Error.Code != ErrorCode.NoError)
            {
                throw KafkaErrorMapper.ToException(desc.Error);
            }
            else
            {
                existing.Add(topic);
            }
        }

        if (missing.Count > 0)
        {
            if (!_createTopics)
            {
                throw new MessagingConfigurationException(
                    [$"Required Kafka topic '{missing[0]}' does not exist and CreateTopics is false."]);
            }

            var specs = BuildTopicSpecifications(missing);

            try
            {
                await admin.CreateTopicsAsync(specs, new CreateTopicsOptions { RequestTimeout = LeaderWaitTimeout })
                    .WaitAsync(cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (CreateTopicsException ex)
            {
                foreach (var report in ex.Results)
                {
                    if (report.Error.Code is not (ErrorCode.NoError or ErrorCode.TopicAlreadyExists))
                    {
                        throw KafkaErrorMapper.ToException(report.Error);
                    }
                }
            }
            catch (KafkaException ex)
            {
                throw KafkaErrorMapper.ToException(ex.Error);
            }
        }

        await WaitForPartitionLeadersAsync(admin, topicNames, cancellationToken).ConfigureAwait(false);

        foreach (var topic in topicNames)
        {
            _knownTopics[topic] = 0;
            CachePositiveSend(topic);
        }

        if (checkMaxMessageBytes && existing.Count > 0)
        {
            await WarnIfMaxMessageBytesSmallerAsync(admin, existing, cancellationToken).ConfigureAwait(false);
        }

        RecordHealthyTraffic();
    }

    private async Task WaitForPartitionLeadersAsync(
        IKafkaAdminPort admin,
        List<string> topicNames,
        CancellationToken cancellationToken)
    {
        var deadline = TimeProvider.GetUtcNow() + LeaderWaitTimeout;

        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var descriptions = await DescribeTopicsSafeAsync(admin, topicNames, MetadataRequestTimeout, cancellationToken).ConfigureAwait(false);

            var allReady = true;
            foreach (var topic in topicNames)
            {
                if (!descriptions.TryGetValue(topic, out var desc)
                    || desc.Error.Code != ErrorCode.NoError
                    || desc.Partitions.Count == 0
                    || desc.Partitions.Any(static p => p.Leader is null || p.Leader.Id < 0))
                {
                    allReady = false;
                    break;
                }
            }

            if (allReady)
            {
                return;
            }

            if (TimeProvider.GetUtcNow() >= deadline)
            {
                throw new TransportUnavailableException("Timed out waiting for Kafka partition leaders to become ready.");
            }

            await Task.Delay(LeaderPollInterval, TimeProvider, cancellationToken).ConfigureAwait(false);
        }
    }

    private async Task WarnIfMaxMessageBytesSmallerAsync(
        IKafkaAdminPort admin,
        List<string> existingTopics,
        CancellationToken cancellationToken)
    {
        try
        {
            var resources = existingTopics.Select(static name => new ConfigResource { Type = ResourceType.Topic, Name = name });
            var results = await admin.DescribeConfigsAsync(resources, new DescribeConfigsOptions { RequestTimeout = MetadataRequestTimeout })
                .WaitAsync(cancellationToken)
                .ConfigureAwait(false);

            foreach (var res in results)
            {
                if (res.Entries is not null
                    && res.Entries.TryGetValue("max.message.bytes", out var entry)
                    && long.TryParse(entry.Value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var actualBytes)
                    && actualBytes < _maxMessageBytes)
                {
                    KafkaTransportLog.TopicMaxMessageBytesSmaller(_logger, TransportName, res.ConfigResource.Name, actualBytes, _maxMessageBytes);
                }
            }
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch
        {
            // DescribeConfigs may be denied under strict ACLs; best-effort warning only (§3.3).
        }
    }

    private async Task<Dictionary<string, TopicDescription>> DescribeTopicsSafeAsync(
        IKafkaAdminPort admin,
        IReadOnlyList<string> topicNames,
        TimeSpan timeout,
        CancellationToken cancellationToken)
    {
        using var timeoutCts = new CancellationTokenSource(timeout, TimeProvider);
        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCts.Token);

        try
        {
            var res = await admin.DescribeTopicsAsync(
                TopicCollection.OfTopicNames(topicNames),
                new DescribeTopicsOptions { RequestTimeout = timeout }).WaitAsync(linkedCts.Token).ConfigureAwait(false);

            var map = new Dictionary<string, TopicDescription>(StringComparer.Ordinal);
            foreach (var d in res.TopicDescriptions)
            {
                map[d.Name] = d;
            }

            return map;
        }
        catch (DescribeTopicsException ex)
        {
            var map = new Dictionary<string, TopicDescription>(StringComparer.Ordinal);
            if (ex.Results?.TopicDescriptions is not null)
            {
                foreach (var d in ex.Results.TopicDescriptions)
                {
                    map[d.Name] = d;
                }

                return map;
            }

            throw KafkaErrorMapper.ToException(ex.Error);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested && timeoutCts.IsCancellationRequested)
        {
            throw new TransportUnavailableException("Kafka DescribeTopics request timed out.");
        }
        catch (KafkaException ex)
        {
            throw KafkaErrorMapper.ToException(ex.Error);
        }
    }

    private async Task WaitForInitialMetadataAsync(IKafkaAdminPort admin, TimeSpan initialDelay, CancellationToken cancellationToken)
    {
        var delay = initialDelay;
        var attempt = 0;

        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();
            attempt++;
            TestHooks?.OnConnectAttempt?.Invoke(attempt);

            try
            {
                var metadata = await Task.Run(() => admin.GetMetadata(MetadataRequestTimeout), CancellationToken.None)
                    .WaitAsync(cancellationToken)
                    .ConfigureAwait(false);

                if (metadata.Brokers is { Count: > 0 })
                {
                    return;
                }

                var noBrokersErr = new Error(ErrorCode.Local_AllBrokersDown, "No Kafka brokers reported in metadata.");
                KafkaTransportLog.ConnectAttemptFailed(_logger, TransportName, attempt, noBrokersErr.Code, delay.TotalMilliseconds);
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            catch (Exception ex)
            {
                var err = KafkaErrorMapper.ExtractError(ex);
                KafkaTransportLog.ConnectAttemptFailed(_logger, TransportName, attempt, err.Code, delay.TotalMilliseconds);
            }

            await Task.Delay(delay, TimeProvider, cancellationToken).ConfigureAwait(false);
            delay = NextBackoff(delay, MaxRetryBackoff);
        }
    }

    private async Task ConnectBackgroundLoopAsync(IKafkaAdminPort admin, TimeSpan initialDelay, CancellationToken cancellationToken)
    {
        try
        {
            await WaitForInitialMetadataAsync(admin, initialDelay, cancellationToken).ConfigureAwait(false);

            EndpointDefinition[] pending;
            KafkaTransportConsumer[] consumers;
            lock (_gate)
            {
                if (_state != TransportState.Started)
                {
                    return;
                }

                pending = [.. _pendingProvisions];
                consumers = [.. _consumers];
            }

            foreach (var ep in pending)
            {
                var contractTopics = _provisionedEndpoints[ep.Name];
                await ApplyEndpointTopicsAsync(admin, ep, contractTopics, cancellationToken).ConfigureAwait(false);
                _appliedProvisions[ep.Name] = 0;
            }

            lock (_gate)
            {
                _pendingProvisions.Clear();
            }

            Volatile.Write(ref _metadataReady, true);
            RecordHealthyTraffic();
            KafkaTransportLog.Connected(_logger, TransportName);

            for (var i = 0; i < consumers.Length; i++)
            {
                consumers[i].OnBrokerConnected();
            }
        }
        catch (OperationCanceledException)
        {
            // Transport stopping.
        }
        catch (Exception ex)
        {
            var err = KafkaErrorMapper.ExtractError(ex);
            Volatile.Write(ref _fatalErrorActive, true);
            KafkaTransportLog.ClientFatalError(_logger, TransportName, "connect-background", err.Code, err.IsBrokerError);
        }
    }

    private async Task HealthProbeLoopAsync(CancellationToken cancellationToken)
    {
        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                TimeSpan interval;
                IKafkaAdminPort? admin;
                lock (_gate)
                {
                    if (_state != TransportState.Started || _adminPort is null)
                    {
                        return;
                    }

                    interval = _healthInterval;
                    admin = _adminPort;
                }

                await Task.Delay(interval, TimeProvider, cancellationToken).ConfigureAwait(false);
                if (!Volatile.Read(ref _metadataReady))
                {
                    continue;
                }

                try
                {
                    var metadata = await Task.Run(() => admin.GetMetadata(MetadataRequestTimeout), CancellationToken.None)
                        .WaitAsync(cancellationToken)
                        .ConfigureAwait(false);

                    if (metadata.Brokers is { Count: > 0 })
                    {
                        RecordHealthyTraffic();
                    }
                    else
                    {
                        Volatile.Write(ref _nonFatalErrorActive, true);
                        KafkaTransportLog.HealthMetadataCheckFailed(_logger, TransportName, ErrorCode.Local_AllBrokersDown);
                    }
                }
                catch (OperationCanceledException)
                {
                    return;
                }
                catch (Exception ex)
                {
                    var err = KafkaErrorMapper.ExtractError(ex);
                    Volatile.Write(ref _nonFatalErrorActive, true);
                    KafkaTransportLog.HealthMetadataCheckFailed(_logger, TransportName, err.Code);
                }
            }
        }
        catch (OperationCanceledException)
        {
            // Shutdown.
        }
    }

    private void ScheduleProducerRecovery()
    {
        if (Interlocked.CompareExchange(ref _producerRecoveryScheduled, 1, 0) != 0)
        {
            return;
        }

        CancellationToken token;
        lock (_gate)
        {
            if (_state != TransportState.Started || _backgroundLoopsCts is null)
            {
                Volatile.Write(ref _producerRecoveryScheduled, 0);
                return;
            }

            token = _backgroundLoopsCts.Token;
            _producerRecoveryTask = RecoverProducerLoopAsync(token);
        }
    }

    private async Task RecoverProducerLoopAsync(CancellationToken cancellationToken)
    {
        var backoff = InitialRecoveryBackoff;
        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                await Task.Delay(backoff, TimeProvider, cancellationToken).ConfigureAwait(false);

                ProducerConfig? cfg;
                lock (_gate)
                {
                    if (_state != TransportState.Started || _producerConfig is null)
                    {
                        return;
                    }

                    cfg = _producerConfig;
                }

                IKafkaProducerPort? oldProducer = null;
                try
                {
                    var newProducer = CreateTrackedProducer(cfg);

                    lock (_gate)
                    {
                        if (_state != TransportState.Started)
                        {
                            DisposePortSafe(newProducer);
                            return;
                        }

                        oldProducer = _producerPort;
                        _producerPort = newProducer;
                    }

                    if (oldProducer is TrackedProducerPort trackedOld)
                    {
                        await trackedOld.DrainAsync(LeaderWaitTimeout, TimeProvider, cancellationToken).ConfigureAwait(false);
                    }

                    try
                    {
                        oldProducer?.Flush(TimeSpan.FromSeconds(2));
                    }
                    catch
                    {
                        // Ignore flush error on faulted producer.
                    }

                    DisposePortSafe(oldProducer);
                    oldProducer = null;
                    Volatile.Write(ref _fatalErrorActive, false);
                    RecordHealthyTraffic();
                    KafkaTransportLog.ProducerRecovered(_logger, TransportName);
                    return;
                }
                catch (OperationCanceledException)
                {
                    DisposePortSafe(oldProducer);
                    return;
                }
                catch
                {
                    DisposePortSafe(oldProducer);
                    backoff = NextBackoff(backoff, MaxRetryBackoff);
                }
            }
        }
        finally
        {
            Volatile.Write(ref _producerRecoveryScheduled, 0);
        }
    }

    private async Task StopCoreAsync(CancellationToken cancellationToken)
    {
        CancellationTokenSource? loopCts;
        Task? connectTask;
        Task? healthTask;
        Task? recoveryTask;
        KafkaTransportConsumer[] consumers;

        lock (_gate)
        {
            loopCts = _backgroundLoopsCts;
            connectTask = _connectTask;
            healthTask = _healthTask;
            recoveryTask = _producerRecoveryTask;
            consumers = [.. _consumers];
        }

        // Notify consumers synchronously before yielding on background loops so queued items are not started after Stop begins.
        foreach (var consumer in consumers)
        {
            consumer.BeginStopping();
        }

        CancelSafe(loopCts);
        await AwaitBackgroundTaskSafe(connectTask).ConfigureAwait(false);
        await AwaitBackgroundTaskSafe(healthTask).ConfigureAwait(false);
        await AwaitBackgroundTaskSafe(recoveryTask).ConfigureAwait(false);

        foreach (var consumer in consumers)
        {
            await consumer.Stop(cancellationToken).ConfigureAwait(false);
        }

        await WaitForInFlightPublishesAsync(cancellationToken).ConfigureAwait(false);

        IKafkaProducerPort? producer;
        IKafkaAdminPort? admin;
        lock (_gate)
        {
            producer = _producerPort;
            _producerPort = null;
            admin = _adminPort;
            _adminPort = null;
        }

        if (producer is TrackedProducerPort tracked)
        {
            await tracked.DrainAsync(ProducerFlushTimeout, TimeProvider.System, cancellationToken).ConfigureAwait(false);
        }

        if (producer is not null)
        {
            try
            {
                await Task.Run(() => producer.Flush(ProducerFlushTimeout), CancellationToken.None)
                    .WaitAsync(ProducerFlushTimeout, TimeProvider.System, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch
            {
                // Flush timeout or shutdown cancellation.
            }
        }

        DisposePortSafe(producer);
        DisposePortSafe(admin);

        lock (_gate)
        {
            if (_state != TransportState.Disposed)
            {
                _state = TransportState.Stopped;
            }
        }
    }

    private void CleanupFailedStart()
    {
        CancellationTokenSource? loopCts;
        IKafkaProducerPort? producer;
        IKafkaAdminPort? admin;

        lock (_gate)
        {
            loopCts = _backgroundLoopsCts;
            _backgroundLoopsCts = null;
            producer = _producerPort;
            _producerPort = null;
            admin = _adminPort;
            _adminPort = null;
            if (_state == TransportState.Starting)
            {
                _state = TransportState.Created;
            }
        }

        CancelSafe(loopCts);
        DisposeSafe(loopCts);
        DisposePortSafe(producer);
        DisposePortSafe(admin);
    }

    private bool TryEnterInFlightPublish(
        [NotNullWhen(true)] out IKafkaProducerPort? producer,
        [NotNullWhen(true)] out IKafkaAdminPort? admin,
        out int maxMessageBytes,
        out TimeSpan publishTimeout,
        out bool createTopics,
        out CancellationToken loopToken)
    {
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_state == TransportState.Disposed, this);

            if (_state != TransportState.Started || _producerPort is null || _adminPort is null || _backgroundLoopsCts is null)
            {
                producer = null;
                admin = null;
                maxMessageBytes = 0;
                publishTimeout = TimeSpan.Zero;
                createTopics = false;
                loopToken = CancellationToken.None;
                return false;
            }

            Interlocked.Increment(ref _inFlightPublishes);
            producer = _producerPort;
            admin = _adminPort;
            maxMessageBytes = _maxMessageBytes;
            publishTimeout = _publishTimeout;
            createTopics = _createTopics;
            loopToken = _backgroundLoopsCts.Token;
            return true;
        }
    }

    private void ExitInFlightPublish()
    {
        if (Interlocked.Decrement(ref _inFlightPublishes) == 0)
        {
            TaskCompletionSource? tcs;
            lock (_gate)
            {
                tcs = _inFlightDrainedTcs;
            }

            tcs?.TrySetResult();
        }
    }

    private async Task WaitForInFlightPublishesAsync(CancellationToken cancellationToken)
    {
        TaskCompletionSource? tcs = null;
        lock (_gate)
        {
            if (Volatile.Read(ref _inFlightPublishes) > 0)
            {
                _inFlightDrainedTcs ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                tcs = _inFlightDrainedTcs;
            }
        }

        if (tcs is null)
        {
            return;
        }

        if (Volatile.Read(ref _inFlightPublishes) == 0)
        {
            return;
        }

        try
        {
            await tcs.Task.WaitAsync(ProducerFlushTimeout, TimeProvider.System, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            // Bound wait during forced shutdown.
        }
    }

    private void EnsureProvisionedAndReadyForAdmin(
        string endpointName,
        out IKafkaAdminPort admin,
        out ConsumerConfig consumerCfgTemplate,
        out string? prefix,
        out IKafkaProducerPort producer)
    {
        lock (_gate)
        {
            EnsureOperationalLocked();

            if (!_provisionedEndpoints.ContainsKey(endpointName))
            {
                throw new ArgumentException(
                    $"Endpoint '{endpointName}' is not provisioned on Kafka transport '{_transportName}'.",
                    nameof(endpointName));
            }

            if (!IsMetadataReady)
            {
                throw new TransportUnavailableException("Kafka transport has not completed initial broker connection.");
            }

            admin = _adminPort!;
            consumerCfgTemplate = _consumerConfigTemplate!;
            prefix = _consumerGroupPrefix;
            producer = _producerPort!;
        }
    }

    private void EnsureCreatedLocked()
    {
        if (_state != TransportState.Created)
        {
            throw new InvalidOperationException("KafkaTransport configuration cannot be modified after Start has been called.");
        }
    }

    private void EnsureOperationalLocked()
    {
        ObjectDisposedException.ThrowIf(_state == TransportState.Disposed, this);

        if (_state != TransportState.Started)
        {
            throw new InvalidOperationException("Kafka transport is not started.");
        }
    }

    private void CachePositiveSend(string topic)
    {
        _negativeSendCache.TryRemove(topic, out _);
        _positiveSendCache[topic] = TimeProvider.GetUtcNow() + PositiveSendCacheTtl;
    }

    private void CacheNegativeSend(string topic)
    {
        _positiveSendCache.TryRemove(topic, out _);
        _negativeSendCache[topic] = TimeProvider.GetUtcNow() + NegativeSendCacheTtl;
    }

    private static KafkaSecurityOptions CloneSecurityOptions(KafkaSecurityOptions src) => new()
    {
        Protocol = src.Protocol,
        SaslMechanism = src.SaslMechanism,
        SaslUsername = src.SaslUsername,
        SaslPasswordProvider = src.SaslPasswordProvider,
        SslCaLocation = src.SslCaLocation,
        SslCertificateLocation = src.SslCertificateLocation,
        SslKeyLocation = src.SslKeyLocation,
        SslKeyPasswordProvider = src.SslKeyPasswordProvider,
        AllowPlaintextCredentials = src.AllowPlaintextCredentials,
    };

    private static AdminClientConfig BuildAdminConfig(
        string bootstrapServers,
        string? clientId,
        KafkaSecurityOptions security,
        Dictionary<string, string> clientProperties,
        string? saslPassword,
        string? sslKeyPassword)
    {
        var cfg = new AdminClientConfig();
        ApplyAllowedClientProperties(cfg, clientProperties);
        cfg.BootstrapServers = bootstrapServers;
        if (!string.IsNullOrEmpty(clientId))
        {
            cfg.ClientId = clientId;
        }

        ApplySecurityConfig(cfg, security, saslPassword, sslKeyPassword);
        return cfg;
    }

    private static ProducerConfig BuildProducerConfig(
        string bootstrapServers,
        string? clientId,
        TimeSpan publishTimeout,
        int maxMessageBytes,
        KafkaSecurityOptions security,
        Dictionary<string, string> clientProperties,
        string? saslPassword,
        string? sslKeyPassword,
        TimeSpan? producerLinger,
        int? producerBatchSizeBytes,
        KafkaCompression producerCompression)
    {
        var cfg = new ProducerConfig
        {
            CompressionType = producerCompression switch
            {
                KafkaCompression.None => CompressionType.None,
                KafkaCompression.Gzip => CompressionType.Gzip,
                KafkaCompression.Snappy => CompressionType.Snappy,
                KafkaCompression.Lz4 => CompressionType.Lz4,
                KafkaCompression.Zstd => CompressionType.Zstd,
                _ => throw new ArgumentOutOfRangeException(nameof(producerCompression)),
            },
        };
        if (producerLinger.HasValue)
        {
            cfg.LingerMs = (int)producerLinger.Value.TotalMilliseconds;
        }

        if (producerBatchSizeBytes.HasValue)
        {
            cfg.BatchSize = producerBatchSizeBytes.Value;
        }

        ApplyAllowedClientProperties(cfg, clientProperties);
        cfg.BootstrapServers = bootstrapServers;
        if (!string.IsNullOrEmpty(clientId))
        {
            cfg.ClientId = clientId;
        }

        cfg.Acks = Acks.All;
        cfg.EnableIdempotence = true;
        cfg.MaxInFlight = 5;
        cfg.MessageTimeoutMs = (int)publishTimeout.TotalMilliseconds;
        cfg.MessageMaxBytes = maxMessageBytes;
        ApplySecurityConfig(cfg, security, saslPassword, sslKeyPassword);
        return cfg;
    }

    private static ConsumerConfig BuildConsumerConfigTemplate(
        string bootstrapServers,
        string? clientId,
        TimeSpan commitInterval,
        KafkaSecurityOptions security,
        Dictionary<string, string> clientProperties,
        string? saslPassword,
        string? sslKeyPassword)
    {
        var cfg = new ConsumerConfig();
        ApplyAllowedClientProperties(cfg, clientProperties);
        cfg.BootstrapServers = bootstrapServers;
        if (!string.IsNullOrEmpty(clientId))
        {
            cfg.ClientId = clientId;
        }

        cfg.EnableAutoCommit = true;
        cfg.EnableAutoOffsetStore = false;
        cfg.AutoCommitIntervalMs = (int)commitInterval.TotalMilliseconds;
        cfg.AutoOffsetReset = AutoOffsetReset.Earliest;
        cfg.IsolationLevel = IsolationLevel.ReadCommitted;
        cfg.PartitionAssignmentStrategy = PartitionAssignmentStrategy.CooperativeSticky;
        cfg.AllowAutoCreateTopics = false;
        ApplySecurityConfig(cfg, security, saslPassword, sslKeyPassword);
        return cfg;
    }

    private static ConsumerConfig CloneConsumerConfig(ConsumerConfig template, string groupId)
    {
        var dict = template.ToDictionary(static kvp => kvp.Key, static kvp => kvp.Value, StringComparer.Ordinal);
        return new ConsumerConfig(dict)
        {
            GroupId = groupId,
        };
    }

    private static void ApplyAllowedClientProperties(ClientConfig config, Dictionary<string, string> clientProperties)
    {
        foreach (var kvp in clientProperties)
        {
            config.Set(kvp.Key, kvp.Value);
        }
    }

    private static void ApplySecurityConfig(
        ClientConfig config,
        KafkaSecurityOptions security,
        string? saslPassword,
        string? sslKeyPassword)
    {
        config.SecurityProtocol = security.Protocol switch
        {
            KafkaSecurityProtocol.Plaintext => SecurityProtocol.Plaintext,
            KafkaSecurityProtocol.Ssl => SecurityProtocol.Ssl,
            KafkaSecurityProtocol.SaslPlaintext => SecurityProtocol.SaslPlaintext,
            KafkaSecurityProtocol.SaslSsl => SecurityProtocol.SaslSsl,
            _ => throw new ArgumentOutOfRangeException(nameof(security)),
        };

        if (security.Protocol is KafkaSecurityProtocol.SaslPlaintext or KafkaSecurityProtocol.SaslSsl)
        {
            config.SaslMechanism = security.SaslMechanism switch
            {
                KafkaSaslMechanism.Plain => SaslMechanism.Plain,
                KafkaSaslMechanism.ScramSha256 => SaslMechanism.ScramSha256,
                KafkaSaslMechanism.ScramSha512 => SaslMechanism.ScramSha512,
                _ => throw new ArgumentOutOfRangeException(nameof(security)),
            };
            config.SaslUsername = security.SaslUsername;
            config.SaslPassword = saslPassword;
        }

        if (security.Protocol is KafkaSecurityProtocol.Ssl or KafkaSecurityProtocol.SaslSsl)
        {
            // TLS certificate verification and HTTPS hostname validation cannot be disabled (§3.6).
            config.EnableSslCertificateVerification = true;
            config.SslEndpointIdentificationAlgorithm = SslEndpointIdentificationAlgorithm.Https;

            if (!string.IsNullOrEmpty(security.SslCaLocation))
            {
                config.SslCaLocation = security.SslCaLocation;
            }

            if (!string.IsNullOrEmpty(security.SslCertificateLocation))
            {
                config.SslCertificateLocation = security.SslCertificateLocation;
            }

            if (!string.IsNullOrEmpty(security.SslKeyLocation))
            {
                config.SslKeyLocation = security.SslKeyLocation;
            }

            if (!string.IsNullOrEmpty(sslKeyPassword))
            {
                config.SslKeyPassword = sslKeyPassword;
            }
        }
    }

    private static void CommitOffsetsBestEffort(IKafkaConsumerPort consumer, Dictionary<TopicPartition, long> nextCommitOffsets)
    {
        if (nextCommitOffsets.Count == 0)
        {
            return;
        }

        try
        {
            consumer.Commit(nextCommitOffsets.Select(static kvp => new TopicPartitionOffset(kvp.Key, new Offset(kvp.Value))));
        }
        catch
        {
            // Best-effort commit after partial requeue failure.
        }
    }

    private static TimeSpan NextBackoff(TimeSpan current, TimeSpan cap)
    {
        var nextTicks = current.Ticks * 2;
        return nextTicks <= 0 || nextTicks > cap.Ticks ? cap : TimeSpan.FromTicks(nextTicks);
    }

    private static async Task AwaitBackgroundTaskSafe(Task? task)
    {
        if (task is null)
        {
            return;
        }

        try
        {
            await task.ConfigureAwait(false);
        }
        catch
        {
            // Shutdown absorbs background loop errors.
        }
    }

    private static void CancelSafe(CancellationTokenSource? cts)
    {
        if (cts is null)
        {
            return;
        }

        try
        {
            cts.Cancel();
        }
        catch (ObjectDisposedException)
        {
        }
    }

    private static void ClosePortSafe(IKafkaConsumerPort? port)
    {
        if (port is null)
        {
            return;
        }

        try
        {
            port.Close();
        }
        catch
        {
        }
    }

    private static void DisposePortSafe(IDisposable? disposable)
    {
        if (disposable is null)
        {
            return;
        }

        try
        {
            disposable.Dispose();
        }
        catch
        {
        }
    }

    private static void DisposeSafe(IDisposable? disposable) => DisposePortSafe(disposable);

    private sealed class KafkaTransportCapabilities(KafkaTransport owner) : ITransportCapabilities
    {
        public bool PublisherConfirms => true;
        public bool Durable => true;
        public bool Ordering => true;
        public bool Partitioning => true;
        public bool ConcurrentConsumers => true;
        public bool Prefetch => false;
        public bool NativeDeadLettering => false;
        public bool DelayedRedelivery => false;
        public bool DelayedDelivery => false;
        public bool TemporaryEndpoints => false;
        public bool Transactions => false;
        public int? MaxPayloadBytes => owner.MaxMessageBytes - KafkaValidation.HeaderBudgetBytes;
        public int? MaxHeaderCount => null;
        public string MessagingSystem => "kafka";
    }

    private sealed class KafkaTransportPublisher(KafkaTransport owner) : ITransportPublisher, ITransportBatchPublisher
    {
        public Task<TransportPublishResult> Publish(MessageEnvelope envelope, CancellationToken cancellationToken = default) =>
            owner.PublishCoreAsync(envelope, cancellationToken);

        public Task<TransportPublishResult> Send(MessageEnvelope envelope, string destination, CancellationToken cancellationToken = default) =>
            owner.SendCoreAsync(envelope, destination, cancellationToken);

        public Task<IReadOnlyList<TransportBatchResult>> PublishBatch(
            IReadOnlyList<TransportBatchItem> items,
            CancellationToken cancellationToken = default) =>
            owner.PublishBatchCoreAsync(items, cancellationToken);
    }

    private sealed class KafkaEndpointProvisioner(KafkaTransport owner) : IEndpointProvisioner
    {
        public Task Provision(EndpointDefinition endpoint, CancellationToken cancellationToken = default) =>
            owner.ProvisionCoreAsync(endpoint, cancellationToken);
    }

    private sealed class LockableClientProperties(KafkaTransport owner) : IDictionary<string, string>
    {
        private readonly Dictionary<string, string> _inner = new(StringComparer.Ordinal);

        public string this[string key]
        {
            get
            {
                lock (owner._gate)
                {
                    return _inner[key];
                }
            }
            set
            {
                lock (owner._gate)
                {
                    owner.EnsureCreatedLocked();
                    _inner[key] = value;
                }
            }
        }

        public ICollection<string> Keys
        {
            get
            {
                lock (owner._gate)
                {
                    return [.. _inner.Keys];
                }
            }
        }

        public ICollection<string> Values
        {
            get
            {
                lock (owner._gate)
                {
                    return [.. _inner.Values];
                }
            }
        }

        public int Count
        {
            get
            {
                lock (owner._gate)
                {
                    return _inner.Count;
                }
            }
        }

        public bool IsReadOnly
        {
            get
            {
                lock (owner._gate)
                {
                    return owner._state != TransportState.Created;
                }
            }
        }

        public void Add(string key, string value)
        {
            lock (owner._gate)
            {
                owner.EnsureCreatedLocked();
                _inner.Add(key, value);
            }
        }

        public void Add(KeyValuePair<string, string> item)
        {
            lock (owner._gate)
            {
                owner.EnsureCreatedLocked();
                ((ICollection<KeyValuePair<string, string>>)_inner).Add(item);
            }
        }

        public void Clear()
        {
            lock (owner._gate)
            {
                owner.EnsureCreatedLocked();
                _inner.Clear();
            }
        }

        public bool Contains(KeyValuePair<string, string> item)
        {
            lock (owner._gate)
            {
                return ((ICollection<KeyValuePair<string, string>>)_inner).Contains(item);
            }
        }

        public bool ContainsKey(string key)
        {
            lock (owner._gate)
            {
                return _inner.ContainsKey(key);
            }
        }

        public void CopyTo(KeyValuePair<string, string>[] array, int arrayIndex)
        {
            lock (owner._gate)
            {
                ((ICollection<KeyValuePair<string, string>>)_inner).CopyTo(array, arrayIndex);
            }
        }

        public IEnumerator<KeyValuePair<string, string>> GetEnumerator() => SnapshotLocked().AsEnumerable().GetEnumerator();

        IEnumerator IEnumerable.GetEnumerator() => GetEnumerator();

        public bool Remove(string key)
        {
            lock (owner._gate)
            {
                owner.EnsureCreatedLocked();
                return _inner.Remove(key);
            }
        }

        public bool Remove(KeyValuePair<string, string> item)
        {
            lock (owner._gate)
            {
                owner.EnsureCreatedLocked();
                return ((ICollection<KeyValuePair<string, string>>)_inner).Remove(item);
            }
        }

        public bool TryGetValue(string key, [MaybeNullWhen(false)] out string value)
        {
            lock (owner._gate)
            {
                return _inner.TryGetValue(key, out value);
            }
        }

        internal KeyValuePair<string, string>[] SnapshotLocked()
        {
            lock (owner._gate)
            {
                return [.. _inner];
            }
        }
    }

    /// <summary>
    /// Tracks active <see cref="ProduceAsync"/> calls per producer instance so recovery drains in-flight calls before
    /// flushing and disposing the superseded producer, and forwards late calls from a retiring instance to its replacement.
    /// </summary>
    private sealed class TrackedProducerPort(KafkaTransport owner, IKafkaProducerPort inner) : IKafkaProducerPort
    {
        private readonly object _gate = new();
        private int _activeProduces;
        private bool _retiring;
        private bool _disposed;
        private TaskCompletionSource? _drainedTcs;

        public Task<DeliveryResult<byte[]?, byte[]>> ProduceAsync(
            string topic,
            Message<byte[]?, byte[]> message,
            CancellationToken cancellationToken = default)
        {
            lock (_gate)
            {
                ObjectDisposedException.ThrowIf(_disposed, this);
                if (_retiring)
                {
                    var replacement = owner.TryGetCurrentProducerPortExcluding(this);
                    if (replacement is not null)
                    {
                        return replacement.ProduceAsync(topic, message, cancellationToken);
                    }

                    throw new ObjectDisposedException(nameof(KafkaTransport), "Kafka producer is retiring.");
                }

                _activeProduces++;
            }

            return ProduceTrackedAsync(topic, message, cancellationToken);
        }

        private async Task<DeliveryResult<byte[]?, byte[]>> ProduceTrackedAsync(
            string topic,
            Message<byte[]?, byte[]> message,
            CancellationToken cancellationToken)
        {
            try
            {
                return await inner.ProduceAsync(topic, message, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                TaskCompletionSource? tcs = null;
                lock (_gate)
                {
                    _activeProduces--;
                    if (_activeProduces == 0)
                    {
                        tcs = _drainedTcs;
                    }
                }

                tcs?.TrySetResult();
            }
        }

        public int Flush(TimeSpan timeout) => inner.Flush(timeout);

        public async Task DrainAsync(TimeSpan timeout, TimeProvider timeProvider, CancellationToken cancellationToken)
        {
            TaskCompletionSource? tcs = null;
            lock (_gate)
            {
                _retiring = true;
                if (_activeProduces > 0)
                {
                    _drainedTcs ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    tcs = _drainedTcs;
                }
            }

            if (tcs is null)
            {
                return;
            }

            try
            {
                await tcs.Task.WaitAsync(timeout, timeProvider, cancellationToken).ConfigureAwait(false);
            }
            catch (TimeoutException)
            {
                // Underlying ConfluentKafkaProducerPort.NativeCallGuard defers handle disposal until native calls return.
            }
        }

        public void Dispose()
        {
            lock (_gate)
            {
                if (_disposed)
                {
                    return;
                }

                _retiring = true;
                _disposed = true;
            }

            inner.Dispose();
        }
    }
}
