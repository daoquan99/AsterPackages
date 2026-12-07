using System.Collections.Concurrent;
using System.Diagnostics;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using StackExchange.Redis;

namespace Aster.Messaging.Transport.Redis;

/// <summary>
/// Redis Streams transport implementing <see cref="IMessageTransport"/>, <see cref="ITransportBatchPublisher"/>,
/// <see cref="ITransportHealthProbe"/>, and <see cref="IDeadLetterQueueAdmin"/> over StackExchange.Redis.
/// </summary>
public sealed class RedisTransport : IMessageTransport, ITransportHealthProbe, IDeadLetterQueueAdmin
{
    private const int DefaultMaxMessageBytes = 4_202_496;
    private const int MaxClaimBatchIds = 100;
    private const int MaintenanceDegradedThreshold = 2;
    private const int MaxKnownDeliveryCountCache = 10_000;
    private static readonly TimeSpan PositiveRouteCacheTtl = TimeSpan.FromMinutes(5);
    private static readonly TimeSpan NegativeRouteCacheTtl = TimeSpan.FromSeconds(1);

    private readonly ILogger<RedisTransport> _logger;
    private readonly TimeProvider _timeProvider;
    private readonly IRedisPortFactory _portFactory;
    private readonly object _stateLock = new();
    private readonly SemaphoreSlim _connectGate = new(1, 1);

    private readonly ConcurrentDictionary<string, MessageContractId[]> _provisionedEndpoints = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, byte> _knownStreamKeys = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<(string StreamKey, string GroupName), byte> _knownGroups = new();
    private static readonly TimeSpan MissingGroupWarningCooldown = TimeSpan.FromSeconds(30);
    private readonly ConcurrentDictionary<(string StreamKey, string GroupName), byte> _missingGroups = new();
    private readonly ConcurrentDictionary<(string StreamKey, string GroupName), long> _missingGroupLogLastUtcTicks = new();
    private readonly ConcurrentDictionary<(string StreamKey, string EntryId), int> _lastKnownDeliveryCounts = new();
    private readonly ConcurrentDictionary<string, CachedRouteEntry> _sendRouteCache = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, SemaphoreSlim> _dlqAdminLocks = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<RedisTransportConsumer, byte> _consumers = new();

    private IReadOnlyList<RedisEndpointSpec> _endpoints = [];
    private Action<RedisSecurityOptions>? _configureSecurity;
    private ResolvedRedisSecurity? _resolvedSecurity;

    private string _keyPrefix = "aster";
    private int _database;
    private string? _clientName;
    private RedisStartupConnectMode _startupConnectMode = RedisStartupConnectMode.Block;
    private TimeSpan _connectTimeout = TimeSpan.FromSeconds(5);
    private TimeSpan _publishTimeout = TimeSpan.FromSeconds(10);
    private TimeSpan _maxPollInterval = TimeSpan.FromMilliseconds(100);
    private TimeSpan _claimIdleTime = TimeSpan.FromSeconds(60);
    private TimeSpan _claimInterval = TimeSpan.FromSeconds(5);
    private int _maxDeliveryCount = 20;
    private int _maxMessageBytes = DefaultMaxMessageBytes;
    private TimeSpan _trimInterval = TimeSpan.FromSeconds(30);
    private long? _deadLetterMaxLength;
    private TimeSpan _healthInterval = TimeSpan.FromSeconds(10);

    private LifecycleState _state = LifecycleState.Created;
    private string _transportName = "redis";
    private string _consumerPrefix = string.Empty;
    private long _nextConsumerId;
    private IRedisConnectionPort? _connection;
    private CancellationTokenSource? _backgroundCts;
    private Task? _backgroundLoopTask;
    private int _inFlightPublishCount;
    private int _dlqBlockedCount;
    private int _evictionState = (int)EvictionPolicyState.Unknown;
    private int _pingHealthy;
    private long _lastSuccessfulPingTicks;
    private int _consecutiveHeartbeatFailures;
    private int _consecutiveClaimFailures;
    private int _consecutiveTrimFailures;
    private int _authFatalError;

    /// <summary>
    /// Initializes a new instance of the <see cref="RedisTransport"/> class.
    /// </summary>
    /// <param name="logger">Optional logger for transport diagnostics.</param>
    public RedisTransport(ILogger<RedisTransport>? logger = null)
        : this(logger, timeProvider: null, portFactory: null, testHooks: null)
    {
    }

    internal RedisTransport(
        ILogger<RedisTransport>? logger,
        TimeProvider? timeProvider,
        IRedisPortFactory? portFactory,
        RedisTestHooks? testHooks = null)
    {
        _logger = logger ?? NullLogger<RedisTransport>.Instance;
        _timeProvider = timeProvider ?? TimeProvider.System;
        _portFactory = portFactory ?? StackExchangeRedisPortFactory.Instance;
        TestHooks = testHooks;

        Publisher = new RedisTransportPublisher(this);
        Provisioner = new RedisEndpointProvisioner(this);
    }

    internal RedisTestHooks? TestHooks { get; set; }

    internal string TransportName => _transportName;

    /// <summary>
    /// Configures Redis server endpoints (<c>host:port</c> or <c>[ipv6]:port</c>, comma-separated).
    /// </summary>
    /// <param name="endpoints">Comma-separated endpoint addresses without credentials or connection options.</param>
    /// <returns>This <see cref="RedisTransport"/> instance for chaining.</returns>
    public RedisTransport EndPoints(string endpoints)
    {
        var parsed = RedisValidation.ParseAndValidateEndpoints(endpoints);
        lock (_stateLock)
        {
            EnsureConfigurableLocked();
            _endpoints = parsed;
        }

        return this;
    }

    /// <summary>
    /// Configures authentication and TLS options for Redis connections.
    /// </summary>
    /// <param name="configure">Action configuring <see cref="RedisSecurityOptions"/>.</param>
    /// <returns>This <see cref="RedisTransport"/> instance for chaining.</returns>
    public RedisTransport ConfigureSecurity(Action<RedisSecurityOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);
        lock (_stateLock)
        {
            EnsureConfigurableLocked();
            _configureSecurity += configure;
        }

        return this;
    }

    /// <summary>
    /// Gets or sets the key prefix used as the Redis hash tag for stream keys. Defaults to <c>"aster"</c>.
    /// </summary>
    public string KeyPrefix
    {
        get => _keyPrefix;
        set
        {
            var validated = RedisValidation.ValidateKeyPrefix(value);
            lock (_stateLock)
            {
                EnsureConfigurableLocked();
                _keyPrefix = validated;
            }
        }
    }

    /// <summary>
    /// Gets or sets the target Redis database index (0 to 255). Defaults to 0.
    /// </summary>
    public int Database
    {
        get => _database;
        set
        {
            var validated = RedisValidation.ValidateDatabase(value);
            lock (_stateLock)
            {
                EnsureConfigurableLocked();
                _database = validated;
            }
        }
    }

    /// <summary>
    /// Gets or sets the optional Redis client name. Defaults to <see langword="null"/>.
    /// </summary>
    public string? ClientName
    {
        get => _clientName;
        set
        {
            var validated = RedisValidation.ValidateClientName(value);
            lock (_stateLock)
            {
                EnsureConfigurableLocked();
                _clientName = validated;
            }
        }
    }

    /// <summary>
    /// Gets or sets how <see cref="Start"/> behaves while connecting to Redis. Defaults to <see cref="RedisStartupConnectMode.Block"/>.
    /// </summary>
    public RedisStartupConnectMode StartupConnectMode
    {
        get => _startupConnectMode;
        set
        {
            if (!Enum.IsDefined(value))
            {
                throw new ArgumentOutOfRangeException(nameof(value), value, "Invalid RedisStartupConnectMode.");
            }

            lock (_stateLock)
            {
                EnsureConfigurableLocked();
                _startupConnectMode = value;
            }
        }
    }

    /// <summary>
    /// Gets or sets the initial Redis connection timeout (1 s to 60 s). Defaults to 5 seconds.
    /// </summary>
    public TimeSpan ConnectTimeout
    {
        get => _connectTimeout;
        set
        {
            var validated = RedisValidation.ValidateRange(value, TimeSpan.FromSeconds(1), TimeSpan.FromSeconds(60), nameof(value));
            lock (_stateLock)
            {
                EnsureConfigurableLocked();
                _connectTimeout = validated;
            }
        }
    }

    /// <summary>
    /// Gets or sets the publish/send command timeout (100 ms to 5 min). Defaults to 10 seconds.
    /// </summary>
    public TimeSpan PublishTimeout
    {
        get => _publishTimeout;
        set
        {
            var validated = RedisValidation.ValidateRange(value, TimeSpan.FromMilliseconds(100), TimeSpan.FromMinutes(5), nameof(value));
            lock (_stateLock)
            {
                EnsureConfigurableLocked();
                _publishTimeout = validated;
            }
        }
    }

    /// <summary>
    /// Gets or sets the maximum adaptive polling backoff interval (10 ms to 5 s). Defaults to 100 milliseconds.
    /// </summary>
    public TimeSpan MaxPollInterval
    {
        get => _maxPollInterval;
        set
        {
            var validated = RedisValidation.ValidateRange(value, TimeSpan.FromMilliseconds(10), TimeSpan.FromSeconds(5), nameof(value));
            lock (_stateLock)
            {
                EnsureConfigurableLocked();
                _maxPollInterval = validated;
            }
        }
    }

    /// <summary>
    /// Gets or sets the minimum idle duration before pending entries are claimed by <c>XAUTOCLAIM</c> (5 s to 1 h). Defaults to 60 seconds.
    /// </summary>
    public TimeSpan ClaimIdleTime
    {
        get => _claimIdleTime;
        set
        {
            var validated = RedisValidation.ValidateRange(value, TimeSpan.FromSeconds(5), TimeSpan.FromHours(1), nameof(value));
            lock (_stateLock)
            {
                EnsureConfigurableLocked();
                _claimIdleTime = validated;
            }
        }
    }

    /// <summary>
    /// Gets or sets how often <c>XAUTOCLAIM</c> sweeps run (1 s to 1 h; must not exceed <see cref="ClaimIdleTime"/> / 2 at <see cref="Start"/>). Defaults to 5 seconds.
    /// </summary>
    public TimeSpan ClaimInterval
    {
        get => _claimInterval;
        set
        {
            var validated = RedisValidation.ValidateRange(value, TimeSpan.FromSeconds(1), TimeSpan.FromHours(1), nameof(value));
            lock (_stateLock)
            {
                EnsureConfigurableLocked();
                _claimInterval = validated;
            }
        }
    }

    /// <summary>
    /// Gets or sets the maximum delivery attempts before moving an entry to the dead-letter stream (2 to 1000). Defaults to 20.
    /// </summary>
    public int MaxDeliveryCount
    {
        get => _maxDeliveryCount;
        set
        {
            var validated = RedisValidation.ValidateRange(value, 2, 1000, nameof(value));
            lock (_stateLock)
            {
                EnsureConfigurableLocked();
                _maxDeliveryCount = validated;
            }
        }
    }

    /// <summary>
    /// Gets or sets the maximum total message wire size in bytes (1024 to 67,108,864). Defaults to 4,202,496.
    /// </summary>
    public int MaxMessageBytes
    {
        get => _maxMessageBytes;
        set
        {
            var validated = RedisValidation.ValidateRange(value, 1_024, 67_108_864, nameof(value));
            lock (_stateLock)
            {
                EnsureConfigurableLocked();
                _maxMessageBytes = validated;
            }
        }
    }

    /// <summary>
    /// Gets or sets how often safe <c>XTRIM MINID ~</c> sweeps run (<see cref="TimeSpan.Zero"/> disables trimming, or 5 s to 1 h). Defaults to 30 seconds.
    /// </summary>
    public TimeSpan TrimInterval
    {
        get => _trimInterval;
        set
        {
            var validated = RedisValidation.ValidateTrimInterval(value);
            lock (_stateLock)
            {
                EnsureConfigurableLocked();
                _trimInterval = validated;
            }
        }
    }

    /// <summary>
    /// Gets or sets an optional approximate max length for endpoint dead-letter streams (<see langword="null"/> or 1,000 to 1,000,000,000). Defaults to <see langword="null"/>.
    /// </summary>
    public long? DeadLetterMaxLength
    {
        get => _deadLetterMaxLength;
        set
        {
            var validated = RedisValidation.ValidateDeadLetterMaxLength(value);
            lock (_stateLock)
            {
                EnsureConfigurableLocked();
                _deadLetterMaxLength = validated;
            }
        }
    }

    /// <summary>
    /// Gets or sets the periodic health <c>PING</c> interval (1 s to 5 min). Defaults to 10 seconds.
    /// </summary>
    public TimeSpan HealthInterval
    {
        get => _healthInterval;
        set
        {
            var validated = RedisValidation.ValidateRange(value, TimeSpan.FromSeconds(1), TimeSpan.FromMinutes(5), nameof(value));
            lock (_stateLock)
            {
                EnsureConfigurableLocked();
                _healthInterval = validated;
            }
        }
    }

    /// <inheritdoc />
    public ITransportCapabilities Capabilities => new TransportCapabilities
    {
        PublisherConfirms = true,
        DelayedDelivery = false,
        NativeDeadLettering = false,
        Ordering = false,
        Partitioning = false,
        Transactions = false,
        Durable = true,
        Prefetch = true,
        ConcurrentConsumers = true,
        MaxPayloadBytes = Math.Max(0, _maxMessageBytes - RedisValidation.ReservedHeaderBudgetBytes),
        MaxHeaderCount = RedisValidation.MaxHeaderCount,
        DelayedRedelivery = false,
        TemporaryEndpoints = false,
        MessagingSystem = "redis",
    };

    /// <inheritdoc />
    public ITransportPublisher Publisher { get; }

    /// <inheritdoc />
    public IEndpointProvisioner Provisioner { get; }

    /// <inheritdoc />
    public async Task Start(string transportName, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(transportName);

        RedisSecurityOptions? securityOptions = null;
        ResolvedRedisSecurity? resolvedSecurity;
        IReadOnlyList<RedisEndpointSpec> endpoints;

        lock (_stateLock)
        {
            if (_state != LifecycleState.Created)
            {
                throw new InvalidOperationException($"Transport cannot Start from state '{_state}'.");
            }

            if (_claimInterval > TimeSpan.FromTicks(_claimIdleTime.Ticks / 2))
            {
                throw new MessagingConfigurationException(
                    ["ClaimInterval must be less than or equal to ClaimIdleTime / 2 so heartbeats refresh pending entries before reclaim."]);
            }

            if (_configureSecurity is not null)
            {
                securityOptions = new RedisSecurityOptions();
                _configureSecurity(securityOptions);
            }

            endpoints = _endpoints;

            // Resolve credentials once at Start and cache in memory across reconnects and admin probe (§7.1).
            resolvedSecurity = RedisValidation.ResolveAndValidateSecurity(endpoints, securityOptions);
            _ = RedisValidation.BuildConfigurationOptions(
                endpoints,
                resolvedSecurity,
                _database,
                _clientName,
                _connectTimeout,
                _publishTimeout,
                allowAdmin: false);

            _resolvedSecurity = resolvedSecurity;
            _state = LifecycleState.Starting;
            _transportName = transportName;
            _consumerPrefix = $"aster-{Guid.NewGuid():N}";
            _backgroundCts = new CancellationTokenSource();
        }

        if (_startupConnectMode == RedisStartupConnectMode.Block)
        {
            var ok = await TryEstablishConnectionAndProbeAsync(resolvedSecurity, cancellationToken).ConfigureAwait(false);
            if (!ok)
            {
                lock (_stateLock)
                {
                    _state = LifecycleState.Created;
                    _resolvedSecurity = null;
                }

                _backgroundCts?.Dispose();
                _backgroundCts = null;
                throw new TransportUnavailableException("Unable to connect to configured Redis endpoint(s).");
            }
        }

        lock (_stateLock)
        {
            if (_state != LifecycleState.Starting)
            {
                return;
            }

            _state = LifecycleState.Started;
        }

        _backgroundLoopTask = Task.Run(() => RunBackgroundMaintenanceAsync(resolvedSecurity, _backgroundCts!.Token), CancellationToken.None);
    }

    /// <inheritdoc />
    public async Task Stop(CancellationToken cancellationToken = default)
    {
        CancellationTokenSource? bgCts;
        Task? bgTask;
        IRedisConnectionPort? conn;

        lock (_stateLock)
        {
            if (_state >= LifecycleState.Stopping || _state == LifecycleState.Created)
            {
                if (_state == LifecycleState.Created)
                {
                    _state = LifecycleState.Stopped;
                }

                return;
            }

            _state = LifecycleState.Stopping;
            bgCts = _backgroundCts;
            bgTask = _backgroundLoopTask;
        }

        try
        {
            // Stop all active consumers cleanly before closing shared multiplexer.
            var consumerSnapshot = _consumers.Keys.ToArray();
            for (var i = 0; i < consumerSnapshot.Length; i++)
            {
                try
                {
                    await consumerSnapshot[i].Stop(cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    // Continue stopping remaining consumers cleanly.
                }
                catch (Exception ex)
                {
                    RedisTransportLog.BackgroundMaintenanceStepFailed(_logger, _transportName, "consumer-stop", ex.GetType().Name);
                }
            }

            bgCts?.Cancel();
            if (bgTask is not null)
            {
                try
                {
                    await bgTask.ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    // Expected during Stop.
                }
                catch (Exception ex)
                {
                    // Never propagate background maintenance faults from Stop.
                    RedisTransportLog.BackgroundMaintenanceStepFailed(_logger, _transportName, "maintenance-loop", ex.GetType().Name);
                }
            }

            // Wait briefly for in-flight publish operations that entered while Started before tearing down multiplexer.
            var deadline = _timeProvider.GetUtcNow() + TimeSpan.FromSeconds(5);
            while (Volatile.Read(ref _inFlightPublishCount) > 0
                && _timeProvider.GetUtcNow() < deadline
                && !cancellationToken.IsCancellationRequested)
            {
                try
                {
                    await Task.Delay(TimeSpan.FromMilliseconds(10), _timeProvider, cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    break;
                }
            }
        }
        finally
        {
            lock (_stateLock)
            {
                conn = _connection;
                _connection = null;
                _resolvedSecurity = null;
                _state = LifecycleState.Stopped;
            }

            if (conn is not null)
            {
                try
                {
                    await conn.DisposeAsync().ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    RedisTransportLog.BackgroundMaintenanceStepFailed(_logger, _transportName, "connection-dispose", ex.GetType().Name);
                }
            }
        }
    }

    /// <inheritdoc />
    public ITransportConsumer CreateConsumer(EndpointDefinition endpoint, TransportMessageHandler handler)
    {
        ArgumentNullException.ThrowIfNull(handler);
        EnsureStartedOrThrow();

        var validated = RedisValidation.ValidateEndpoint(endpoint, _transportName, _keyPrefix);
        var streamKeys = BuildEndpointStreamList(validated);
        var endpointStream = RedisValidation.FormatEndpointStreamKey(_keyPrefix, validated.Name);
        var dlqStream = RedisValidation.FormatDeadLetterStreamKey(_keyPrefix, validated.Name);
        var consumerName = $"{_consumerPrefix}-{Interlocked.Increment(ref _nextConsumerId)}";

        var consumer = new RedisTransportConsumer(
            this,
            validated,
            handler,
            consumerName,
            streamKeys,
            endpointStream,
            dlqStream,
            _logger,
            _timeProvider);

        _consumers.TryAdd(consumer, 0);
        return consumer;
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (ReadState() == LifecycleState.Disposed)
        {
            return;
        }

        var consumers = _consumers.Keys.ToArray();
        try
        {
            try
            {
                await Stop().ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                RedisTransportLog.BackgroundMaintenanceStepFailed(_logger, _transportName, "stop-on-dispose", ex.GetType().Name);
            }

            for (var i = 0; i < consumers.Length; i++)
            {
                try
                {
                    await consumers[i].DisposeAsync().ConfigureAwait(false);
                }
                catch (Exception ex)
                {
                    RedisTransportLog.BackgroundMaintenanceStepFailed(_logger, _transportName, "consumer-dispose", ex.GetType().Name);
                }
            }
        }
        finally
        {
            _backgroundCts?.Dispose();
            _connectGate.Dispose();
            foreach (var sem in _dlqAdminLocks.Values)
            {
                sem.Dispose();
            }

            lock (_stateLock)
            {
                _resolvedSecurity = null;
                _state = LifecycleState.Disposed;
            }
        }
    }

    /// <inheritdoc />
    public TransportHealth GetHealth()
    {
        var state = ReadState();
        if (state == LifecycleState.Created || state == LifecycleState.Starting)
        {
            return new TransportHealth(TransportHealthStatus.Unhealthy, "not-started");
        }

        if (state >= LifecycleState.Stopping)
        {
            return new TransportHealth(TransportHealthStatus.Unhealthy, "stopped");
        }

        if (Volatile.Read(ref _authFatalError) != 0)
        {
            return new TransportHealth(TransportHealthStatus.Unhealthy, "auth-failed");
        }

        if (Volatile.Read(ref _dlqBlockedCount) > 0)
        {
            return new TransportHealth(TransportHealthStatus.Degraded, "dead-letter-blocked");
        }

        IRedisConnectionPort? conn;
        lock (_stateLock)
        {
            conn = _connection;
        }

        if (conn is null)
        {
            return new TransportHealth(TransportHealthStatus.Degraded, "connecting");
        }

        if (!conn.IsConnected)
        {
            return new TransportHealth(TransportHealthStatus.Degraded, "reconnecting");
        }

        if (Volatile.Read(ref _pingHealthy) == 0)
        {
            return new TransportHealth(TransportHealthStatus.Degraded, "ping-failed");
        }

        var lastPingTicks = Volatile.Read(ref _lastSuccessfulPingTicks);
        if (lastPingTicks == 0)
        {
            return new TransportHealth(TransportHealthStatus.Degraded, "connecting");
        }

        if (_timeProvider.GetUtcNow().UtcTicks - lastPingTicks > _healthInterval.Ticks * 2)
        {
            return new TransportHealth(TransportHealthStatus.Degraded, "ping-stale");
        }

        if (!_missingGroups.IsEmpty)
        {
            return new TransportHealth(TransportHealthStatus.Degraded, "consumer-group-missing");
        }

        if (Volatile.Read(ref _consecutiveHeartbeatFailures) >= MaintenanceDegradedThreshold
            || Volatile.Read(ref _consecutiveClaimFailures) >= MaintenanceDegradedThreshold
            || Volatile.Read(ref _consecutiveTrimFailures) >= MaintenanceDegradedThreshold)
        {
            return new TransportHealth(TransportHealthStatus.Degraded, "maintenance-degraded");
        }

        return (EvictionPolicyState)Volatile.Read(ref _evictionState) switch
        {
            EvictionPolicyState.Unsafe => new TransportHealth(TransportHealthStatus.Degraded, "eviction-policy-unsafe"),
            EvictionPolicyState.Unknown => new TransportHealth(TransportHealthStatus.Degraded, "eviction-policy-unknown"),
            _ => new TransportHealth(TransportHealthStatus.Healthy, "healthy"),
        };
    }

    /// <inheritdoc />
    public async Task<IReadOnlyList<DeadLetterMessageInfo>> Inspect(
        string endpointName,
        int maxMessages,
        CancellationToken cancellationToken = default)
    {
        RedisValidation.ValidateEndpointNameForKey(endpointName);
        if (maxMessages is < 1 or > 10_000)
        {
            throw new ArgumentOutOfRangeException(nameof(maxMessages), maxMessages, "maxMessages must be between 1 and 10,000.");
        }

        EnsureStartedOrThrow();
        var dlqKey = RedisValidation.FormatDeadLetterStreamKey(_keyPrefix, endpointName);
        var endpointLock = _dlqAdminLocks.GetOrAdd(endpointName, static _ => new SemaphoreSlim(1, 1));

        await endpointLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var db = GetDatabaseOrThrow();
            var entries = await WaitWithTimeoutAsync(
                    db.StreamRangeAsync(dlqKey, "-", "+", maxMessages),
                    _publishTimeout,
                    cancellationToken)
                .ConfigureAwait(false);

            if (entries.Length == 0)
            {
                return [];
            }

            var results = new List<DeadLetterMessageInfo>(entries.Length);
            for (var i = 0; i < entries.Length; i++)
            {
                results.Add(RedisEnvelopeMapper.ToDeadLetterMessageInfo(entries[i]));
            }

            return results;
        }
        catch (Exception ex) when (IsTransientRedisException(ex))
        {
            throw new TransportUnavailableException("Redis transport unavailable during DLQ inspect.");
        }
        finally
        {
            endpointLock.Release();
        }
    }

    /// <inheritdoc />
    public async Task<int> Requeue(
        string endpointName,
        int maxMessages,
        CancellationToken cancellationToken = default)
    {
        RedisValidation.ValidateEndpointNameForKey(endpointName);
        if (maxMessages is < 1 or > 10_000)
        {
            throw new ArgumentOutOfRangeException(nameof(maxMessages), maxMessages, "maxMessages must be between 1 and 10,000.");
        }

        EnsureStartedOrThrow();
        var dlqKey = RedisValidation.FormatDeadLetterStreamKey(_keyPrefix, endpointName);
        var endpointKey = RedisValidation.FormatEndpointStreamKey(_keyPrefix, endpointName);
        var endpointLock = _dlqAdminLocks.GetOrAdd(endpointName, static _ => new SemaphoreSlim(1, 1));

        await endpointLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var db = GetDatabaseOrThrow();
            var entries = await WaitWithTimeoutAsync(
                    db.StreamRangeAsync(dlqKey, "-", "+", maxMessages),
                    _publishTimeout,
                    cancellationToken)
                .ConfigureAwait(false);

            var count = 0;
            for (var i = 0; i < entries.Length; i++)
            {
                var entry = entries[i];
                var requeueEntries = RedisEnvelopeMapper.CreateRequeueEntries(entry);
                if (requeueEntries.Length == 0)
                {
                    continue;
                }

                await WaitWithTimeoutAsync(
                        db.StreamAddAsync(endpointKey, requeueEntries),
                        _publishTimeout,
                        cancellationToken)
                    .ConfigureAwait(false);
                await WaitWithTimeoutAsync(
                        db.StreamDeleteAsync(dlqKey, [entry.Id]),
                        _publishTimeout,
                        cancellationToken)
                    .ConfigureAwait(false);
                _knownStreamKeys.TryAdd(endpointKey, 0);
                count++;
            }

            return count;
        }
        catch (Exception ex) when (IsTransientRedisException(ex))
        {
            throw new TransportUnavailableException("Redis transport unavailable during DLQ requeue.");
        }
        finally
        {
            endpointLock.Release();
        }
    }

    internal async Task RunClaimOnceAsync()
    {
        if (!TryGetDatabase(out var db) || db is null)
        {
            return;
        }

        var bgToken = _backgroundCts?.Token ?? CancellationToken.None;
        var minIdleMs = (long)_claimIdleTime.TotalMilliseconds;
        var consumers = _consumers.Keys.ToArray();
        var hadError = false;

        for (var i = 0; i < consumers.Length; i++)
        {
            var consumer = consumers[i];
            if (!consumer.IsRunning)
            {
                continue;
            }

            var groupName = consumer.Endpoint.Name;
            var streamKeys = consumer.StreamKeys;

            for (var s = 0; s < streamKeys.Count; s++)
            {
                var streamKey = streamKeys[s];
                RedisValue startAt = "0-0";
                var claimedForStream = 0;

                for (var page = 0; page < 10; page++)
                {
                    RedisAutoClaimBatch batch;
                    Dictionary<string, int> deliveryCounts;
                    try
                    {
                        batch = await db.StreamAutoClaimAsync(
                                streamKey,
                                groupName,
                                consumer.ConsumerName,
                                minIdleMs,
                                startAt,
                                count: 100)
                            .ConfigureAwait(false);

                        if (batch.DeletedIds.Length > 0)
                        {
                            consumer.DropOwnedIds(streamKey, batch.DeletedIds);
                            ClearKnownDeliveryCounts(streamKey, batch.DeletedIds);
                        }

                        if (batch.ClaimedEntries.Length == 0)
                        {
                            break;
                        }

                        deliveryCounts = await LookupDeliveryCountsAsync(
                                db,
                                streamKey,
                                groupName,
                                consumer.ConsumerName,
                                batch.ClaimedEntries)
                            .ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (bgToken.IsCancellationRequested)
                    {
                        return;
                    }
                    catch (Exception ex) when (!bgToken.IsCancellationRequested)
                    {
                        hadError = true;
                        RecordAuthFatalIfApplicable(ex);
                        RedisTransportLog.BackgroundMaintenanceStepFailed(_logger, _transportName, "claim", ex.GetType().Name);
                        break;
                    }

                    var batchMax = 0;
                    foreach (var value in deliveryCounts.Values)
                    {
                        if (value > batchMax)
                        {
                            batchMax = value;
                        }
                    }

                    for (var c = 0; c < batch.ClaimedEntries.Length; c++)
                    {
                        var entry = batch.ClaimedEntries[c];
                        var entryId = entry.Id.ToString();
                        int deliveryCount;
                        if (deliveryCounts.TryGetValue(entryId, out var dc))
                        {
                            deliveryCount = Math.Max(1, dc);
                        }
                        else
                        {
                            var prevPlusOne = _lastKnownDeliveryCounts.TryGetValue((streamKey, entryId), out var prev)
                                ? prev + 1
                                : 0;
                            var highestKnown = Math.Max(batchMax, prevPlusOne);
                            deliveryCount = highestKnown > 0 ? highestKnown : _maxDeliveryCount + 1;
                            RedisTransportLog.DeliveryCountLookupMissing(_logger, _transportName, groupName, deliveryCount);
                        }

                        RecordKnownDeliveryCount(streamKey, entryId, deliveryCount);
                        TestHooks?.OnAutoClaim?.Invoke(entryId);
                        claimedForStream++;

                        if (deliveryCount > _maxDeliveryCount)
                        {
                            consumer.TryEnqueueReclaimed(streamKey, entry, deliveryCount, deadLetterReason: "delivery-limit");
                        }
                        else
                        {
                            consumer.TryEnqueueReclaimed(streamKey, entry, deliveryCount);
                        }
                    }

                    if (batch.NextStartId.IsNullOrEmpty || batch.NextStartId == "0-0")
                    {
                        break;
                    }

                    startAt = batch.NextStartId;
                }

                if (claimedForStream > 0)
                {
                    RedisTransportLog.AutoClaimCompleted(_logger, _transportName, groupName, claimedForStream);
                }
            }
        }

        if (hadError)
        {
            Interlocked.Increment(ref _consecutiveClaimFailures);
        }
        else
        {
            Interlocked.Exchange(ref _consecutiveClaimFailures, 0);
            Interlocked.Exchange(ref _authFatalError, 0);
        }
    }

    internal async Task RunTrimOnceAsync()
    {
        if (!TryGetDatabase(out var db) || db is null)
        {
            return;
        }

        var bgToken = _backgroundCts?.Token ?? CancellationToken.None;
        var streamKeys = _knownStreamKeys.Keys.ToArray();
        var totalDeleted = 0L;
        var hadError = false;

        for (var i = 0; i < streamKeys.Length; i++)
        {
            var streamKey = streamKeys[i];
            try
            {
                var groups = await db.StreamGroupInfoAsync(streamKey).ConfigureAwait(false);
                if (groups.Length == 0)
                {
                    var deletedResult = await db.ScriptEvaluateAsync(
                            RedisStreamMath.TrimIfNoGroupsLuaScript,
                            [(RedisKey)streamKey],
                            [])
                        .ConfigureAwait(false);
                    totalDeleted += (long)deletedResult;
                    continue;
                }

                Dictionary<string, RedisPendingSummary>? pendingByGroup = null;
                for (var g = 0; g < groups.Length; g++)
                {
                    if (groups[g].PendingCount > 0)
                    {
                        pendingByGroup ??= new Dictionary<string, RedisPendingSummary>(StringComparer.Ordinal);
                        pendingByGroup[groups[g].Name] = await db.StreamPendingAsync(streamKey, groups[g].Name)
                            .ConfigureAwait(false);
                    }
                }

                var target = RedisStreamMath.ComputeTrimTarget(
                    groups,
                    pendingByGroup ?? (IReadOnlyDictionary<string, RedisPendingSummary>)new Dictionary<string, RedisPendingSummary>());

                if (target.MinId is { } minId && minId > RedisStreamId.Zero)
                {
                    var deleted = await db.StreamTrimByMinIdAsync(streamKey, minId.ToString(), useApproximateMaxLength: true)
                        .ConfigureAwait(false);
                    totalDeleted += deleted;
                }
            }
            catch (OperationCanceledException) when (bgToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception ex) when (!bgToken.IsCancellationRequested)
            {
                hadError = true;
                RecordAuthFatalIfApplicable(ex);
                RedisTransportLog.BackgroundMaintenanceStepFailed(_logger, _transportName, "trim", ex.GetType().Name);
            }
        }

        var (_, cleanupHadError) = await RunConsumerCleanupCoreAsync(TimeSpan.FromHours(1), bgToken).ConfigureAwait(false);
        if (hadError || cleanupHadError)
        {
            Interlocked.Increment(ref _consecutiveTrimFailures);
        }
        else
        {
            Interlocked.Exchange(ref _consecutiveTrimFailures, 0);
        }

        var deletedInt = (int)Math.Min(totalDeleted, int.MaxValue);
        TestHooks?.OnTrim?.Invoke(deletedInt);
        RedisTransportLog.TrimCompleted(_logger, _transportName, streamKeys.Length, deletedInt);
    }

    internal async Task<int> RunConsumerCleanupOnceAsync(TimeSpan minIdleDuration)
    {
        var bgToken = _backgroundCts?.Token ?? CancellationToken.None;
        var (deleted, _) = await RunConsumerCleanupCoreAsync(minIdleDuration, bgToken).ConfigureAwait(false);
        return deleted;
    }

    private async Task<(int Deleted, bool HadError)> RunConsumerCleanupCoreAsync(TimeSpan minIdleDuration, CancellationToken ct)
    {
        if (!TryGetDatabase(out var db) || db is null)
        {
            return (0, false);
        }

        var minIdleMs = (long)minIdleDuration.TotalMilliseconds;
        var activeNames = new HashSet<string>(
            _consumers.Keys.Select(c => c.ConsumerName),
            StringComparer.Ordinal);

        var deletedTotal = 0;
        var hadError = false;
        var streamKeys = _knownStreamKeys.Keys.ToArray();

        for (var i = 0; i < streamKeys.Length; i++)
        {
            var streamKey = streamKeys[i];
            RedisStreamGroupMetadata[] groups;
            try
            {
                groups = await db.StreamGroupInfoAsync(streamKey).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested)
            {
                return (deletedTotal, hadError);
            }
            catch (Exception ex) when (!ct.IsCancellationRequested)
            {
                hadError = true;
                RecordAuthFatalIfApplicable(ex);
                RedisTransportLog.BackgroundMaintenanceStepFailed(_logger, _transportName, "consumer-cleanup-groups", ex.GetType().Name);
                continue;
            }

            for (var g = 0; g < groups.Length; g++)
            {
                var groupName = groups[g].Name;
                RedisStreamConsumerMetadata[] consumers;
                try
                {
                    consumers = await db.StreamConsumerInfoAsync(streamKey, groupName).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    return (deletedTotal, hadError);
                }
                catch (Exception ex) when (!ct.IsCancellationRequested)
                {
                    hadError = true;
                    RecordAuthFatalIfApplicable(ex);
                    RedisTransportLog.BackgroundMaintenanceStepFailed(_logger, _transportName, "consumer-cleanup-info", ex.GetType().Name);
                    continue;
                }

                for (var c = 0; c < consumers.Length; c++)
                {
                    var consumer = consumers[c];
                    if (consumer.PendingCount != 0
                        || consumer.IdleTimeMs < minIdleMs
                        || activeNames.Contains(consumer.Name))
                    {
                        continue;
                    }

                    try
                    {
                        var result = await db.ScriptEvaluateAsync(
                                RedisStreamMath.DelConsumerLuaScript,
                                [(RedisKey)streamKey],
                                [groupName, consumer.Name])
                            .ConfigureAwait(false);

                        if ((long)result == 1)
                        {
                            deletedTotal++;
                            RedisTransportLog.IdleConsumerDeleted(_logger, _transportName, groupName);
                        }
                    }
                    catch (OperationCanceledException) when (ct.IsCancellationRequested)
                    {
                        return (deletedTotal, hadError);
                    }
                    catch (Exception ex) when (!ct.IsCancellationRequested)
                    {
                        hadError = true;
                        RecordAuthFatalIfApplicable(ex);
                        RedisTransportLog.BackgroundMaintenanceStepFailed(_logger, _transportName, "consumer-cleanup-lua", ex.GetType().Name);
                    }
                }
            }
        }

        return (deletedTotal, hadError);
    }

    private LifecycleState ReadState()
    {
        lock (_stateLock)
        {
            return _state;
        }
    }

    internal void EnsureStartedOrThrow()
    {
        var state = ReadState();
        if (state != LifecycleState.Started)
        {
            throw new InvalidOperationException($"Transport operation requires Started state (current: '{state}').");
        }
    }

    internal bool TryGetDatabase(out IRedisDatabasePort? db)
    {
        lock (_stateLock)
        {
            if (_state is not (LifecycleState.Started or LifecycleState.Stopping) || _connection is null)
            {
                db = null;
                return false;
            }

            db = _connection.GetDatabase(_database);
            return true;
        }
    }

    internal async Task EnsureEndpointGroupsAsync(EndpointDefinition endpoint, CancellationToken ct)
    {
        var db = GetDatabaseOrThrow();
        var streamKeys = BuildEndpointStreamList(endpoint);

        for (var i = 0; i < streamKeys.Count; i++)
        {
            var streamKey = streamKeys[i];
            var pair = (streamKey, endpoint.Name);
            _knownStreamKeys.TryAdd(streamKey, 0);

            if (_knownGroups.ContainsKey(pair))
            {
                continue;
            }

            try
            {
                await WaitWithTimeoutAsync(
                        db.StreamCreateConsumerGroupAsync(
                            streamKey,
                            endpoint.Name,
                            StreamPosition.NewMessages,
                            createStream: true),
                        _publishTimeout,
                        ct)
                    .ConfigureAwait(false);
                _knownGroups.TryAdd(pair, 0);
            }
            catch (Exception ex) when (IsTransientRedisException(ex))
            {
                throw new TransportUnavailableException("Redis transport unavailable while creating consumer group.");
            }
        }

        _sendRouteCache[endpoint.Name] = new CachedRouteEntry(
            Exists: true,
            ExpiresAtUtcTicks: _timeProvider.GetUtcNow().UtcTicks + PositiveRouteCacheTtl.Ticks);
    }

    internal void ReportConsumerGroupMissing(string streamKey, string endpointName) =>
        _missingGroups.TryAdd((streamKey, endpointName), 0);

    internal bool ShouldLogConsumerGroupMissing(string streamKey, string endpointName)
    {
        var key = (streamKey, endpointName);
        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;

        while (true)
        {
            if (!_missingGroupLogLastUtcTicks.TryGetValue(key, out var lastTicks))
            {
                if (_missingGroupLogLastUtcTicks.TryAdd(key, nowTicks))
                {
                    return true;
                }

                continue;
            }

            if (nowTicks - lastTicks < MissingGroupWarningCooldown.Ticks)
            {
                return false;
            }

            if (_missingGroupLogLastUtcTicks.TryUpdate(key, nowTicks, lastTicks))
            {
                return true;
            }
        }
    }

    internal void ClearConsumerGroupMissing(string streamKey, string endpointName)
    {
        var key = (streamKey, endpointName);
        if (!_missingGroups.IsEmpty)
        {
            _missingGroups.TryRemove(key, out _);
        }

        if (!_missingGroupLogLastUtcTicks.IsEmpty)
        {
            _missingGroupLogLastUtcTicks.TryRemove(key, out _);
        }
    }

    internal async Task<bool> TryRecreateConsumerGroupAsync(
        EndpointDefinition endpoint,
        string streamKey,
        CancellationToken ct)
    {
        if (!TryGetDatabase(out var db) || db is null)
        {
            return false;
        }

        if (_provisionedEndpoints.TryGetValue(endpoint.Name, out var existingContracts)
            && !RedisEndpointProvisioner.SameContractSet(existingContracts, endpoint.MessageTypes))
        {
            return false;
        }

        var pair = (streamKey, endpoint.Name);
        _knownGroups.TryRemove(pair, out _);

        try
        {
            await WaitWithTimeoutAsync(
                    db.StreamCreateConsumerGroupAsync(
                        streamKey,
                        endpoint.Name,
                        StreamPosition.NewMessages,
                        createStream: true),
                    _publishTimeout,
                    ct)
                .ConfigureAwait(false);
            _knownGroups.TryAdd(pair, 0);
            _knownStreamKeys.TryAdd(streamKey, 0);
            _sendRouteCache[endpoint.Name] = new CachedRouteEntry(
                Exists: true,
                ExpiresAtUtcTicks: _timeProvider.GetUtcNow().UtcTicks + PositiveRouteCacheTtl.Ticks);
            return true;
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception ex)
        {
            RedisTransportLog.ConsumerGroupRecreateFailed(_logger, _transportName, endpoint.Name, ex.GetType().Name);
            return false;
        }
    }

    internal void ClearKnownDeliveryCount(string streamKey, string entryId)
    {
        if (!_lastKnownDeliveryCounts.IsEmpty)
        {
            _lastKnownDeliveryCounts.TryRemove((streamKey, entryId), out _);
        }
    }

    private void ClearKnownDeliveryCounts(string streamKey, IReadOnlyCollection<RedisValue> ids)
    {
        if (_lastKnownDeliveryCounts.IsEmpty)
        {
            return;
        }

        foreach (var id in ids)
        {
            _lastKnownDeliveryCounts.TryRemove((streamKey, id.ToString()), out _);
        }
    }

    private void RecordKnownDeliveryCount(string streamKey, string entryId, int deliveryCount)
    {
        if (_lastKnownDeliveryCounts.Count >= MaxKnownDeliveryCountCache
            && !_lastKnownDeliveryCounts.ContainsKey((streamKey, entryId)))
        {
            _lastKnownDeliveryCounts.Clear();
        }

        _lastKnownDeliveryCounts[(streamKey, entryId)] = deliveryCount;
    }

    private void RecordAuthFatalIfApplicable(Exception ex)
    {
        if (ex is RedisServerException { Kind: RedisErrorKind.NoAuth or RedisErrorKind.WrongPass })
        {
            Interlocked.Exchange(ref _authFatalError, 1);
        }
    }

    internal void UnregisterConsumer(RedisTransportConsumer consumer)
    {
        _consumers.TryRemove(consumer, out _);
    }

    internal void IncrementDlqBlocked() => Interlocked.Increment(ref _dlqBlockedCount);

    internal void DecrementDlqBlocked() => Interlocked.Decrement(ref _dlqBlockedCount);

    private IRedisDatabasePort GetDatabaseOrThrow()
    {
        EnsureStartedOrThrow();
        if (!TryGetDatabase(out var db) || db is null)
        {
            throw new TransportUnavailableException("Redis connection is not established yet.");
        }

        return db;
    }

    private List<string> BuildEndpointStreamList(EndpointDefinition endpoint)
    {
        var keys = new List<string>(1 + (endpoint.MessageTypes?.Count ?? 0))
        {
            RedisValidation.FormatEndpointStreamKey(_keyPrefix, endpoint.Name),
        };

        if (endpoint.MessageTypes is not null)
        {
            for (var i = 0; i < endpoint.MessageTypes.Count; i++)
            {
                keys.Add(RedisValidation.FormatContractStreamKey(_keyPrefix, endpoint.MessageTypes[i]));
            }
        }

        return keys;
    }

    private async Task<bool> TryEstablishConnectionAndProbeAsync(
        ResolvedRedisSecurity? resolvedSecurity,
        CancellationToken cancellationToken)
    {
        await _connectGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_connection is not null)
            {
                return true;
            }

            var mainOptions = RedisValidation.BuildConfigurationOptions(
                _endpoints,
                resolvedSecurity,
                _database,
                _clientName,
                _connectTimeout,
                _publishTimeout,
                allowAdmin: false);

            IRedisConnectionPort? mux = null;
            try
            {
                using var timeoutCts = new CancellationTokenSource(_connectTimeout, _timeProvider);
                using var connectCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCts.Token);

                mux = await _portFactory.ConnectAsync(mainOptions, connectCts.Token).ConfigureAwait(false);
                var db = mux.GetDatabase(_database);
                await WaitWithTimeoutAsync(db.PingAsync(), _connectTimeout, cancellationToken).ConfigureAwait(false);

                Volatile.Write(ref _pingHealthy, 1);
                Volatile.Write(ref _lastSuccessfulPingTicks, _timeProvider.GetUtcNow().UtcTicks);

                lock (_stateLock)
                {
                    _connection = mux;
                    mux = null;
                }

                RedisTransportLog.ConnectionStateChanged(_logger, _transportName, "connected");
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                if (mux is not null)
                {
                    await mux.DisposeAsync().ConfigureAwait(false);
                }

                throw;
            }
            catch (Exception)
            {
                if (mux is not null)
                {
                    await mux.DisposeAsync().ConfigureAwait(false);
                }

                return false;
            }

            await ProbeEvictionPolicyWithShortLivedAdminAsync(resolvedSecurity, cancellationToken).ConfigureAwait(false);
            return true;
        }
        finally
        {
            _connectGate.Release();
        }
    }

    private async Task ProbeEvictionPolicyWithShortLivedAdminAsync(
        ResolvedRedisSecurity? resolvedSecurity,
        CancellationToken cancellationToken)
    {
        IRedisConnectionPort? adminMux = null;
        try
        {
            var adminOptions = RedisValidation.BuildConfigurationOptions(
                _endpoints,
                resolvedSecurity,
                _database,
                _clientName,
                _connectTimeout,
                _publishTimeout,
                allowAdmin: true);

            using var timeoutCts = new CancellationTokenSource(_connectTimeout, _timeProvider);
            using var probeCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCts.Token);

            adminMux = await _portFactory.ConnectAsync(adminOptions, probeCts.Token).ConfigureAwait(false);
            string? policy = null;

            foreach (var server in adminMux.GetServers())
            {
                var groups = await WaitWithTimeoutAsync(server.InfoAsync("memory"), _connectTimeout, cancellationToken)
                    .ConfigureAwait(false);
                for (var g = 0; g < groups.Length; g++)
                {
                    foreach (var kv in groups[g])
                    {
                        if (string.Equals(kv.Key, "maxmemory_policy", StringComparison.OrdinalIgnoreCase))
                        {
                            policy = kv.Value;
                            break;
                        }
                    }

                    if (policy is not null)
                    {
                        break;
                    }
                }

                if (policy is not null)
                {
                    break;
                }
            }

            if (string.Equals(policy, "noeviction", StringComparison.OrdinalIgnoreCase))
            {
                Volatile.Write(ref _evictionState, (int)EvictionPolicyState.Safe);
            }
            else if (!string.IsNullOrEmpty(policy))
            {
                Volatile.Write(ref _evictionState, (int)EvictionPolicyState.Unsafe);
                RedisTransportLog.EvictionPolicyUnsafe(_logger, _transportName, RedisTransportLog.SanitizeForLog(policy));
            }
            else
            {
                Volatile.Write(ref _evictionState, (int)EvictionPolicyState.Unknown);
                RedisTransportLog.EvictionPolicyUnknown(_logger, _transportName, "maxmemory_policy-missing");
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            Volatile.Write(ref _evictionState, (int)EvictionPolicyState.Unknown);
        }
        catch (Exception ex)
        {
            Volatile.Write(ref _evictionState, (int)EvictionPolicyState.Unknown);
            RedisTransportLog.EvictionPolicyUnknown(_logger, _transportName, ex.GetType().Name);
        }
        finally
        {
            if (adminMux is not null)
            {
                await adminMux.DisposeAsync().ConfigureAwait(false);
            }
        }
    }

    private async Task RunBackgroundMaintenanceAsync(ResolvedRedisSecurity? resolvedSecurity, CancellationToken ct)
    {
        var heartbeatInterval = TimeSpan.FromTicks(Math.Max(TimeSpan.FromMilliseconds(200).Ticks, _claimIdleTime.Ticks / 3));
        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
        var nextHeartbeatTicks = nowTicks + heartbeatInterval.Ticks;
        var nextClaimTicks = nowTicks + _claimInterval.Ticks;
        var nextTrimTicks = _trimInterval > TimeSpan.Zero ? nowTicks + _trimInterval.Ticks : long.MaxValue;
        var nextHealthTicks = nowTicks + _healthInterval.Ticks;

        while (!ct.IsCancellationRequested)
        {
            if (_connection is null)
            {
                await ExecuteMaintenanceStepAsync(
                        "connect",
                        () => TryEstablishConnectionAndProbeAsync(resolvedSecurity, ct),
                        ct)
                    .ConfigureAwait(false);
                if (ct.IsCancellationRequested)
                {
                    break;
                }

                if (_connection is null)
                {
                    await DelayQuietlyAsync(TimeSpan.FromMilliseconds(500), ct).ConfigureAwait(false);
                    continue;
                }

                nowTicks = _timeProvider.GetUtcNow().UtcTicks;
                nextHeartbeatTicks = nowTicks + heartbeatInterval.Ticks;
                nextClaimTicks = nowTicks + _claimInterval.Ticks;
                nextTrimTicks = _trimInterval > TimeSpan.Zero ? nowTicks + _trimInterval.Ticks : long.MaxValue;
                nextHealthTicks = nowTicks + _healthInterval.Ticks;
            }

            nowTicks = _timeProvider.GetUtcNow().UtcTicks;
            var nextDueTicks = Math.Min(Math.Min(nextHeartbeatTicks, nextClaimTicks), Math.Min(nextTrimTicks, nextHealthTicks));
            if (nextDueTicks > nowTicks)
            {
                var delay = TimeSpan.FromTicks(Math.Min(nextDueTicks - nowTicks, TimeSpan.FromSeconds(1).Ticks));
                await DelayQuietlyAsync(delay, ct).ConfigureAwait(false);
                if (ct.IsCancellationRequested)
                {
                    break;
                }

                nowTicks = _timeProvider.GetUtcNow().UtcTicks;
            }

            if (nowTicks >= nextHeartbeatTicks)
            {
                nextHeartbeatTicks = nowTicks + heartbeatInterval.Ticks;
                await ExecuteMaintenanceStepAsync("heartbeat", RunHeartbeatOnceAsync, ct).ConfigureAwait(false);
            }

            if (nowTicks >= nextClaimTicks)
            {
                nextClaimTicks = nowTicks + _claimInterval.Ticks;
                await ExecuteMaintenanceStepAsync("claim", RunClaimOnceAsync, ct).ConfigureAwait(false);
            }

            if (nowTicks >= nextTrimTicks && _trimInterval > TimeSpan.Zero)
            {
                nextTrimTicks = nowTicks + _trimInterval.Ticks;
                await ExecuteMaintenanceStepAsync("trim", RunTrimOnceAsync, ct).ConfigureAwait(false);
            }

            if (nowTicks >= nextHealthTicks)
            {
                nextHealthTicks = nowTicks + _healthInterval.Ticks;
                await ExecuteMaintenanceStepAsync("health-ping", RunHealthPingOnceAsync, ct).ConfigureAwait(false);
            }
        }
    }

    private async Task ExecuteMaintenanceStepAsync(string stepName, Func<Task> step, CancellationToken ct)
    {
        try
        {
            await step().ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Normal shutdown transition.
        }
        catch (Exception ex) when (!ct.IsCancellationRequested)
        {
            RecordAuthFatalIfApplicable(ex);
            RedisTransportLog.BackgroundMaintenanceStepFailed(_logger, _transportName, stepName, ex.GetType().Name);
        }
    }

    internal async Task RunHeartbeatOnceAsync()
    {
        if (!TryGetDatabase(out var db) || db is null)
        {
            return;
        }

        var bgToken = _backgroundCts?.Token ?? CancellationToken.None;
        var consumers = _consumers.Keys.ToArray();
        var hadError = false;

        for (var i = 0; i < consumers.Length; i++)
        {
            var consumer = consumers[i];
            if (!consumer.IsRunning)
            {
                continue;
            }

            var byStream = consumer.SnapshotOwnedIdsByStream();
            if (byStream.Count == 0)
            {
                continue;
            }

            foreach (var (streamKey, ids) in byStream)
            {
                for (var offset = 0; offset < ids.Count; offset += MaxClaimBatchIds)
                {
                    var len = Math.Min(MaxClaimBatchIds, ids.Count - offset);
                    var chunk = new RedisValue[len];
                    for (var k = 0; k < len; k++)
                    {
                        chunk[k] = ids[offset + k];
                    }

                    try
                    {
                        // Heartbeat XCLAIM only for IDs still visible in our own consumer PEL (R10-4).
                        var (minId, maxId) = GetMinMaxStreamIds(chunk);
                        var queryLimit = Math.Max(chunk.Length * 2, 200);
                        var pelEntries = await db.StreamPendingMessagesAsync(
                                streamKey,
                                consumer.Endpoint.Name,
                                queryLimit,
                                consumer.ConsumerName,
                                minId,
                                maxId)
                            .ConfigureAwait(false);

                        var ownedInPel = new HashSet<string>(pelEntries.Length, StringComparer.Ordinal);
                        for (var p = 0; p < pelEntries.Length; p++)
                        {
                            ownedInPel.Add(pelEntries[p].MessageId.ToString());
                        }

                        if (pelEntries.Length >= queryLimit)
                        {
                            for (var k = 0; k < chunk.Length; k++)
                            {
                                var idStr = chunk[k].ToString();
                                if (ownedInPel.Contains(idStr))
                                {
                                    continue;
                                }

                                var perId = await db.StreamPendingMessagesAsync(
                                        streamKey,
                                        consumer.Endpoint.Name,
                                        1,
                                        consumer.ConsumerName,
                                        chunk[k],
                                        chunk[k])
                                    .ConfigureAwait(false);
                                if (perId.Length > 0)
                                {
                                    ownedInPel.Add(idStr);
                                }
                            }
                        }

                        var stillMine = new List<RedisValue>(chunk.Length);
                        var lost = new List<RedisValue>();
                        for (var k = 0; k < chunk.Length; k++)
                        {
                            if (ownedInPel.Contains(chunk[k].ToString()))
                            {
                                stillMine.Add(chunk[k]);
                            }
                            else
                            {
                                lost.Add(chunk[k]);
                            }
                        }

                        if (lost.Count > 0)
                        {
                            consumer.DropOwnedIds(streamKey, lost);
                            ClearKnownDeliveryCounts(streamKey, lost);
                        }

                        if (stillMine.Count == 0)
                        {
                            continue;
                        }

                        var stillMineArray = stillMine.ToArray();
                        var claimed = await db.StreamClaimIdsOnlyAsync(
                                streamKey,
                                consumer.Endpoint.Name,
                                consumer.ConsumerName,
                                minIdleTimeInMs: 0,
                                stillMineArray)
                            .ConfigureAwait(false);

                        TestHooks?.OnHeartbeat?.Invoke(streamKey);

                        if (claimed.Length < stillMineArray.Length)
                        {
                            var claimedSet = new HashSet<RedisValue>(claimed);
                            var missing = stillMineArray.Where(id => !claimedSet.Contains(id)).ToArray();
                            if (missing.Length > 0)
                            {
                                consumer.DropOwnedIds(streamKey, missing);
                                ClearKnownDeliveryCounts(streamKey, missing);
                            }
                        }
                    }
                    catch (OperationCanceledException) when (bgToken.IsCancellationRequested)
                    {
                        return;
                    }
                    catch (Exception ex) when (!bgToken.IsCancellationRequested)
                    {
                        hadError = true;
                        RecordAuthFatalIfApplicable(ex);
                        RedisTransportLog.BackgroundMaintenanceStepFailed(_logger, _transportName, "heartbeat", ex.GetType().Name);
                        break;
                    }
                }
            }
        }

        if (hadError)
        {
            Interlocked.Increment(ref _consecutiveHeartbeatFailures);
        }
        else
        {
            Interlocked.Exchange(ref _consecutiveHeartbeatFailures, 0);
        }
    }

    private async Task RunHealthPingOnceAsync()
    {
        if (!TryGetDatabase(out var db) || db is null)
        {
            Volatile.Write(ref _pingHealthy, 0);
            return;
        }

        try
        {
            var stopToken = _backgroundCts?.Token ?? CancellationToken.None;
            _ = await WaitWithTimeoutAsync(db.PingAsync(), _publishTimeout, stopToken).ConfigureAwait(false);
            Volatile.Write(ref _pingHealthy, 1);
            Volatile.Write(ref _lastSuccessfulPingTicks, _timeProvider.GetUtcNow().UtcTicks);
            Interlocked.Exchange(ref _authFatalError, 0);
        }
        catch (Exception ex)
        {
            Volatile.Write(ref _pingHealthy, 0);
            RecordAuthFatalIfApplicable(ex);
            RedisTransportLog.HealthPingFailed(_logger, _transportName, ex.GetType().Name);
        }
    }

    private static async Task<Dictionary<string, int>> LookupDeliveryCountsAsync(
        IRedisDatabasePort db,
        string streamKey,
        string groupName,
        string consumerName,
        StreamEntry[] claimedEntries)
    {
        var counts = new Dictionary<string, int>(claimedEntries.Length, StringComparer.Ordinal);
        if (claimedEntries.Length == 0)
        {
            return counts;
        }

        var (minId, maxId) = GetMinMaxEntryIds(claimedEntries);
        var queryCount = Math.Max(claimedEntries.Length * 2, 100);
        var pending = await db.StreamPendingMessagesAsync(
                streamKey,
                groupName,
                queryCount,
                consumerName,
                minId,
                maxId)
            .ConfigureAwait(false);

        for (var i = 0; i < pending.Length; i++)
        {
            counts[pending[i].MessageId.ToString()] = pending[i].DeliveryCount;
        }

        for (var i = 0; i < claimedEntries.Length; i++)
        {
            var entryId = claimedEntries[i].Id;
            var entryIdStr = entryId.ToString();
            if (counts.ContainsKey(entryIdStr))
            {
                continue;
            }

            var perId = await db.StreamPendingMessagesAsync(
                    streamKey,
                    groupName,
                    1,
                    consumerName,
                    entryId,
                    entryId)
                .ConfigureAwait(false);

            if (perId.Length > 0)
            {
                counts[entryIdStr] = perId[0].DeliveryCount;
            }
        }

        return counts;
    }

    private static (RedisValue MinId, RedisValue MaxId) GetMinMaxEntryIds(StreamEntry[] entries)
    {
        var ids = new RedisValue[entries.Length];
        for (var i = 0; i < entries.Length; i++)
        {
            ids[i] = entries[i].Id;
        }

        return GetMinMaxStreamIds(ids);
    }

    private static (RedisValue MinId, RedisValue MaxId) GetMinMaxStreamIds(RedisValue[] ids)
    {
        var minValue = ids[0];
        var maxValue = ids[0];
        var hasParsed = RedisStreamId.TryParse(minValue.ToString(), out var minParsed);
        var maxParsed = minParsed;

        for (var i = 1; i < ids.Length; i++)
        {
            var current = ids[i];
            if (hasParsed && RedisStreamId.TryParse(current.ToString(), out var currentParsed))
            {
                if (currentParsed < minParsed)
                {
                    minParsed = currentParsed;
                    minValue = current;
                }

                if (currentParsed > maxParsed)
                {
                    maxParsed = currentParsed;
                    maxValue = current;
                }
            }
            else
            {
                hasParsed = false;
                if (string.CompareOrdinal(current.ToString(), minValue.ToString()) < 0)
                {
                    minValue = current;
                }

                if (string.CompareOrdinal(current.ToString(), maxValue.ToString()) > 0)
                {
                    maxValue = current;
                }
            }
        }

        return (minValue, maxValue);
    }

    private async Task<bool> CheckEndpointRouteExistsAsync(
        IRedisDatabasePort db,
        string endpointName,
        string endpointStreamKey,
        CancellationToken cancellationToken)
    {
        var nowTicks = _timeProvider.GetUtcNow().UtcTicks;
        if (_sendRouteCache.TryGetValue(endpointName, out var cached) && nowTicks < cached.ExpiresAtUtcTicks)
        {
            return cached.Exists;
        }

        RedisStreamGroupMetadata[] groups;
        try
        {
            groups = await WaitWithTimeoutAsync(
                    db.StreamGroupInfoAsync(endpointStreamKey),
                    _publishTimeout,
                    cancellationToken)
                .ConfigureAwait(false);
        }
        catch (Exception ex) when (IsTransientRedisException(ex))
        {
            throw new TransportUnavailableException("Redis transport unavailable while checking destination endpoint route.");
        }

        var exists = false;
        for (var i = 0; i < groups.Length; i++)
        {
            if (string.Equals(groups[i].Name, endpointName, StringComparison.Ordinal))
            {
                exists = true;
                break;
            }
        }

        var ttl = exists ? PositiveRouteCacheTtl.Ticks : NegativeRouteCacheTtl.Ticks;
        _sendRouteCache[endpointName] = new CachedRouteEntry(exists, _timeProvider.GetUtcNow().UtcTicks + ttl);
        return exists;
    }

    private void EnsureConfigurableLocked()
    {
        if (_state != LifecycleState.Created)
        {
            throw new InvalidOperationException("RedisTransport options cannot be modified after Start has been called.");
        }
    }

    private async Task DelayQuietlyAsync(TimeSpan delay, CancellationToken ct)
    {
        try
        {
            await Task.Delay(delay, _timeProvider, ct).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (ct.IsCancellationRequested)
        {
            // Normal shutdown.
        }
    }

    private async Task WaitWithTimeoutAsync(Task task, TimeSpan timeout, CancellationToken cancellationToken)
    {
        if (task.IsCompleted)
        {
            await task.ConfigureAwait(false);
            return;
        }

        using var timeoutCts = new CancellationTokenSource(timeout, _timeProvider);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCts.Token);
        try
        {
            await task.WaitAsync(linked.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException("Redis command exceeded configured timeout.");
        }
    }

    private async Task<T> WaitWithTimeoutAsync<T>(Task<T> task, TimeSpan timeout, CancellationToken cancellationToken)
    {
        if (task.IsCompleted)
        {
            return await task.ConfigureAwait(false);
        }

        using var timeoutCts = new CancellationTokenSource(timeout, _timeProvider);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCts.Token);
        try
        {
            return await task.WaitAsync(linked.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException("Redis command exceeded configured timeout.");
        }
    }

    private static bool IsTransientRedisException(Exception ex) =>
        ex is RedisConnectionException
        or RedisTimeoutException
        or TimeoutException
        or ObjectDisposedException
        or RedisCommandException
        || (ex is RedisServerException serverEx && IsTransientServerError(serverEx));

    private static bool IsTransientServerError(RedisServerException ex)
    {
        if (ex.Kind is RedisErrorKind.Loading
            or RedisErrorKind.ReadOnly
            or RedisErrorKind.ClusterDown
            or RedisErrorKind.MasterDown
            or RedisErrorKind.TryAgain
            or RedisErrorKind.Busy
            or RedisErrorKind.NoReplicas
            or RedisErrorKind.MaxClients
            or RedisErrorKind.OutOfMemory
            or RedisErrorKind.ConnectionFault
            or RedisErrorKind.Timeout)
        {
            return true;
        }

        if (ex.Kind is RedisErrorKind.Unknown or RedisErrorKind.None)
        {
            var msg = ex.Message;
            return msg.Contains("LOADING", StringComparison.OrdinalIgnoreCase)
                || msg.Contains("READONLY", StringComparison.OrdinalIgnoreCase)
                || msg.Contains("TRYAGAIN", StringComparison.OrdinalIgnoreCase)
                || msg.Contains("CLUSTERDOWN", StringComparison.OrdinalIgnoreCase)
                || msg.Contains("MASTERDOWN", StringComparison.OrdinalIgnoreCase)
                || msg.Contains("BUSY", StringComparison.OrdinalIgnoreCase)
                || msg.Contains("OOM", StringComparison.OrdinalIgnoreCase);
        }

        return false;
    }

    private enum LifecycleState
    {
        Created = 0,
        Starting = 1,
        Started = 2,
        Stopping = 3,
        Stopped = 4,
        Disposed = 5,
    }

    private enum EvictionPolicyState
    {
        Unknown = 0,
        Safe = 1,
        Unsafe = 2,
    }

    private readonly record struct CachedRouteEntry(bool Exists, long ExpiresAtUtcTicks);

    private sealed class RedisTransportPublisher(RedisTransport owner) : ITransportPublisher, ITransportBatchPublisher
    {
        public async Task<TransportPublishResult> Publish(MessageEnvelope envelope, CancellationToken cancellationToken = default)
        {
            owner.EnsureStartedOrThrow();
            var maxPayloadBytes = owner.Capabilities.MaxPayloadBytes ?? 0;
            RedisValidation.ValidateOutgoingEnvelope(envelope, owner._maxMessageBytes, maxPayloadBytes);

            var streamKey = RedisValidation.FormatContractStreamKey(
                owner._keyPrefix,
                new MessageContractId(envelope.MessageType, envelope.SchemaVersion));
            var entries = RedisEnvelopeMapper.ToStreamEntries(envelope);

            Interlocked.Increment(ref owner._inFlightPublishCount);
            try
            {
                owner.EnsureStartedOrThrow();
                var db = owner.GetDatabaseOrThrow();
                _ = await owner.WaitWithTimeoutAsync(
                        db.StreamAddAsync(streamKey, entries),
                        owner._publishTimeout,
                        cancellationToken)
                    .ConfigureAwait(false);

                owner._knownStreamKeys.TryAdd(streamKey, 0);
                return new TransportPublishResult(Confirmed: true, Routed: true);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex) when (IsTransientRedisException(ex))
            {
                throw new TransportUnavailableException("Redis transport unavailable during Publish.");
            }
            finally
            {
                Interlocked.Decrement(ref owner._inFlightPublishCount);
            }
        }

        public async Task<TransportPublishResult> Send(
            MessageEnvelope envelope,
            string destination,
            CancellationToken cancellationToken = default)
        {
            owner.EnsureStartedOrThrow();
            RedisValidation.ValidateEndpointNameForKey(destination);
            var maxPayloadBytes = owner.Capabilities.MaxPayloadBytes ?? 0;
            RedisValidation.ValidateOutgoingEnvelope(envelope, owner._maxMessageBytes, maxPayloadBytes);

            var streamKey = RedisValidation.FormatEndpointStreamKey(owner._keyPrefix, destination);
            var entries = RedisEnvelopeMapper.ToStreamEntries(envelope);

            Interlocked.Increment(ref owner._inFlightPublishCount);
            try
            {
                owner.EnsureStartedOrThrow();
                var db = owner.GetDatabaseOrThrow();
                var exists = await owner.CheckEndpointRouteExistsAsync(db, destination, streamKey, cancellationToken)
                    .ConfigureAwait(false);

                if (!exists)
                {
                    return new TransportPublishResult(Confirmed: true, Routed: false, Reason: "Destination endpoint group not found.");
                }

                _ = await owner.WaitWithTimeoutAsync(
                        db.StreamAddAsync(streamKey, entries),
                        owner._publishTimeout,
                        cancellationToken)
                    .ConfigureAwait(false);

                owner._knownStreamKeys.TryAdd(streamKey, 0);
                return new TransportPublishResult(Confirmed: true, Routed: true);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex) when (IsTransientRedisException(ex))
            {
                throw new TransportUnavailableException("Redis transport unavailable during Send.");
            }
            finally
            {
                Interlocked.Decrement(ref owner._inFlightPublishCount);
            }
        }

        public async Task<IReadOnlyList<TransportBatchResult>> PublishBatch(
            IReadOnlyList<TransportBatchItem> items,
            CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(items);
            if (items.Count > TransportBatch.MaxItems)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(items),
                    items.Count,
                    $"PublishBatch item count ({items.Count}) exceeds TransportBatch.MaxItems ({TransportBatch.MaxItems}).");
            }

            owner.EnsureStartedOrThrow();
            if (items.Count == 0)
            {
                return [];
            }

            var results = new TransportBatchResult[items.Count];
            var pendingWrites = new List<(int Index, RedisKey StreamKey, NameValueEntry[] Entries)>(items.Count);
            var maxPayloadBytes = owner.Capabilities.MaxPayloadBytes ?? 0;

            Interlocked.Increment(ref owner._inFlightPublishCount);
            try
            {
                owner.EnsureStartedOrThrow();
                var db = owner.GetDatabaseOrThrow();

                for (var i = 0; i < items.Count; i++)
                {
                    var item = items[i];
                    try
                    {
                        RedisValidation.ValidateOutgoingEnvelope(item.Envelope, owner._maxMessageBytes, maxPayloadBytes);

                        string streamKey;
                        if (item.Destination is null)
                        {
                            streamKey = RedisValidation.FormatContractStreamKey(
                                owner._keyPrefix,
                                new MessageContractId(item.Envelope.MessageType, item.Envelope.SchemaVersion));
                        }
                        else
                        {
                            RedisValidation.ValidateEndpointNameForKey(item.Destination);
                            streamKey = RedisValidation.FormatEndpointStreamKey(owner._keyPrefix, item.Destination);
                            var exists = await owner.CheckEndpointRouteExistsAsync(db, item.Destination, streamKey, cancellationToken)
                                .ConfigureAwait(false);

                            if (!exists)
                            {
                                results[i] = new TransportBatchResult(
                                    new TransportPublishResult(Confirmed: true, Routed: false, Reason: "Destination endpoint group not found."));
                                continue;
                            }
                        }

                        var wireEntries = RedisEnvelopeMapper.ToStreamEntries(item.Envelope);
                        pendingWrites.Add((i, (RedisKey)streamKey, wireEntries));
                    }
                    catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                    {
                        throw;
                    }
                    catch (Exception ex)
                    {
                        results[i] = new TransportBatchResult(
                            IsTransientRedisException(ex)
                                ? new TransportUnavailableException("Redis transport unavailable during PublishBatch.")
                                : ex);
                    }
                }

                if (pendingWrites.Count > 0)
                {
                    var batchPayload = new (RedisKey Key, NameValueEntry[] Entries)[pendingWrites.Count];
                    for (var w = 0; w < pendingWrites.Count; w++)
                    {
                        batchPayload[w] = (pendingWrites[w].StreamKey, pendingWrites[w].Entries);
                    }

                    try
                    {
                        var writeResults = await owner.WaitWithTimeoutAsync(
                                db.StreamAddBatchAsync(batchPayload),
                                owner._publishTimeout,
                                cancellationToken)
                            .ConfigureAwait(false);

                        for (var w = 0; w < pendingWrites.Count; w++)
                        {
                            var idx = pendingWrites[w].Index;
                            var writeResult = writeResults[w];
                            if (writeResult.Error is null)
                            {
                                var keyStr = pendingWrites[w].StreamKey.ToString();
                                owner._knownStreamKeys.TryAdd(keyStr, 0);
                                results[idx] = new TransportBatchResult(new TransportPublishResult(Confirmed: true, Routed: true));
                            }
                            else
                            {
                                var mappedEx = IsTransientRedisException(writeResult.Error)
                                    ? new TransportUnavailableException("Redis transport unavailable during PublishBatch.")
                                    : writeResult.Error;
                                results[idx] = new TransportBatchResult(mappedEx);
                            }
                        }
                    }
                    catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                    {
                        throw;
                    }
                    catch (Exception ex)
                    {
                        var mappedEx = IsTransientRedisException(ex)
                            ? new TransportUnavailableException("Redis transport unavailable during PublishBatch.")
                            : ex;
                        for (var w = 0; w < pendingWrites.Count; w++)
                        {
                            results[pendingWrites[w].Index] = new TransportBatchResult(mappedEx);
                        }
                    }
                }

                return results;
            }
            finally
            {
                Interlocked.Decrement(ref owner._inFlightPublishCount);
            }
        }
    }

    private sealed class RedisEndpointProvisioner(RedisTransport owner) : IEndpointProvisioner
    {
        public async Task Provision(EndpointDefinition endpoint, CancellationToken cancellationToken = default)
        {
            owner.EnsureStartedOrThrow();
            var validated = RedisValidation.ValidateEndpoint(endpoint, owner._transportName, owner._keyPrefix);

            if (owner._provisionedEndpoints.TryGetValue(validated.Name, out var existingContracts))
            {
                if (!SameContractSet(existingContracts, validated.MessageTypes))
                {
                    throw new InvalidOperationException(
                        $"Endpoint '{validated.Name}' was already provisioned with a different contract set.");
                }

                await owner.EnsureEndpointGroupsAsync(validated, cancellationToken).ConfigureAwait(false);
                return;
            }

            await owner.EnsureEndpointGroupsAsync(validated, cancellationToken).ConfigureAwait(false);
            owner._provisionedEndpoints.TryAdd(validated.Name, validated.MessageTypes is null ? [] : [.. validated.MessageTypes]);
        }

        internal static bool SameContractSet(
            IReadOnlyList<MessageContractId> first,
            IReadOnlyList<MessageContractId>? second)
        {
            var left = new HashSet<MessageContractId>(first);
            var right = second is null ? [] : new HashSet<MessageContractId>(second);
            return left.SetEquals(right);
        }
    }
}
