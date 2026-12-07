using System.Collections.Concurrent;
using System.ComponentModel;
using System.IO;
using System.Net.Security;
using System.Net.Sockets;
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
/// If a dead-letter republish times out after the broker has already accepted the message, the fallback
/// <c>basic.reject(requeue: false)</c> may route a second copy via broker DLX (at-least-once).
/// </para>
/// <para>
/// <b>Topology &amp; quorum delivery limits:</b> Provisioning an endpoint declares a durable quorum queue and binds it to durable fanout exchanges
/// named <c>aster.&lt;name&gt;.v&lt;version&gt;</c>. Re-provisioning the same endpoint name with the same contract set is idempotent;
/// existing bindings on the broker are never deleted automatically. On <see cref="Stop"/> the broker subscriptions of all consumers are
/// cancelled first (<c>basic.cancel</c>, concurrently, with an internal timeout independent of the caller's token); prefetched deliveries
/// that were not started are left unacknowledged and requeued once by the broker when the consumer channel closes, and in-flight
/// handlers abandoned by a cancelled stop are requeued once. Each such return increments RabbitMQ's quorum <c>x-delivery-count</c>.
/// RabbitMQ 4.x quorum queues apply a <b>default <c>delivery-limit</c> of 20</b> (configurable via policy or the
/// <c>x-delivery-limit</c> argument); a message exceeding it is dead-lettered by the broker, so size the limit to account for
/// expected shutdown abandons and crash redeliveries.
/// </para>
/// <para>
/// <b>Oversized messages &amp; prefetch memory planning:</b> <c>RabbitMQ.Client</c> 7.x assembles and buffers whole
/// message bodies in an unbounded client dispatcher queue before ASTER checks <see cref="MaxMessageBytes"/>; once
/// delivered to ASTER, a message larger than <see cref="MaxMessageBytes"/> is not copied again and is rejected
/// without requeue so the broker dead-letter exchange routes the original payload intact to the endpoint's dead-letter queue
/// (reason recorded in broker <c>x-death</c>). Because <see cref="MaxMessageBytes"/> does not bound pre-handler
/// client buffering, automatic prefetch (<see cref="EndpointDefinition.PrefetchCount"/> == <see langword="null"/>) is
/// count-bounded by default (like the ASTER-managed part of Kafka and Redis; note <c>librdkafka</c> also enforces its own
/// <c>queued.max.messages.kbytes</c> byte cap) with <see cref="ConsumerPrefetchMemoryBudgetBytes"/> defaulting to
/// <see langword="null"/> (disabled). Worst-case client buffering per endpoint is approximately
/// <c>effectivePrefetch * min(broker max_message_size, actual message size)</c> — up to <c>1024 * broker max_message_size</c>
/// at defaults (e.g., 16 GiB/endpoint at RabbitMQ 4.x's 16 MiB <c>max_message_size</c>). To cap buffering, set an explicit
/// <see cref="EndpointDefinition.PrefetchCount"/> or opt into <see cref="ConsumerPrefetchMemoryBudgetBytes"/> (which acts as
/// a hard byte bound only when the broker's <c>max_message_size &lt;= MaxMessageBytes</c>).
/// </para>
/// </summary>
public sealed partial class RabbitMqTransport : IMessageTransport, ITransportRedeliveryScheduler, IDeadLetterQueueAdmin, ITransportHealthProbe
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

    private const int MinPublisherChannelCount = 1;
    private const int DefaultMaxPublisherChannelCount = 16;
    private const int MaxPublisherChannelCount = 128;
    private const int MinMaxInFlightPublishesPerChannel = 1;
    private const int DefaultMaxInFlightPublishesPerChannel = 128;
    private const int MaxMaxInFlightPublishesPerChannel = 4096;
    private const int DeadLetterChannelCount = 2;
    private const int MinConsumerAckBatchSize = 1;
    private const int MaxConsumerAckBatchSize = 4096;
    private const string PrefetchSourceExplicit = "Explicit";
    private const string PrefetchSourceAuto = "Auto";
    private const string PrefetchSourceAutoBudgetCapped = "AutoBudgetCapped";
    internal const string PublishConfirmTimeoutMessage = "RabbitMQ publish confirm timed out.";

    private static readonly TimeSpan MaxConnectRetryDelay = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan MaxConsumerAckFlushInterval = TimeSpan.FromSeconds(30);
    private static readonly TimeSpan InitialProvisionRetryDelay = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan ChannelCloseTimeout = TimeSpan.FromSeconds(2);
    private static readonly TimeSpan ConnectionCloseTimeout = TimeSpan.FromSeconds(3);
    private static readonly TimeSpan DefaultMinimumConsumerPauseDuration = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan DefaultMaximumConsumerPauseDuration = TimeSpan.FromSeconds(8);
    private static readonly TimeSpan DefaultFlapResetWindow = TimeSpan.FromSeconds(10);
    private static readonly TimeSpan RecentUnavailableWindow = TimeSpan.FromSeconds(5);
    private static readonly object PublishFailureOriginDataKey = new();

    private readonly ILogger<RabbitMqTransport> _logger;
    private readonly object _gate = new();
    private readonly object _publishFailureOriginToken = new();
    private readonly CancellationTokenSource _shutdownCts = new();
    private readonly CancellationTokenSource _disposeCts = new();
    private readonly Dictionary<string, ProvisionedEndpointRecord> _endpoints = new(StringComparer.Ordinal);
    private readonly List<RabbitMqTransportConsumer> _consumers = [];
    private readonly List<Task> _backgroundTasks = [];
    private readonly ConcurrentDictionary<string, byte> _declaredExchanges = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, byte> _declaredEndpoints = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, byte> _retryingEndpoints = new(StringComparer.Ordinal);
    // Guard set only grows for the lifetime of this transport instance; this is acceptable because
    // provisioned endpoint names per transport instance are bounded (static durable topology plus at most one
    // temporary reply endpoint per RequestReplyCoordinator lifecycle), and avoids re-logging EventId 4024 on reconnects.
    private readonly ConcurrentDictionary<string, byte> _loggedPrefetchBudgetCapEndpoints = new(StringComparer.Ordinal);
    private readonly SemaphoreSlim _topologyGate = new(1, 1);

    private TransportState _state = TransportState.Created;
    private string _transportName = string.Empty;
    private string? _connectionUriString;
    private string? _virtualHost;
    private RabbitMqTlsOptions? _tlsOptions;
    private bool _publisherConfirms = true;
    private bool _automaticRecovery = true;
    private string? _clientProvidedName;
    private TimeSpan _initialConnectRetryDelay = TimeSpan.FromSeconds(1);
    private TimeSpan _publishTimeout = TimeSpan.FromSeconds(30);
    private int _publisherChannelCount = Math.Clamp(Environment.ProcessorCount, MinPublisherChannelCount, DefaultMaxPublisherChannelCount);
    private int _maxInFlightPublishesPerChannel = DefaultMaxInFlightPublishesPerChannel;
    private RabbitMqStartupConnectMode _connectMode = RabbitMqStartupConnectMode.Block;
    private int _maxMessageSizeBytes = 16 * 1024 * 1024;
    private int _consumerAckBatchSize = 32;
    private TimeSpan _consumerAckFlushInterval = TimeSpan.FromMilliseconds(5);
    private long? _consumerPrefetchMemoryBudgetBytes;
    private bool _separateConsumerConnection = true;
    private TransportCapabilities? _frozenCapabilities;

    private IConnection? _connection;
    private IConnection? _consumerConnection;
    private PublisherChannelSlot[] _publisherSlots = [];
    private PublisherChannelSlot[] _deadLetterSlots = [];
    private int _nextPublisherSlot = -1;
    private int _nextDeadLetterSlot = -1;
    private int _inFlightPublishes;
    private long _connectionEpoch;
    private long _consumerConnectionEpoch;
    private long _publisherChannelResetCount;
    private long _consumerBatchAckCount;
    private long _consumerIndividualAckCount;
    private int _consumerUnexpectedShutdownCount;
    private int _consumerRecoveryCount;
    private int _pausedDurableConsumerCount;
    private int _publishConfirmTimeoutRecordedCount;
    private bool _publishConnectionBlocked;
    private bool _inUnavailableEpisode;
    private long _publishConfirmUnavailableStartTimestamp;
    private TimeSpan _publishConfirmUnavailableDuration;
    private long _consumerPauseHoldStartTimestamp;
    private TimeSpan _consumerPauseHoldDuration;
    private int _consumerPauseFlapStreak;
    private long _lastPublishUnavailableTimestamp;
    private long _lastPublishRecoveredTimestamp;
    private ITimer? _consumerResumeTimer;
    private CancellationTokenSource? _publishBlockedCts;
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
    /// Gets or sets the number of pooled publisher channels (1 to 128). Defaults to <c>Math.Clamp(Environment.ProcessorCount, 1, 16)</c>.
    /// Each pooled channel pipelines up to <see cref="MaxInFlightPublishesPerChannel"/> concurrent in-flight confirms while serializing frame writes.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Assigned value is outside the range 1 to 128.</exception>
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
            if (value is < MinPublisherChannelCount or > MaxPublisherChannelCount)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(value),
                    $"PublisherChannelCount must be between {MinPublisherChannelCount} and {MaxPublisherChannelCount}.");
            }

            lock (_gate)
            {
                EnsureMutableLocked(nameof(PublisherChannelCount));
                _publisherChannelCount = value;
            }
        }
    }

    /// <summary>
    /// Gets or sets the maximum number of concurrent publishes awaiting broker confirmation on each pooled
    /// publisher or dead-letter channel (1 to 4096). Defaults to 128.
    /// <para>
    /// Frame writes and channel lifecycle operations on each slot are serialized via a short write gate, while
    /// awaiting broker publisher confirmations executes concurrently up to this per-channel pipeline bound.
    /// <c>RabbitMQ.Client</c>'s channel confirmation rate limiter is left unset (<see langword="null"/> on
    /// <see cref="CreateChannelOptions"/>), so this property is the transport's explicit per-channel pipeline bound:
    /// 128 overlaps broker/quorum confirm round-trips while bounding confirm-tracking allocations across the channel pool.
    /// Setting this value to 1 restores strict one-in-flight-publish-per-channel serialization.
    /// </para>
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Assigned value is outside the range 1 to 4096.</exception>
    /// <exception cref="InvalidOperationException">Assigned after the transport has started.</exception>
    public int MaxInFlightPublishesPerChannel
    {
        get
        {
            lock (_gate)
            {
                return _maxInFlightPublishesPerChannel;
            }
        }
        set
        {
            if (value is < MinMaxInFlightPublishesPerChannel or > MaxMaxInFlightPublishesPerChannel)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(value),
                    $"MaxInFlightPublishesPerChannel must be between {MinMaxInFlightPublishesPerChannel} and {MaxMaxInFlightPublishesPerChannel}.");
            }

            lock (_gate)
            {
                EnsureMutableLocked(nameof(MaxInFlightPublishesPerChannel));
                _maxInFlightPublishesPerChannel = value;
            }
        }
    }

    /// <summary>
    /// Gets or sets how <see cref="Start"/> behaves while establishing the initial broker connection. Defaults to <see cref="RabbitMqStartupConnectMode.Block"/>.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Assigned value is not a defined <see cref="RabbitMqStartupConnectMode"/>.</exception>
    /// <exception cref="InvalidOperationException">Assigned after the transport has started.</exception>
    public RabbitMqStartupConnectMode ConnectMode
    {
        get
        {
            lock (_gate)
            {
                return _connectMode;
            }
        }
        set
        {
            if (!Enum.IsDefined(value))
            {
                throw new ArgumentOutOfRangeException(nameof(value), "ConnectMode must be a valid RabbitMqStartupConnectMode value.");
            }

            lock (_gate)
            {
                EnsureMutableLocked(nameof(ConnectMode));
                _connectMode = value;
            }
        }
    }

    /// <summary>
    /// Obsolete alias for <see cref="ConnectMode"/> using <see cref="RabbitMQ.StartupConnectMode"/>. This alias will be removed in 2.0.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Assigned value is not a defined <see cref="RabbitMQ.StartupConnectMode"/>.</exception>
    /// <exception cref="InvalidOperationException">Assigned after the transport has started.</exception>
    [Obsolete("Use ConnectMode with RabbitMqStartupConnectMode. This alias will be removed in 2.0.")]
    [EditorBrowsable(EditorBrowsableState.Never)]
    public StartupConnectMode StartupConnectMode
    {
        get => (StartupConnectMode)ConnectMode;
        set
        {
            if (!Enum.IsDefined(value))
            {
                throw new ArgumentOutOfRangeException(nameof(value), "StartupConnectMode must be a valid enum value.");
            }

            ConnectMode = (RabbitMqStartupConnectMode)value;
        }
    }

    /// <summary>
    /// Gets or sets the maximum message payload size in bytes enforced by this transport. Defaults to 16 MiB.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Assigned value is less than or equal to 0.</exception>
    /// <exception cref="InvalidOperationException">Assigned after the transport has started.</exception>
    public int MaxMessageBytes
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
                throw new ArgumentOutOfRangeException(nameof(value), "MaxMessageBytes must be greater than zero.");
            }

            lock (_gate)
            {
                EnsureMutableLocked(nameof(MaxMessageBytes));
                _maxMessageSizeBytes = value;
            }
        }
    }

    /// <summary>
    /// Obsolete alias for <see cref="MaxMessageBytes"/>. This alias will be removed in 2.0.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Assigned value is less than or equal to 0.</exception>
    /// <exception cref="InvalidOperationException">Assigned after the transport has started.</exception>
    [Obsolete("Use MaxMessageBytes. This alias will be removed in 2.0.")]
    [EditorBrowsable(EditorBrowsableState.Never)]
    public int MaxMessageSizeBytes
    {
        get => MaxMessageBytes;
        set => MaxMessageBytes = value;
    }

    /// <summary>
    /// Gets or sets the maximum number of contiguous completed deliveries accumulated before flushing a cumulative
    /// <c>basic.ack(multiple: true)</c> frame (1 to 4096). Defaults to 32.
    /// The effective batch threshold per consumer is automatically capped at half of its prefetch window (<c>Math.Max(1, prefetch / 2)</c>)
    /// to prevent stalling low-prefetch consumers.
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Assigned value is outside the range 1 to 4096.</exception>
    /// <exception cref="InvalidOperationException">Assigned after the transport has started.</exception>
    public int ConsumerAckBatchSize
    {
        get
        {
            lock (_gate)
            {
                return _consumerAckBatchSize;
            }
        }
        set
        {
            if (value is < MinConsumerAckBatchSize or > MaxConsumerAckBatchSize)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(value),
                    $"ConsumerAckBatchSize must be between {MinConsumerAckBatchSize} and {MaxConsumerAckBatchSize}.");
            }

            lock (_gate)
            {
                EnsureMutableLocked(nameof(ConsumerAckBatchSize));
                _consumerAckBatchSize = value;
            }
        }
    }

    /// <summary>
    /// Gets or sets the maximum delay before flushing a partial consumer acknowledgement batch when fewer than
    /// <see cref="ConsumerAckBatchSize"/> deliveries have completed. Defaults to 5 milliseconds (valid range: greater than zero up to 30 seconds).
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Assigned value is less than or equal to <see cref="TimeSpan.Zero"/> or greater than 30 seconds.</exception>
    /// <exception cref="InvalidOperationException">Assigned after the transport has started.</exception>
    public TimeSpan ConsumerAckFlushInterval
    {
        get
        {
            lock (_gate)
            {
                return _consumerAckFlushInterval;
            }
        }
        set
        {
            if (value <= TimeSpan.Zero || value > MaxConsumerAckFlushInterval)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(value),
                    "ConsumerAckFlushInterval must be greater than zero and at most 30 seconds.");
            }

            lock (_gate)
            {
                EnsureMutableLocked(nameof(ConsumerAckFlushInterval));
                _consumerAckFlushInterval = value;
            }
        }
    }

    /// <summary>
    /// Gets or sets a value indicating whether consumer channels use a dedicated broker connection separate from
    /// publisher, topology-provisioning, redelivery, and dead-letter channels. Defaults to <see langword="true"/>
    /// per RabbitMQ best practice so publish backpressure and large publish frames do not stall consumer acknowledgements.
    /// Set to <see langword="false"/> to share a single broker connection as in <c>1.0.0-rc.2</c>.
    /// <para>
    /// Dead-letter republishes and delayed redeliveries triggered by consumers continue to execute on the
    /// publisher/dead-letter connection and are confirmed before the consumer acknowledges the source delivery
    /// (preserving at-least-once semantics; failures fall back to <c>basic.reject(requeue: false)</c>).
    /// </para>
    /// </summary>
    /// <exception cref="InvalidOperationException">Assigned after the transport has started.</exception>
    public bool SeparateConsumerConnection
    {
        get
        {
            lock (_gate)
            {
                return _separateConsumerConnection;
            }
        }
        set
        {
            lock (_gate)
            {
                EnsureMutableLocked(nameof(SeparateConsumerConnection));
                _separateConsumerConnection = value;
            }
        }
    }

    /// <summary>
    /// Gets or sets an optional per-consumer client memory budget in bytes used to cap automatic default prefetch when
    /// <see cref="EndpointDefinition.PrefetchCount"/> is <see langword="null"/>. Defaults to <see langword="null"/> (disabled,
    /// opt-in), keeping automatic prefetch count-bounded like the ASTER-managed part of Kafka and Redis (note <c>librdkafka</c>
    /// enforces its own <c>queued.max.messages.kbytes</c> byte bound).
    /// <para>
    /// When <see cref="EndpointDefinition.PrefetchCount"/> is <see langword="null"/>, automatic default prefetch
    /// starts from <c>Math.Clamp(Math.Max(256, concurrency * 64), 1, 1024)</c> for durable queues or
    /// <c>Math.Clamp(Math.Max(16, concurrency * 4), 1, 64)</c> for temporary exclusive reply queues. When this property
    /// is set to a positive value, that target is capped at
    /// <c>(int)Math.Clamp(budget / MaxMessageBytes, 1L, (long)ushort.MaxValue)</c>; both budgeted and uncapped
    /// (<see langword="null"/>) modes preserve a floor of <c>concurrency</c>
    /// (<c>Math.Clamp(Math.Max(capped, concurrency), 1, ushort.MaxValue)</c>) so
    /// <see cref="EndpointDefinition.ConcurrentMessageLimit"/> is never starved and AMQP <c>prefetchCount: 0</c>
    /// (unbounded) is never emitted. When the budget lowers the automatic prefetch target, the transport logs
    /// EventId <c>4024</c> (<c>Information</c>) once per endpoint per transport instance. Explicit
    /// <see cref="EndpointDefinition.PrefetchCount"/> values are always honored verbatim without applying the budget.
    /// </para>
    /// <para>
    /// <b>Worst-case client buffering caveat:</b> <c>RabbitMQ.Client</c> 7.x assembles and buffers whole message bodies in
    /// an unbounded dispatcher queue before ASTER checks <see cref="MaxMessageBytes"/>, so
    /// <see cref="MaxMessageBytes"/> alone does not bound client buffering; the real per-message ceiling is the broker's
    /// <c>max_message_size</c>. Worst-case client buffering per endpoint is approximately
    /// <c>effectivePrefetch * min(broker max_message_size, actual message size)</c> (default worst case =
    /// <c>1024 * broker max_message_size</c>, e.g., 16 GiB/endpoint on RabbitMQ 4.x's 16 MiB default). This budget acts as a
    /// hard byte bound only when the broker's <c>max_message_size &lt;= MaxMessageBytes</c> (and <c>concurrency</c> does
    /// not exceed the cap); configure broker <c>max_message_size</c> accordingly and cap buffering via explicit
    /// <see cref="EndpointDefinition.PrefetchCount"/> or <see cref="ConsumerPrefetchMemoryBudgetBytes"/>.
    /// </para>
    /// </summary>
    /// <exception cref="ArgumentOutOfRangeException">Assigned value is less than or equal to 0.</exception>
    /// <exception cref="InvalidOperationException">Assigned after the transport has started.</exception>
    public long? ConsumerPrefetchMemoryBudgetBytes
    {
        get
        {
            lock (_gate)
            {
                return _consumerPrefetchMemoryBudgetBytes;
            }
        }
        set
        {
            if (value is <= 0)
            {
                throw new ArgumentOutOfRangeException(
                    nameof(value),
                    "ConsumerPrefetchMemoryBudgetBytes must be greater than zero when specified.");
            }

            lock (_gate)
            {
                EnsureMutableLocked(nameof(ConsumerPrefetchMemoryBudgetBytes));
                _consumerPrefetchMemoryBudgetBytes = value;
            }
        }
    }

    internal readonly record struct EffectivePrefetchInfo(
        ushort EffectivePrefetch,
        int DesiredPrefetch,
        long? BudgetBytes,
        int MaxMessageSizeBytes,
        string Source,
        bool IsBudgetCapped);

    internal ushort ComputeEffectivePrefetch(EndpointDefinition endpoint) =>
        ComputeEffectivePrefetchInfo(endpoint).EffectivePrefetch;

    internal EffectivePrefetchInfo ComputeEffectivePrefetchInfo(EndpointDefinition endpoint)
    {
        if (endpoint.PrefetchCount is { } explicitPrefetch)
        {
            var clampedExplicit = (ushort)Math.Clamp(explicitPrefetch, 1, ushort.MaxValue);
            int explicitMaxMessageSize;
            lock (_gate)
            {
                explicitMaxMessageSize = _maxMessageSizeBytes;
            }

            return new EffectivePrefetchInfo(
                EffectivePrefetch: clampedExplicit,
                DesiredPrefetch: clampedExplicit,
                BudgetBytes: null,
                MaxMessageSizeBytes: explicitMaxMessageSize,
                Source: PrefetchSourceExplicit,
                IsBudgetCapped: false);
        }

        var concurrency = (int)(endpoint.ConcurrentMessageLimit ?? 1);
        var desired = endpoint.Temporary
            ? (int)Math.Clamp(Math.Max(16L, (long)concurrency * 4), 1L, 64L)
            : (int)Math.Clamp(Math.Max(256L, (long)concurrency * 64), 1L, 1024L);

        long? budget;
        int maxMessageSize;
        lock (_gate)
        {
            budget = _consumerPrefetchMemoryBudgetBytes;
            maxMessageSize = _maxMessageSizeBytes;
        }

        var uncappedEffective = (ushort)Math.Clamp(Math.Max(desired, concurrency), 1, ushort.MaxValue);
        var effectiveInt = desired;
        if (budget is { } budgetBytes)
        {
            var memoryCapped = (int)Math.Clamp(budgetBytes / maxMessageSize, 1L, (long)ushort.MaxValue);
            effectiveInt = Math.Min(effectiveInt, memoryCapped);
        }

        effectiveInt = Math.Max(effectiveInt, concurrency);
        var effective = (ushort)Math.Clamp(effectiveInt, 1, ushort.MaxValue);
        var isBudgetCapped = budget.HasValue && effective < uncappedEffective;

        return new EffectivePrefetchInfo(
            EffectivePrefetch: effective,
            DesiredPrefetch: desired,
            BudgetBytes: budget,
            MaxMessageSizeBytes: maxMessageSize,
            Source: isBudgetCapped ? PrefetchSourceAutoBudgetCapped : PrefetchSourceAuto,
            IsBudgetCapped: isBudgetCapped);
    }

    internal bool TryMarkPrefetchBudgetCapLogged(string endpointName) =>
        _loggedPrefetchBudgetCapEndpoints.TryAdd(endpointName, 0);

    internal RabbitMqTestHooks? TestHooks { get; set; }

    internal long PublisherChannelResetCount => Interlocked.Read(ref _publisherChannelResetCount);

    internal void IncrementPublisherChannelResetCount() => Interlocked.Increment(ref _publisherChannelResetCount);

    internal long ConsumerBatchAckCount => Interlocked.Read(ref _consumerBatchAckCount);

    internal long ConsumerIndividualAckCount => Interlocked.Read(ref _consumerIndividualAckCount);

    internal void RecordConsumerAckFrame(bool multiple)
    {
        if (multiple)
        {
            Interlocked.Increment(ref _consumerBatchAckCount);
        }
        else
        {
            Interlocked.Increment(ref _consumerIndividualAckCount);
        }
    }

    internal int ConsumerUnexpectedShutdownCount => Volatile.Read(ref _consumerUnexpectedShutdownCount);

    internal int ConsumerRecoveryCount => Volatile.Read(ref _consumerRecoveryCount);

    internal int PublishConfirmTimeoutRecordedCount => Volatile.Read(ref _publishConfirmTimeoutRecordedCount);

    internal void RecordConsumerUnexpectedShutdown() => Interlocked.Increment(ref _consumerUnexpectedShutdownCount);

    internal void RecordConsumerRecovery() => Interlocked.Increment(ref _consumerRecoveryCount);

    internal TimeProvider TimeProvider { get; set; } = TimeProvider.System;

    internal TimeSpan MinimumConsumerPauseDuration { get; set; } = DefaultMinimumConsumerPauseDuration;

    internal TimeSpan MaximumConsumerPauseDuration { get; set; } = DefaultMaximumConsumerPauseDuration;

    internal TimeSpan FlapResetWindow { get; set; } = DefaultFlapResetWindow;

    internal void DurableConsumerPauseChanged(int delta) => Interlocked.Add(ref _pausedDurableConsumerCount, delta);

    internal bool IsFaulted
    {
        get
        {
            lock (_gate)
            {
                return _state == TransportState.Faulted;
            }
        }
    }

    internal bool IsPublishConnectionOperational
    {
        get
        {
            lock (_gate)
            {
                return IsPublishConnectionOperationalLocked();
            }
        }
    }

    internal bool IsOriginatingTransientPublishFailure(Exception ex)
    {
        if (ex is TransportUnavailableException
            || (ex is MessagingException && ex.InnerException is TimeoutException && ex.Message == PublishConfirmTimeoutMessage))
        {
            return ReferenceEquals(ex.Data[PublishFailureOriginDataKey], _publishFailureOriginToken);
        }

        return false;
    }

    private TException MarkPublishOrigin<TException>(TException exception)
        where TException : Exception
    {
        exception.Data[PublishFailureOriginDataKey] = _publishFailureOriginToken;
        return exception;
    }

    private TransportUnavailableException CreatePublishUnavailableException(string message) =>
        MarkPublishOrigin(new TransportUnavailableException(message));

    private TransportUnavailableException CreatePublishBlockedException() =>
        CreatePublishUnavailableException("RabbitMQ publish connection is blocked by the broker.");

    internal bool WasPublishUnavailableRecently()
    {
        lock (_gate)
        {
            if (!IsPublishConnectionOperationalLocked())
            {
                return true;
            }

            var now = TimeProvider.GetTimestamp();
            if (_lastPublishUnavailableTimestamp != 0
                && TimeProvider.GetElapsedTime(_lastPublishUnavailableTimestamp, now) <= RecentUnavailableWindow)
            {
                return true;
            }

            if (_lastPublishRecoveredTimestamp != 0
                && TimeProvider.GetElapsedTime(_lastPublishRecoveredTimestamp, now) <= RecentUnavailableWindow)
            {
                return true;
            }

            return false;
        }
    }

    private bool IsPublishConnectionOperationalLocked()
    {
        if (_state != TransportState.Started
            || _connection is not { IsOpen: true }
            || _publishConnectionBlocked)
        {
            return false;
        }

        var now = TimeProvider.GetTimestamp();
        if (GetRemainingConfirmUnavailableLocked(now) > TimeSpan.Zero)
        {
            return false;
        }

        _publishConfirmUnavailableStartTimestamp = 0;
        _publishConfirmUnavailableDuration = TimeSpan.Zero;

        if (GetRemainingHoldDwellLocked(now) > TimeSpan.Zero)
        {
            return false;
        }

        _consumerPauseHoldStartTimestamp = 0;
        _consumerPauseHoldDuration = TimeSpan.Zero;

        return true;
    }

    private bool IsPublishConnectionBlocked
    {
        get
        {
            lock (_gate)
            {
                return _publishConnectionBlocked;
            }
        }
    }

    private TimeSpan GetRemainingConfirmUnavailableLocked(long nowTimestamp)
    {
        if (_publishConfirmUnavailableDuration <= TimeSpan.Zero || _publishConfirmUnavailableStartTimestamp == 0)
        {
            return TimeSpan.Zero;
        }

        var elapsed = TimeProvider.GetElapsedTime(_publishConfirmUnavailableStartTimestamp, nowTimestamp);
        var remaining = _publishConfirmUnavailableDuration - elapsed;
        return remaining > TimeSpan.Zero ? remaining : TimeSpan.Zero;
    }

    private TimeSpan GetRemainingHoldDwellLocked(long nowTimestamp)
    {
        if (_consumerPauseHoldDuration <= TimeSpan.Zero || _consumerPauseHoldStartTimestamp == 0)
        {
            return TimeSpan.Zero;
        }

        var elapsed = TimeProvider.GetElapsedTime(_consumerPauseHoldStartTimestamp, nowTimestamp);
        var remaining = _consumerPauseHoldDuration - elapsed;
        return remaining > TimeSpan.Zero ? remaining : TimeSpan.Zero;
    }

    private TimeSpan RecordConsumerPauseWindowLocked(long now, bool startConfirmUnavailable)
    {
        var minDwell = MinimumConsumerPauseDuration;
        var maxDwell = MaximumConsumerPauseDuration < minDwell ? minDwell : MaximumConsumerPauseDuration;

        if (!_inUnavailableEpisode)
        {
            if (_lastPublishUnavailableTimestamp != 0
                && TimeProvider.GetElapsedTime(_lastPublishUnavailableTimestamp, now) <= FlapResetWindow)
            {
                _consumerPauseFlapStreak = Math.Min(_consumerPauseFlapStreak + 1, 10);
            }
            else
            {
                _consumerPauseFlapStreak = 0;
            }

            _inUnavailableEpisode = true;
        }

        _lastPublishUnavailableTimestamp = now;

        var multiplier = 1L << Math.Min(_consumerPauseFlapStreak, 10);
        long dwellTicks;
        if (minDwell.Ticks > 0 && multiplier > maxDwell.Ticks / Math.Max(1L, minDwell.Ticks))
        {
            dwellTicks = maxDwell.Ticks;
        }
        else
        {
            dwellTicks = Math.Min(minDwell.Ticks * multiplier, maxDwell.Ticks);
        }

        var dwell = TimeSpan.FromTicks(Math.Max(0L, dwellTicks));
        var remainingHold = GetRemainingHoldDwellLocked(now);
        if (dwell > remainingHold)
        {
            _consumerPauseHoldStartTimestamp = now;
            _consumerPauseHoldDuration = dwell;
        }

        if (startConfirmUnavailable && dwell > TimeSpan.Zero)
        {
            var remainingConfirm = GetRemainingConfirmUnavailableLocked(now);
            if (dwell > remainingConfirm)
            {
                _publishConfirmUnavailableStartTimestamp = now;
                _publishConfirmUnavailableDuration = dwell;
            }
        }

        return dwell > remainingHold ? dwell : remainingHold;
    }

    private void ArmConsumerResumeTimerLocked(TimeSpan dueTime)
    {
        if (_state != TransportState.Started)
        {
            return;
        }

        if (dueTime <= TimeSpan.Zero)
        {
            dueTime = TimeSpan.FromMilliseconds(1);
        }

        if (_consumerResumeTimer is null)
        {
            _consumerResumeTimer = TimeProvider.CreateTimer(
                static state => ((RabbitMqTransport)state!).OnConsumerResumeTimerFired(),
                this,
                dueTime,
                Timeout.InfiniteTimeSpan);
        }
        else
        {
            _consumerResumeTimer.Change(dueTime, Timeout.InfiniteTimeSpan);
        }
    }

    private void DisarmConsumerResumeTimerLocked()
    {
        _consumerResumeTimer?.Change(Timeout.InfiniteTimeSpan, Timeout.InfiniteTimeSpan);
    }

    private void OnConsumerResumeTimerFired()
    {
        RabbitMqTransportConsumer[]? durableConsumers = null;
        lock (_gate)
        {
            if (_state != TransportState.Started || _connection is not { IsOpen: true } || _publishConnectionBlocked)
            {
                return;
            }

            var now = TimeProvider.GetTimestamp();
            var remainingConfirm = GetRemainingConfirmUnavailableLocked(now);
            var remainingHold = GetRemainingHoldDwellLocked(now);
            var remaining = remainingConfirm > remainingHold ? remainingConfirm : remainingHold;
            if (remaining > TimeSpan.Zero)
            {
                ArmConsumerResumeTimerLocked(remaining);
                return;
            }

            _publishConfirmUnavailableStartTimestamp = 0;
            _publishConfirmUnavailableDuration = TimeSpan.Zero;
            _consumerPauseHoldStartTimestamp = 0;
            _consumerPauseHoldDuration = TimeSpan.Zero;
            _inUnavailableEpisode = false;
            _lastPublishRecoveredTimestamp = now;
            durableConsumers = _consumers.Where(static c => !c.Endpoint.Temporary).ToArray();
        }

        if (durableConsumers is not null)
        {
            foreach (var consumer in durableConsumers)
            {
                consumer.OnPublishConnectionAvailable();
            }
        }
    }

    private void RecordPublishConfirmTimeout()
    {
        RabbitMqTransportConsumer[]? durableConsumers = null;
        lock (_gate)
        {
            if (_state != TransportState.Started)
            {
                return;
            }

            Interlocked.Increment(ref _publishConfirmTimeoutRecordedCount);
            var now = TimeProvider.GetTimestamp();
            var holdDwell = RecordConsumerPauseWindowLocked(now, startConfirmUnavailable: true);
            if (!_publishConnectionBlocked && holdDwell > TimeSpan.Zero)
            {
                ArmConsumerResumeTimerLocked(holdDwell);
            }

            durableConsumers = _consumers.Where(static c => !c.Endpoint.Temporary).ToArray();
        }

        if (durableConsumers is not null)
        {
            foreach (var consumer in durableConsumers)
            {
                consumer.OnPublishConnectionUnavailable("publish-confirm-timeout");
            }
        }
    }

    private void EnsurePublishOperationalOrThrow(string operation, bool allowWhenStopping = false)
    {
        lock (_gate)
        {
            ValidatePublishReadyLocked(operation, allowWhenStopping);
        }
    }

    private CancellationTokenSource CreatePublishTimeoutCtsOrThrow(
        string operation,
        CancellationToken callerToken,
        out CancellationToken blockedToken,
        bool allowWhenStopping = false)
    {
        lock (_gate)
        {
            ValidatePublishReadyLocked(operation, allowWhenStopping);
            _publishBlockedCts ??= new CancellationTokenSource();
            blockedToken = _publishBlockedCts.Token;
            CancellationTokenSource timeoutCts;
            try
            {
                timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(callerToken, blockedToken, GetSafeDisposeToken());
            }
            catch (ObjectDisposedException)
            {
                throw new InvalidOperationException("RabbitMqTransport is stopping or stopped.");
            }

            if (timeoutCts.IsCancellationRequested && IsDisposeRequested() && !callerToken.IsCancellationRequested)
            {
                timeoutCts.Dispose();
                throw new InvalidOperationException("RabbitMqTransport is stopping or stopped.");
            }

            timeoutCts.CancelAfter(_publishTimeout);
            return timeoutCts;
        }
    }

    private bool TryCreatePublishTimeoutCts(
        string operation,
        CancellationToken callerToken,
        out CancellationTokenSource? timeoutCts,
        out CancellationToken blockedToken,
        out TransportUnavailableException? unavailableError)
    {
        lock (_gate)
        {
            if (_state == TransportState.Faulted)
            {
                timeoutCts = null;
                blockedToken = default;
                unavailableError = CreatePublishUnavailableException($"RabbitMqTransport '{_transportName}' is faulted due to connection loss.");
                return false;
            }

            if (_state != TransportState.Started)
            {
                timeoutCts = null;
                blockedToken = default;
                unavailableError = CreatePublishUnavailableException("RabbitMqTransport is stopping or stopped.");
                return false;
            }

            if (_connection is not { IsOpen: true })
            {
                timeoutCts = null;
                blockedToken = default;
                unavailableError = CreatePublishUnavailableException("RabbitMQ transport is not currently connected to the broker.");
                return false;
            }

            if (_publishConnectionBlocked)
            {
                timeoutCts = null;
                blockedToken = default;
                unavailableError = CreatePublishUnavailableException(
                    $"RabbitMQ publish connection is blocked by the broker; cannot execute {operation}.");
                return false;
            }

            _publishBlockedCts ??= new CancellationTokenSource();
            blockedToken = _publishBlockedCts.Token;
            try
            {
                timeoutCts = CancellationTokenSource.CreateLinkedTokenSource(callerToken, blockedToken, GetSafeDisposeToken());
            }
            catch (ObjectDisposedException)
            {
                timeoutCts = null;
                unavailableError = CreatePublishUnavailableException("RabbitMqTransport is stopping or stopped.");
                return false;
            }

            if (timeoutCts.IsCancellationRequested && IsDisposeRequested() && !callerToken.IsCancellationRequested)
            {
                timeoutCts.Dispose();
                timeoutCts = null;
                unavailableError = CreatePublishUnavailableException("RabbitMqTransport is stopping or stopped.");
                return false;
            }
            timeoutCts.CancelAfter(_publishTimeout);
            unavailableError = null;
            return true;
        }
    }

    private void ValidatePublishReadyLocked(string operation, bool allowWhenStopping)
    {
        if (allowWhenStopping && _state == TransportState.Stopping)
        {
            if (_connection is not { IsOpen: true })
            {
                throw new InvalidOperationException("RabbitMqTransport is stopping or stopped.");
            }
        }
        else
        {
            EnsureOperationalLocked();
        }

        if (_connection is not { IsOpen: true })
        {
            throw CreatePublishUnavailableException("RabbitMQ transport is not currently connected to the broker.");
        }

        if (_publishConnectionBlocked)
        {
            throw CreatePublishUnavailableException(
                $"RabbitMQ publish connection is blocked by the broker; cannot execute {operation}.");
        }
    }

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

    internal int UsedPublisherChannelCount
    {
        get
        {
            PublisherChannelSlot[] slots;
            lock (_gate)
            {
                slots = _publisherSlots;
            }

            var count = 0;
            foreach (var slot in slots)
            {
                if (slot.Guard.TotalUses > 0)
                {
                    count++;
                }
            }

            return count;
        }
    }

    internal int DeadLetterSlotCount
    {
        get
        {
            lock (_gate)
            {
                return _deadLetterSlots.Length;
            }
        }
    }

    internal int UsedDeadLetterChannelCount
    {
        get
        {
            PublisherChannelSlot[] slots;
            lock (_gate)
            {
                slots = _deadLetterSlots;
            }

            var count = 0;
            foreach (var slot in slots)
            {
                if (slot.Guard.TotalUses > 0)
                {
                    count++;
                }
            }

            return count;
        }
    }

    internal long TotalDeadLetterPublishUses
    {
        get
        {
            PublisherChannelSlot[] slots;
            lock (_gate)
            {
                slots = _deadLetterSlots;
            }

            long total = 0;
            foreach (var slot in slots)
            {
                total += slot.Guard.TotalUses;
            }

            return total;
        }
    }

    internal ushort? RequestedChannelMaxForTesting { get; set; }

    internal int AvailablePublisherInFlightPermitsForTesting
    {
        get
        {
            PublisherChannelSlot[] slots;
            lock (_gate)
            {
                slots = _publisherSlots;
            }

            var total = 0;
            foreach (var slot in slots)
            {
                total += slot.InFlightGate.CurrentCount;
            }

            return total;
        }
    }

    internal int AvailableDeadLetterInFlightPermitsForTesting
    {
        get
        {
            PublisherChannelSlot[] slots;
            lock (_gate)
            {
                slots = _deadLetterSlots;
            }

            var total = 0;
            foreach (var slot in slots)
            {
                total += slot.InFlightGate.CurrentCount;
            }

            return total;
        }
    }

    internal IChannel? TryGetFirstOpenPublisherChannelForTesting()
    {
        PublisherChannelSlot[] slots;
        lock (_gate)
        {
            slots = _publisherSlots;
        }

        foreach (var slot in slots)
        {
            var ch = slot.CurrentChannel;
            if (ch is { IsOpen: true })
            {
                return ch;
            }
        }

        return null;
    }

    internal int MaxObservedConcurrentChannelUsage
    {
        get
        {
            PublisherChannelSlot[] slots;
            PublisherChannelSlot[] dlqSlots;
            lock (_gate)
            {
                slots = _publisherSlots;
                dlqSlots = _deadLetterSlots;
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

            foreach (var slot in dlqSlots)
            {
                var observed = slot.Guard.MaxObservedInUse;
                if (observed > max)
                {
                    max = observed;
                }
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
    /// Configures TLS options for <c>amqps://</c> connections.
    /// Certificate validation cannot be disabled, and TLS versions below TLS 1.2 are rejected.
    /// </summary>
    /// <param name="configure">Callback that configures <see cref="RabbitMqTlsOptions"/>.</param>
    /// <returns>This <see cref="RabbitMqTransport"/> instance for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="configure"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException">Called after the transport has started.</exception>
    public RabbitMqTransport ConfigureTls(Action<RabbitMqTlsOptions> configure)
    {
        ArgumentNullException.ThrowIfNull(configure);

        RabbitMqTlsOptions workingCopy;
        lock (_gate)
        {
            EnsureMutableLocked(nameof(ConfigureTls));
            workingCopy = _tlsOptions is null
                ? new RabbitMqTlsOptions()
                : new RabbitMqTlsOptions
                {
                    ServerName = _tlsOptions.ServerName,
                    SslProtocols = _tlsOptions.SslProtocols,
                    ClientCertificatePath = _tlsOptions.ClientCertificatePath,
                    ClientCertificatePasswordProvider = _tlsOptions.ClientCertificatePasswordProvider,
                };
        }

        // Invoke user callback outside lock to avoid re-entrancy/lock-order issues.
        configure(workingCopy);

        lock (_gate)
        {
            EnsureMutableLocked(nameof(ConfigureTls));
            _tlsOptions = workingCopy;
        }

        return this;
    }

    /// <inheritdoc />
    public async Task Start(string transportName, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(transportName);
        cancellationToken.ThrowIfCancellationRequested();

        string? uriString;
        RabbitMqStartupConnectMode connectMode;
        bool separateConsumerConnection;
        ConnectionFactory publishFactory;
        ConnectionFactory? consumerFactory;

        lock (_gate)
        {
            if (_state != TransportState.Created)
            {
                throw new InvalidOperationException("RabbitMqTransport has already been started, stopped, or disposed and cannot be restarted.");
            }

            uriString = _connectionUriString;
            connectMode = _connectMode;
            separateConsumerConnection = _separateConsumerConnection;
            _transportName = transportName;
            _frozenCapabilities = BuildCapabilitiesLocked();
            _state = TransportState.Starting;
        }

        try
        {
            var validatedUri = RabbitMqValidation.ValidateAndParseUri(uriString);
            RabbitMqValidation.ValidateTlsConfiguration(validatedUri, _tlsOptions);
            publishFactory = BuildConnectionFactory(
                validatedUri,
                transportName,
                separateConsumerConnection ? "-publish" : null,
                disableClientConsumerTopologyRecovery: !separateConsumerConnection);
            consumerFactory = separateConsumerConnection
                ? BuildConnectionFactory(
                    validatedUri,
                    transportName,
                    "-consume",
                    disableClientConsumerTopologyRecovery: true)
                : null;

            InitializePublisherPool();

            if (connectMode == RabbitMqStartupConnectMode.Background)
            {
                lock (_gate)
                {
                    if (_state == TransportState.Starting)
                    {
                        _state = TransportState.Started;
                        _backgroundTasks.Add(Task.Run(
                            () => BackgroundConnectLoopAsync(publishFactory, consumerFactory),
                            CancellationToken.None));
                    }
                }

                return;
            }

            using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _shutdownCts.Token);
            var publishConnection = await ConnectWithRetryAsync(publishFactory, isConsumer: false, linkedCts.Token).ConfigureAwait(false);
            await AttachConnectionAsync(publishConnection, linkedCts.Token).ConfigureAwait(false);

            if (consumerFactory is not null)
            {
                var consumerConnection = await ConnectWithRetryAsync(consumerFactory, isConsumer: true, linkedCts.Token).ConfigureAwait(false);
                await AttachConsumerConnectionAsync(consumerConnection, linkedCts.Token).ConfigureAwait(false);
            }

            bool publishClosedAfterStart = false;
            bool consumerClosedAfterStart = false;
            IConnection? pubConnSnapshot = null;
            IConnection? conConnSnapshot = null;
            lock (_gate)
            {
                if (_state == TransportState.Starting)
                {
                    _state = TransportState.Started;
                    pubConnSnapshot = _connection;
                    conConnSnapshot = _consumerConnection;
                    publishClosedAfterStart = pubConnSnapshot is not null && !pubConnSnapshot.IsOpen;
                    consumerClosedAfterStart = conConnSnapshot is not null && !conConnSnapshot.IsOpen;
                    if (!publishClosedAfterStart && pubConnSnapshot is not null && !_publishConnectionBlocked)
                    {
                        _publishBlockedCts ??= new CancellationTokenSource();
                    }
                }
            }

            if (publishClosedAfterStart && pubConnSnapshot is not null)
            {
                var reason = pubConnSnapshot.CloseReason ?? new ShutdownEventArgs(ShutdownInitiator.Library, 0, "Connection closed during transport startup.");
                if (reason.Initiator != ShutdownInitiator.Application)
                {
                    await HandleConnectionShutdownAsync(pubConnSnapshot, reason, isConsumer: false).ConfigureAwait(false);
                }
            }

            if (consumerClosedAfterStart && conConnSnapshot is not null)
            {
                var reason = conConnSnapshot.CloseReason ?? new ShutdownEventArgs(ShutdownInitiator.Library, 0, "Consumer connection closed during transport startup.");
                if (reason.Initiator != ShutdownInitiator.Application)
                {
                    await HandleConnectionShutdownAsync(conConnSnapshot, reason, isConsumer: true).ConfigureAwait(false);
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

            await DisposeConnectionAndPoolsAsync(CancellationToken.None).ConfigureAwait(false);
            throw;
        }
    }

    /// <inheritdoc />
    public async Task Stop(CancellationToken cancellationToken = default)
    {
        RabbitMqTransportConsumer[] consumers;
        Task[] backgroundTasks;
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
            backgroundTasks = _backgroundTasks.ToArray();
            if (_inFlightPublishes > 0)
            {
                _inFlightPublishesDrainedTcs ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                inFlightPublishesTask = _inFlightPublishesDrainedTcs.Task;
            }
        }

        // Immediately transition all consumers into Stopping so prefetched deliveries are abandoned instead of starting new handlers.
        foreach (var consumer in consumers)
        {
            consumer.BeginStopping();
        }

        CancelShutdownToken();

        // Cancel the broker subscriptions of ALL consumers concurrently before draining any of them, so a consumer blocked
        // in its handler cannot keep other consumers subscribed (and their abandoned deliveries bouncing) during shutdown.
        await CancelBrokerSubscriptionsAsync(consumers).ConfigureAwait(false);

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

        if (backgroundTasks.Length > 0)
        {
            try
            {
                await Task.WhenAll(backgroundTasks).ConfigureAwait(false);
            }
            catch
            {
                // Ignore background task cancellation during shutdown.
            }
        }

        CancelDisposeToken();

        await DisposeConnectionAndPoolsAsync(cancellationToken).ConfigureAwait(false);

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
        Task[] backgroundTasks;

        lock (_gate)
        {
            if (_state == TransportState.Disposed)
            {
                return;
            }

            _state = TransportState.Disposed;
            consumers = _consumers.ToArray();
            backgroundTasks = _backgroundTasks.ToArray();
        }

        CancelShutdownToken();
        CancelDisposeToken();

        foreach (var consumer in consumers)
        {
            consumer.BeginStopping();
        }

        await CancelBrokerSubscriptionsAsync(consumers).ConfigureAwait(false);

        foreach (var consumer in consumers)
        {
            await consumer.DisposeAsync().ConfigureAwait(false);
        }

        if (backgroundTasks.Length > 0)
        {
            try
            {
                await Task.WhenAll(backgroundTasks).ConfigureAwait(false);
            }
            catch
            {
            }
        }

        await DisposeConnectionAndPoolsAsync(CancellationToken.None).ConfigureAwait(false);

        CancellationTokenSource? publishBlockedCts;
        lock (_gate)
        {
            publishBlockedCts = _publishBlockedCts;
            _publishBlockedCts = null;
        }

        publishBlockedCts?.Dispose();
        _shutdownCts.Dispose();
        _disposeCts.Dispose();
        _topologyGate.Dispose();
    }

    private static async Task CancelBrokerSubscriptionsAsync(RabbitMqTransportConsumer[] consumers)
    {
        if (consumers.Length == 0)
        {
            return;
        }

        var tasks = new Task[consumers.Length];
        for (var i = 0; i < consumers.Length; i++)
        {
            tasks[i] = consumers[i].CancelBrokerSubscriptionAsync();
        }

        try
        {
            await Task.WhenAll(tasks).ConfigureAwait(false);
        }
        catch
        {
            // Best-effort: each cancel is individually bounded and failures are handled by the channel close that follows.
        }
    }

    internal IConnection? TryGetOpenConnection()
    {
        lock (_gate)
        {
            return _connection is { IsOpen: true } ? _connection : null;
        }
    }

    internal IConnection? TryGetOpenConsumerConnection()
    {
        lock (_gate)
        {
            if (!_separateConsumerConnection)
            {
                return _connection is { IsOpen: true } ? _connection : null;
            }

            return _consumerConnection is { IsOpen: true } ? _consumerConnection : null;
        }
    }

    internal long ConnectionEpoch => Volatile.Read(ref _connectionEpoch);

    internal long ConsumerConnectionEpoch
    {
        get
        {
            bool separate;
            lock (_gate)
            {
                separate = _separateConsumerConnection;
            }

            return separate
                ? Volatile.Read(ref _consumerConnectionEpoch)
                : Volatile.Read(ref _connectionEpoch);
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

            // Exclusive temporary queues must be declared on the consumer connection; shared durable topology can use either.
            var connection = endpoint.Temporary
                ? TryGetOpenConsumerConnection()
                : (TryGetOpenConnection() ?? TryGetOpenConsumerConnection());
            if (connection is null)
            {
                throw new TransportUnavailableException("RabbitMQ transport is not currently connected to the broker.");
            }

            var channel = await connection.CreateChannelAsync(cancellationToken: cancellationToken).ConfigureAwait(false);
            await using (channel.ConfigureAwait(false))
            {
                try
                {
                    if (endpoint.Temporary)
                    {
                        await DeclareTemporaryEndpointAsync(channel, endpoint, cancellationToken).ConfigureAwait(false);
                        _declaredEndpoints.TryAdd(endpoint.Name, 0);
                        return;
                    }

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

                    await DeclareRetryQueuesAsync(channel, endpoint, cancellationToken).ConfigureAwait(false);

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

    internal Task PublishDeadLetterAsync(
        string endpointName,
        BasicProperties properties,
        ReadOnlyMemory<byte> body,
        CancellationToken cancellationToken)
        => PublishConfirmedCopyAsync(RabbitMqEnvelopeMapper.DeadLetterExchangeName, endpointName, properties, body, cancellationToken);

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
        DelayedRedelivery = true,
        TemporaryEndpoints = true,
        MessagingSystem = "rabbitmq",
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
            throw CreatePublishUnavailableException($"RabbitMqTransport '{_transportName}' is faulted due to connection loss.");
        }

        if (_state != TransportState.Started)
        {
            throw new InvalidOperationException($"RabbitMqTransport is in state '{_state}' and is not accepting operations.");
        }
    }

    private ConnectionFactory BuildConnectionFactory(
        Uri validatedUri,
        string transportName,
        string? clientNameSuffix = null,
        bool disableClientConsumerTopologyRecovery = false)
    {
        var baseName = string.IsNullOrWhiteSpace(_clientProvidedName)
            ? $"aster-{transportName}"
            : _clientProvidedName;

        var factory = new ConnectionFactory
        {
            Uri = validatedUri,
            AutomaticRecoveryEnabled = _automaticRecovery,
            TopologyRecoveryEnabled = _automaticRecovery,
            NetworkRecoveryInterval = TimeSpan.FromSeconds(1),
            RequestedHeartbeat = TimeSpan.FromSeconds(30),
            ClientProvidedName = string.IsNullOrEmpty(clientNameSuffix)
                ? baseName
                : string.Concat(baseName, clientNameSuffix),
        };
        Volatile.Write(ref _virtualHost, factory.VirtualHost);

        if (disableClientConsumerTopologyRecovery)
        {
            factory.TopologyRecoveryFilter = new TopologyRecoveryFilter
            {
                ConsumerFilter = static _ => false,
            };
        }

        if (RequestedChannelMaxForTesting is { } channelMax)
        {
            factory.RequestedChannelMax = channelMax;
        }

        var useTls = string.Equals(validatedUri.Scheme, "amqps", StringComparison.OrdinalIgnoreCase);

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
        int channelCount;
        int maxInFlight;
        bool confirmsEnabled;
        lock (_gate)
        {
            channelCount = _publisherChannelCount;
            maxInFlight = _maxInFlightPublishesPerChannel;
            confirmsEnabled = _publisherConfirms;
        }

        var slots = new PublisherChannelSlot[channelCount];
        for (var i = 0; i < slots.Length; i++)
        {
            slots[i] = new PublisherChannelSlot(confirmsEnabled: confirmsEnabled, maxInFlight: maxInFlight);
        }

        var dlqSlots = new PublisherChannelSlot[DeadLetterChannelCount];
        for (var i = 0; i < dlqSlots.Length; i++)
        {
            dlqSlots[i] = new PublisherChannelSlot(confirmsEnabled: true, maxInFlight: maxInFlight);
        }

        lock (_gate)
        {
            _publisherSlots = slots;
            _deadLetterSlots = dlqSlots;
        }
    }

    private async Task<IConnection> ConnectWithRetryAsync(ConnectionFactory factory, bool isConsumer, CancellationToken cancellationToken)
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
                var connection = TestHooks?.CreateConnectionOverride is { } createOverride
                    ? await createOverride(factory, cancellationToken).ConfigureAwait(false)
                    : await factory.CreateConnectionAsync(cancellationToken).ConfigureAwait(false);
                if (isConsumer)
                {
                    RabbitMqTransportLog.ConsumerConnectionConnected(_logger, _transportName);
                }
                else
                {
                    RabbitMqTransportLog.Connected(_logger, _transportName);
                }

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
                    ex.InnerException?.GetType().FullName ?? "none",
                    delay.TotalMilliseconds);

                await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
                delay = TimeSpan.FromTicks(Math.Min(delay.Ticks * 2, MaxConnectRetryDelay.Ticks));
            }
        }
    }

    private async Task BackgroundConnectLoopAsync(ConnectionFactory publishFactory, ConnectionFactory? consumerFactory)
    {
        try
        {
            var connection = await ConnectWithRetryAsync(publishFactory, isConsumer: false, _shutdownCts.Token).ConfigureAwait(false);
            await AttachConnectionAsync(connection, _shutdownCts.Token).ConfigureAwait(false);

            // Provision non-temporary endpoints independently with per-endpoint retry (1s -> 30s backoff; 406 logs Error and stops).
            await ProvisionBackgroundEndpointsAsync(temporaryOnly: false).ConfigureAwait(false);

            if (consumerFactory is not null)
            {
                var consumerConnection = await ConnectWithRetryAsync(consumerFactory, isConsumer: true, _shutdownCts.Token).ConfigureAwait(false);
                await AttachConsumerConnectionAsync(consumerConnection, _shutdownCts.Token).ConfigureAwait(false);
            }

            await ProvisionBackgroundEndpointsAsync(temporaryOnly: true).ConfigureAwait(false);

            RabbitMqTransportConsumer[] consumers;
            lock (_gate)
            {
                if (_state != TransportState.Started)
                {
                    return;
                }

                consumers = _consumers.ToArray();
            }

            // Attach each consumer independently; failures reuse consumer recovery loop (1s -> 30s backoff).
            foreach (var consumer in consumers)
            {
                await consumer.OnConnectionReadyAsync(_shutdownCts.Token).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (_shutdownCts.IsCancellationRequested)
        {
            // Normal shutdown while connecting in background.
        }
    }

    private async Task ProvisionBackgroundEndpointsAsync(bool temporaryOnly)
    {
        ProvisionedEndpointRecord[] endpoints;
        lock (_gate)
        {
            if (_state != TransportState.Started)
            {
                return;
            }

            endpoints = _endpoints.Values
                .Where(r => r.Definition.Temporary == temporaryOnly)
                .ToArray();
        }

        foreach (var ep in endpoints)
        {
            try
            {
                await EnsureEndpointProvisionedOnBrokerAsync(ep.Definition, _shutdownCts.Token).ConfigureAwait(false);
            }
            catch (MessagingConfigurationException)
            {
                RabbitMqTransportLog.EndpointConfigurationError(_logger, _transportName, ep.Definition.Name);
            }
            catch (OperationCanceledException) when (_shutdownCts.IsCancellationRequested)
            {
                return;
            }
            catch
            {
                ScheduleBackgroundEndpointProvisionRetry(ep.Definition);
            }
        }
    }

    private void ScheduleBackgroundEndpointProvisionRetry(EndpointDefinition endpoint)
    {
        if (!_retryingEndpoints.TryAdd(endpoint.Name, 0))
        {
            return;
        }

        lock (_gate)
        {
            if (_state != TransportState.Started)
            {
                _retryingEndpoints.TryRemove(endpoint.Name, out _);
                return;
            }

            _backgroundTasks.Add(Task.Run(() => RetryEndpointProvisionLoopAsync(endpoint), CancellationToken.None));
        }
    }

    private async Task RetryEndpointProvisionLoopAsync(EndpointDefinition endpoint)
    {
        var attempt = 0;
        var delay = InitialProvisionRetryDelay;
        try
        {
            while (!_shutdownCts.Token.IsCancellationRequested)
            {
                lock (_gate)
                {
                    if (_state != TransportState.Started)
                    {
                        return;
                    }
                }

                if (_declaredEndpoints.ContainsKey(endpoint.Name))
                {
                    return;
                }

                attempt++;
                try
                {
                    var openConn = endpoint.Temporary
                        ? TryGetOpenConsumerConnection()
                        : (TryGetOpenConnection() ?? TryGetOpenConsumerConnection());
                    if (openConn is null)
                    {
                        throw new TransportUnavailableException("Broker connection is not currently open.");
                    }

                    await EnsureEndpointProvisionedOnBrokerAsync(endpoint, _shutdownCts.Token).ConfigureAwait(false);
                    return;
                }
                catch (MessagingConfigurationException)
                {
                    RabbitMqTransportLog.EndpointConfigurationError(_logger, _transportName, endpoint.Name);
                    return;
                }
                catch (OperationCanceledException) when (_shutdownCts.IsCancellationRequested)
                {
                    return;
                }
                catch (Exception ex)
                {
                    RabbitMqTransportLog.EndpointProvisionAttemptFailed(
                        _logger,
                        _transportName,
                        endpoint.Name,
                        attempt,
                        ex.GetType().FullName ?? ex.GetType().Name,
                        delay.TotalMilliseconds);

                    try
                    {
                        await Task.Delay(delay, _shutdownCts.Token).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException)
                    {
                        return;
                    }

                    delay = TimeSpan.FromTicks(Math.Min(delay.Ticks * 2, MaxConnectRetryDelay.Ticks));
                }
            }
        }
        finally
        {
            _retryingEndpoints.TryRemove(endpoint.Name, out _);
        }
    }

    private async Task AttachConnectionAsync(IConnection connection, CancellationToken cancellationToken)
    {
        await AttachConnectionRoleAsync(
            connection,
            isConsumer: false,
            OnConnectionShutdownAsync,
            OnConnectionRecoverySucceededAsync,
            cancellationToken).ConfigureAwait(false);

        var brokerChannelMax = connection.ChannelMax;
        if (brokerChannelMax > 0 && (_publisherChannelCount + DeadLetterChannelCount) > brokerChannelMax)
        {
            RabbitMqTransportLog.PublisherChannelsExceedBrokerChannelMax(
                _logger,
                _transportName,
                _publisherChannelCount,
                DeadLetterChannelCount,
                brokerChannelMax);
        }
    }

    private Task AttachConsumerConnectionAsync(IConnection connection, CancellationToken cancellationToken) =>
        AttachConnectionRoleAsync(
            connection,
            isConsumer: true,
            OnConsumerConnectionShutdownAsync,
            OnConsumerConnectionRecoverySucceededAsync,
            cancellationToken);

    private async Task AttachConnectionRoleAsync(
        IConnection connection,
        bool isConsumer,
        AsyncEventHandler<ShutdownEventArgs> shutdownHandler,
        AsyncEventHandler<AsyncEventArgs> recoveryHandler,
        CancellationToken cancellationToken)
    {
        bool keep;
        CancellationTokenSource? previousBlockedCts = null;
        lock (_gate)
        {
            keep = _state is TransportState.Starting or TransportState.Started;
            if (keep)
            {
                if (isConsumer)
                {
                    Interlocked.Increment(ref _consumerConnectionEpoch);
                    _consumerConnection = connection;
                }
                else
                {
                    Interlocked.Increment(ref _connectionEpoch);
                    _connection = connection;
                    _publishConnectionBlocked = false;
                    _publishConfirmUnavailableStartTimestamp = 0;
                    _publishConfirmUnavailableDuration = TimeSpan.Zero;
                    _consumerPauseHoldStartTimestamp = 0;
                    _consumerPauseHoldDuration = TimeSpan.Zero;
                    _inUnavailableEpisode = false;
                    previousBlockedCts = _publishBlockedCts;
                    _publishBlockedCts = new CancellationTokenSource();
                }
            }
        }

        previousBlockedCts?.Dispose();

        if (!keep)
        {
            await CloseConnectionSafeAsync(connection).ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();
            return;
        }

        // Assign _connection / _consumerConnection under _gate BEFORE subscribing so early events (e.g. connection.blocked) are observed.
        connection.ConnectionShutdownAsync += shutdownHandler;
        connection.RecoverySucceededAsync += recoveryHandler;
        if (!isConsumer)
        {
            connection.ConnectionBlockedAsync += OnConnectionBlockedAsync;
            connection.ConnectionUnblockedAsync += OnConnectionUnblockedAsync;
        }

        if (IsStoppingOrStopped())
        {
            connection.ConnectionShutdownAsync -= shutdownHandler;
            connection.RecoverySucceededAsync -= recoveryHandler;
            if (!isConsumer)
            {
                connection.ConnectionBlockedAsync -= OnConnectionBlockedAsync;
                connection.ConnectionUnblockedAsync -= OnConnectionUnblockedAsync;
            }

            await CloseConnectionSafeAsync(connection).ConfigureAwait(false);
            cancellationToken.ThrowIfCancellationRequested();
            return;
        }

        if (!connection.IsOpen)
        {
            var reason = connection.CloseReason ?? new ShutdownEventArgs(ShutdownInitiator.Library, 0, "Connection closed before event subscription.");
            if (reason.Initiator != ShutdownInitiator.Application)
            {
                await HandleConnectionShutdownAsync(connection, reason, isConsumer).ConfigureAwait(false);
            }
        }
    }

    private Task OnConnectionShutdownAsync(object sender, ShutdownEventArgs e) =>
        HandleConnectionShutdownAsync(sender, e, isConsumer: false);

    private Task OnConsumerConnectionShutdownAsync(object sender, ShutdownEventArgs e) =>
        HandleConnectionShutdownAsync(sender, e, isConsumer: true);

    private Task HandleConnectionShutdownAsync(object sender, ShutdownEventArgs e, bool isConsumer)
    {
        if (e.Initiator == ShutdownInitiator.Application)
        {
            return Task.CompletedTask;
        }

        RabbitMqTransportConsumer[]? consumersToStopRecovery = null;
        RabbitMqTransportConsumer[]? allConsumers = null;
        RabbitMqTransportConsumer[]? durableConsumersToPause = null;

        lock (_gate)
        {
            if (_state is not (TransportState.Starting or TransportState.Started))
            {
                return Task.CompletedTask;
            }

            // RabbitMQ.Client AutorecoveringConnection forwards ConnectionShutdownAsync from its InnerConnection,
            // so sender may be either the outer wrapper or the inner IConnection; active attachment is bounded by the field & _state.
            var expectedConnection = isConsumer ? _consumerConnection : _connection;
            if (expectedConnection is null)
            {
                return Task.CompletedTask;
            }

            if (_state == TransportState.Starting)
            {
                if (isConsumer)
                {
                    Interlocked.Increment(ref _consumerConnectionEpoch);
                }
                else
                {
                    Interlocked.Increment(ref _connectionEpoch);
                    _publishConnectionBlocked = false;
                    _publishConfirmUnavailableStartTimestamp = 0;
                    _publishConfirmUnavailableDuration = TimeSpan.Zero;
                    _consumerPauseHoldStartTimestamp = 0;
                    _consumerPauseHoldDuration = TimeSpan.Zero;
                    _inUnavailableEpisode = false;
                    DisarmConsumerResumeTimerLocked();
                }

                return Task.CompletedTask;
            }

            if (isConsumer)
            {
                Interlocked.Increment(ref _consumerConnectionEpoch);
            }
            else
            {
                Interlocked.Increment(ref _connectionEpoch);
                _publishConnectionBlocked = false;
                _publishConfirmUnavailableStartTimestamp = 0;
                _publishConfirmUnavailableDuration = TimeSpan.Zero;
                _consumerPauseHoldStartTimestamp = 0;
                _consumerPauseHoldDuration = TimeSpan.Zero;
                _inUnavailableEpisode = false;
                _lastPublishUnavailableTimestamp = TimeProvider.GetTimestamp();
                DisarmConsumerResumeTimerLocked();
            }

            if (!_automaticRecovery)
            {
                _state = TransportState.Faulted;
                consumersToStopRecovery = _consumers.ToArray();
                RabbitMqTransportLog.ConnectionFaulted(_logger, _transportName, e.ReplyCode);
            }
            else if (isConsumer || !_separateConsumerConnection)
            {
                allConsumers = _consumers.ToArray();
            }
            else
            {
                durableConsumersToPause = _consumers.Where(static c => !c.Endpoint.Temporary).ToArray();
            }
        }

        if (consumersToStopRecovery is not null)
        {
            foreach (var consumer in consumersToStopRecovery)
            {
                consumer.OnTransportFaulted();
            }
        }

        if (allConsumers is not null)
        {
            foreach (var consumer in allConsumers)
            {
                consumer.OnConnectionShutdown();
            }
        }

        if (durableConsumersToPause is not null)
        {
            foreach (var consumer in durableConsumersToPause)
            {
                consumer.OnPublishConnectionUnavailable("publish-connection-shutdown");
            }
        }

        return Task.CompletedTask;
    }

    private Task OnConnectionRecoverySucceededAsync(object sender, AsyncEventArgs e)
    {
        RabbitMqTransportLog.ConnectionRecovered(_logger, _transportName);
        _declaredExchanges.Clear();

        bool separate = false;
        bool publishOperational = false;
        bool isStarting;
        List<string>? nonTempKeys = null;
        RabbitMqTransportConsumer[]? consumers = null;
        RabbitMqTransportConsumer[]? durableConsumersToResume = null;
        CancellationTokenSource? previousBlockedCts;
        lock (_gate)
        {
            if (_connection is null || _state is not (TransportState.Starting or TransportState.Started))
            {
                return Task.CompletedTask;
            }

            isStarting = _state == TransportState.Starting;
            _publishConnectionBlocked = false;
            _publishConfirmUnavailableStartTimestamp = 0;
            _publishConfirmUnavailableDuration = TimeSpan.Zero;
            _consumerPauseHoldStartTimestamp = 0;
            _consumerPauseHoldDuration = TimeSpan.Zero;
            _inUnavailableEpisode = false;
            _consumerPauseFlapStreak = 0;
            if (!isStarting)
            {
                _lastPublishRecoveredTimestamp = TimeProvider.GetTimestamp();
            }

            DisarmConsumerResumeTimerLocked();
            previousBlockedCts = _publishBlockedCts;
            _publishBlockedCts = new CancellationTokenSource();

            if (isStarting)
            {
                _declaredEndpoints.Clear();
            }
            else
            {
                publishOperational = _connection is { IsOpen: true } && !_publishConnectionBlocked;
                separate = _separateConsumerConnection;
                if (!separate)
                {
                    consumers = _consumers.ToArray();
                }
                else
                {
                    nonTempKeys = _endpoints.Values
                        .Where(static r => !r.Definition.Temporary)
                        .Select(static r => r.Definition.Name)
                        .ToList();
                    durableConsumersToResume = publishOperational
                        ? _consumers.Where(static c => !c.Endpoint.Temporary).ToArray()
                        : null;
                }
            }
        }

        previousBlockedCts?.Dispose();

        if (isStarting)
        {
            return Task.CompletedTask;
        }

        if (!separate)
        {
            _declaredEndpoints.Clear();
            var epoch = Volatile.Read(ref _connectionEpoch);
            foreach (var consumer in consumers!)
            {
                consumer.OnConnectionRecovered(epoch, allowResumePaused: publishOperational);
            }
        }
        else
        {
            if (nonTempKeys is not null)
            {
                foreach (var key in nonTempKeys)
                {
                    _declaredEndpoints.TryRemove(key, out _);
                }
            }

            if (durableConsumersToResume is not null)
            {
                foreach (var consumer in durableConsumersToResume)
                {
                    consumer.OnPublishConnectionAvailable();
                }
            }
        }

        return Task.CompletedTask;
    }

    private Task OnConnectionBlockedAsync(object sender, ConnectionBlockedEventArgs e)
    {
        CancellationTokenSource? ctsToCancel;
        RabbitMqTransportConsumer[] durableConsumers;

        lock (_gate)
        {
            // AutorecoveringConnection delegates ConnectionBlockedAsync to InnerConnection (sender != _connection).
            if (_connection is null || _state is not (TransportState.Starting or TransportState.Started))
            {
                return Task.CompletedTask;
            }

            _publishConnectionBlocked = true;
            RecordConsumerPauseWindowLocked(TimeProvider.GetTimestamp(), startConfirmUnavailable: false);
            DisarmConsumerResumeTimerLocked();
            ctsToCancel = _publishBlockedCts;
            _publishBlockedCts = null;
            durableConsumers = _consumers.Where(static c => !c.Endpoint.Temporary).ToArray();
        }

        RabbitMqTransportLog.PublishConnectionBlocked(_logger, _transportName, RabbitMqTransportLog.SanitizeForLog(e.Reason));

        if (ctsToCancel is not null)
        {
            try
            {
                ctsToCancel.Cancel();
            }
            catch (ObjectDisposedException)
            {
            }
            finally
            {
                ctsToCancel.Dispose();
            }
        }

        foreach (var consumer in durableConsumers)
        {
            consumer.OnPublishConnectionUnavailable("publish-connection-blocked");
        }

        return Task.CompletedTask;
    }

    private Task OnConnectionUnblockedAsync(object sender, AsyncEventArgs e)
    {
        RabbitMqTransportConsumer[]? durableConsumers = null;
        CancellationTokenSource? previousBlockedCts;

        lock (_gate)
        {
            // AutorecoveringConnection delegates ConnectionUnblockedAsync to InnerConnection (sender != _connection).
            if (_connection is null || _state is not (TransportState.Starting or TransportState.Started))
            {
                return Task.CompletedTask;
            }

            _publishConnectionBlocked = false;
            _publishConfirmUnavailableStartTimestamp = 0;
            _publishConfirmUnavailableDuration = TimeSpan.Zero;
            _inUnavailableEpisode = false;
            previousBlockedCts = _publishBlockedCts;
            _publishBlockedCts = new CancellationTokenSource();

            if (_state == TransportState.Started && _connection is { IsOpen: true })
            {
                var now = TimeProvider.GetTimestamp();
                var remainingHold = GetRemainingHoldDwellLocked(now);
                if (remainingHold > TimeSpan.Zero)
                {
                    ArmConsumerResumeTimerLocked(remainingHold);
                }
                else
                {
                    _consumerPauseHoldStartTimestamp = 0;
                    _consumerPauseHoldDuration = TimeSpan.Zero;
                    _lastPublishRecoveredTimestamp = now;
                    durableConsumers = _consumers.Where(static c => !c.Endpoint.Temporary).ToArray();
                }
            }
            else if (_state == TransportState.Starting)
            {
                // No consumers have started yet; clear hold dwell so post-Start consumers do not stall without an armed timer.
                _consumerPauseHoldStartTimestamp = 0;
                _consumerPauseHoldDuration = TimeSpan.Zero;
            }
        }

        previousBlockedCts?.Dispose();
        RabbitMqTransportLog.PublishConnectionUnblocked(_logger, _transportName);

        if (durableConsumers is not null)
        {
            foreach (var consumer in durableConsumers)
            {
                consumer.OnPublishConnectionAvailable();
            }
        }

        return Task.CompletedTask;
    }

    private Task OnConsumerConnectionRecoverySucceededAsync(object sender, AsyncEventArgs e)
    {
        RabbitMqTransportLog.ConsumerConnectionRecovered(_logger, _transportName);
        var epoch = Volatile.Read(ref _consumerConnectionEpoch);

        RabbitMqTransportConsumer[] consumers;
        lock (_gate)
        {
            if (_consumerConnection is null || _state != TransportState.Started)
            {
                return Task.CompletedTask;
            }

            consumers = _consumers.ToArray();
        }

        foreach (var consumer in consumers)
        {
            consumer.OnConnectionRecovered(epoch);
        }

        return Task.CompletedTask;
    }

    private bool CanProvisionEndpointLocked(bool isTemporary) =>
        isTemporary
            ? (_separateConsumerConnection ? _consumerConnection : _connection) is { IsOpen: true }
            : _connection is { IsOpen: true } || (_separateConsumerConnection && _consumerConnection is { IsOpen: true });

    private async Task ProvisionCore(EndpointDefinition endpoint, CancellationToken cancellationToken)
    {
        RabbitMqValidation.ValidateEndpointDefinition(endpoint);
        cancellationToken.ThrowIfCancellationRequested();

        var newContractSet = new HashSet<MessageContractId>(endpoint.MessageTypes);
        var shouldDeclareNow = false;
        var reservedNew = false;

        // Reserve endpoint slot under lock BEFORE async broker declaration so concurrent conflicting Provisions fail deterministically.
        lock (_gate)
        {
            EnsureOperationalLocked();

            ValidateRetryTopologyLocked(endpoint);

            if (_endpoints.TryGetValue(endpoint.Name, out var existing))
            {
                if (existing.MessageTypes.SetEquals(newContractSet))
                {
                    shouldDeclareNow = !_declaredEndpoints.ContainsKey(endpoint.Name) && CanProvisionEndpointLocked(endpoint.Temporary);
                }
                else
                {
                    throw new InvalidOperationException(
                        $"Endpoint '{endpoint.Name}' is already provisioned with a different set of message contracts.");
                }
            }
            else
            {
                _endpoints.Add(endpoint.Name, new ProvisionedEndpointRecord(endpoint, newContractSet));
                if (endpoint.Temporary) _temporaryEndpointCount++;
                reservedNew = true;
                shouldDeclareNow = CanProvisionEndpointLocked(endpoint.Temporary);
            }
        }

        if (!shouldDeclareNow)
        {
            return;
        }

        try
        {
            await EnsureEndpointProvisionedOnBrokerAsync(endpoint, cancellationToken).ConfigureAwait(false);
        }
        catch (MessagingConfigurationException)
        {
            if (reservedNew)
            {
                lock (_gate)
                {
                    if (_endpoints.Remove(endpoint.Name) && endpoint.Temporary) _temporaryEndpointCount--;
                }
            }

            throw;
        }
        catch (Exception) when (_connectMode == RabbitMqStartupConnectMode.Background && !cancellationToken.IsCancellationRequested)
        {
            // In Background mode, keep the endpoint registered and retry provisioning with backoff (1s -> 30s).
            ScheduleBackgroundEndpointProvisionRetry(endpoint);
        }
        catch
        {
            if (reservedNew)
            {
                lock (_gate)
                {
                    if (_endpoints.Remove(endpoint.Name) && endpoint.Temporary) _temporaryEndpointCount--;
                }
            }

            throw;
        }
    }

    private async Task<TransportPublishResult> PublishCore(MessageEnvelope envelope, CancellationToken cancellationToken)
    {
        RabbitMqValidation.ValidateOutgoingEnvelope(envelope, _maxMessageSizeBytes, validateExchangeName: true);
        cancellationToken.ThrowIfCancellationRequested();

        var contractId = new MessageContractId(envelope.MessageType, envelope.SchemaVersion);
        var exchangeName = RabbitMqValidation.FormatContractExchangeName(envelope.MessageType, envelope.SchemaVersion);
        var props = RabbitMqEnvelopeMapper.ToBasicProperties(envelope);

        EnterInFlightPublish();
        try
        {
            using var timeoutCts = CreatePublishTimeoutCtsOrThrow("publish", cancellationToken, out var blockedToken);
            var slot = SelectIdleFirstSlot(_publisherSlots, ref _nextPublisherSlot, "publisher");
            var ct = timeoutCts.Token;

            for (var attempt = 0; attempt < 2; attempt++)
            {
                await WaitGateWithPublishTimeoutAsync(
                    slot.InFlightGate,
                    timeoutCts,
                    cancellationToken,
                    blockedToken,
                    ct).ConfigureAwait(false);

                IChannel? channel = null;
                ChannelSessionState? channelState = null;
                CancellationTokenSource? attemptCts = null;
                var enteredBrokerSection = false;
                var basicPublishInvoked = false;
                try
                {
                    await WaitGateWithPublishTimeoutAsync(
                        slot.WriteGate,
                        timeoutCts,
                        cancellationToken,
                        blockedToken,
                        ct).ConfigureAwait(false);

                    Task publishTask;
                    try
                    {
                        using var guard = slot.Guard.Enter();
                        channel = await slot.GetOrCreateChannelLockedAsync(
                            this,
                            onBeforeBrokerCreateChannel: () => enteredBrokerSection = true,
                            cancellationToken: ct).ConfigureAwait(false);
                        channelState = slot.TryAcquireChannelState(channel);
                        if (channelState is null || !channel.IsOpen || channelState.IsShutdownRequested)
                        {
                            throw new AlreadyClosedException(
                                TryGetCloseReasonSafe(channel, channelState)
                                ?? new ShutdownEventArgs(ShutdownInitiator.Peer, 200, "RabbitMQ channel closed before publish dispatch."));
                        }

                        attemptCts = CancellationTokenSource.CreateLinkedTokenSource(ct, channelState.ShutdownCts.Token);
                        var attemptCt = attemptCts.Token;

                        if (!_declaredExchanges.ContainsKey(exchangeName))
                        {
                            try
                            {
                                ct.ThrowIfCancellationRequested();
                                enteredBrokerSection = true;
                                await DeclareExchangeAndRebindEndpointsAsync(channel, exchangeName, contractId, attemptCt).ConfigureAwait(false);
                            }
                            catch (OperationInterruptedException ex) when (ex.ShutdownReason?.ReplyCode == Constants.PreconditionFailed)
                            {
                                _declaredExchanges.TryRemove(exchangeName, out _);
                                await slot.ResetChannelCoreAsync(channel).ConfigureAwait(false);
                                throw new MessagingConfigurationException(
                                    [$"RabbitMQ exchange declaration failed with PRECONDITION_FAILED (406) for exchange '{exchangeName}'. An existing exchange has incompatible type or arguments."]);
                            }
                        }

                        ct.ThrowIfCancellationRequested();
                        enteredBrokerSection = true;
                        if (TestHooks?.BeforeBasicPublish is { } beforePub)
                        {
                            await beforePub(ct).ConfigureAwait(false);
                        }

                        if (!channel.IsOpen || channelState.IsShutdownRequested)
                        {
                            throw new AlreadyClosedException(
                                TryGetCloseReasonSafe(channel, channelState)
                                ?? new ShutdownEventArgs(ShutdownInitiator.Peer, 200, "RabbitMQ channel closed before publish dispatch."));
                        }

                        basicPublishInvoked = true;
                        publishTask = channel.BasicPublishAsync(
                            exchange: exchangeName,
                            routingKey: string.Empty,
                            mandatory: false,
                            basicProperties: props,
                            body: envelope.Body,
                            cancellationToken: attemptCt).AsTask();
                    }
                    catch (Exception ex) when (ex is not PublishException and not MessagingConfigurationException)
                    {
                        if (channel is not null && (ex is not OperationCanceledException || enteredBrokerSection || !channel.IsOpen))
                        {
                            await slot.ResetChannelCoreAsync(channel).ConfigureAwait(false);
                        }

                        throw;
                    }
                    finally
                    {
                        slot.ReleaseWriteGate();
                    }

                    await publishTask.ConfigureAwait(false);

                    return _publisherConfirms
                        ? new TransportPublishResult(Confirmed: true, Routed: true)
                        : new TransportPublishResult(Confirmed: false, Routed: true, Reason: "Publisher confirms are disabled.");
                }
                catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested && IsDisposeRequested())
                {
                    if (enteredBrokerSection)
                    {
                        await slot.ResetChannelIfCurrentAsync(channel, GetSafeDisposeToken()).ConfigureAwait(false);
                    }

                    throw new InvalidOperationException("RabbitMqTransport is stopping or stopped.");
                }
                catch (ObjectDisposedException) when (IsDisposeRequested() || IsStoppingOrStopped())
                {
                    throw new InvalidOperationException("RabbitMqTransport is stopping or stopped.");
                }
                catch (ObjectDisposedException ex)
                {
                    _declaredExchanges.Clear();
                    await slot.ResetChannelIfCurrentAsync(channel, GetSafeDisposeToken()).ConfigureAwait(false);
                    throw CreatePublishUnavailableException($"RabbitMQ transport channel was disposed ({ex.GetType().Name}).");
                }
                catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested && blockedToken.IsCancellationRequested && !IsStoppingOrStopped())
                {
                    await slot.ResetChannelIfCurrentAsync(channel, GetSafeDisposeToken()).ConfigureAwait(false);
                    throw CreatePublishBlockedException();
                }
                catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested && timeoutCts.IsCancellationRequested)
                {
                    if (enteredBrokerSection)
                    {
                        await slot.ResetChannelIfCurrentAsync(channel, GetSafeDisposeToken()).ConfigureAwait(false);
                    }

                    if (IsPublishConnectionBlocked)
                    {
                        throw CreatePublishBlockedException();
                    }

                    throw CreatePublishTimeoutException(recordConfirmTimeout: enteredBrokerSection);
                }
                catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested
                    && !IsDisposeRequested()
                    && !blockedToken.IsCancellationRequested
                    && !timeoutCts.IsCancellationRequested
                    && channelState is { IsShutdownRequested: true })
                {
                    var (shouldRetry, mappedEx) = await HandleChannelShutdownCancellationAsync(
                        slot,
                        channel,
                        channelState,
                        attempt,
                        isSend: false,
                        basicPublishInvoked: basicPublishInvoked,
                        exchangeName: exchangeName).ConfigureAwait(false);
                    if (shouldRetry)
                    {
                        continue;
                    }

                    throw mappedEx!;
                }
                catch (PublishException)
                {
                    return new TransportPublishResult(Confirmed: false, Routed: true, Reason: "Broker negatively acknowledged the publish.");
                }
                catch (OperationInterruptedException ex) when (attempt == 0 && !IsStoppingOrStopped()
                    && IsChannelLevelRefusalForPublish(ex.ShutdownReason, TryGetOpenConnection(), basicPublishInvoked, exchangeName, isRetryAttempt0: true))
                {
                    // Refusal was pre-dispatch or provably targeted this exchange: clear cache, recreate channel, re-declare & re-bind once.
                    _declaredExchanges.TryRemove(exchangeName, out _);
                    await slot.ResetChannelIfCurrentAsync(channel, GetSafeDisposeToken()).ConfigureAwait(false);
                }
                catch (AlreadyClosedException ex) when (!basicPublishInvoked && attempt == 0 && !IsStoppingOrStopped())
                {
                    if (ex.ShutdownReason is { Initiator: not ShutdownInitiator.Application })
                    {
                        _declaredExchanges.Clear();
                    }
                    else
                    {
                        _declaredExchanges.TryRemove(exchangeName, out _);
                    }

                    await slot.ResetChannelIfCurrentAsync(channel, GetSafeDisposeToken()).ConfigureAwait(false);
                }
                catch (Exception ex) when (IsStoppingOrStopped() && ex is not OperationCanceledException)
                {
                    throw new InvalidOperationException("RabbitMqTransport is stopping or stopped.");
                }
                catch (AlreadyClosedException ex)
                {
                    _declaredExchanges.Clear();
                    await slot.ResetChannelIfCurrentAsync(channel, GetSafeDisposeToken()).ConfigureAwait(false);
                    if (IsChannelLevelRefusalForPublish(ex.ShutdownReason, TryGetOpenConnection(), basicPublishInvoked, exchangeName, isRetryAttempt0: false))
                        throw new MessagingException($"RabbitMQ refused the operation (replyCode={ex.ShutdownReason?.ReplyCode ?? 0}).");
                    throw CreatePublishUnavailableException(
                        $"RabbitMQ transport channel or connection is closed ({ex.GetType().Name}, replyCode={ex.ShutdownReason?.ReplyCode ?? 0}).");
                }
                catch (BrokerUnreachableException ex)
                {
                    _declaredExchanges.Clear();
                    await slot.ResetChannelIfCurrentAsync(channel, GetSafeDisposeToken()).ConfigureAwait(false);
                    throw CreatePublishUnavailableException($"RabbitMQ broker is unreachable ({ex.GetType().Name}).");
                }
                catch (ConnectFailureException ex)
                {
                    _declaredExchanges.Clear();
                    await slot.ResetChannelIfCurrentAsync(channel, GetSafeDisposeToken()).ConfigureAwait(false);
                    throw CreatePublishUnavailableException($"RabbitMQ broker connection failed ({ex.GetType().Name}).");
                }
                catch (IOException ex)
                {
                    _declaredExchanges.Clear();
                    await slot.ResetChannelIfCurrentAsync(channel, GetSafeDisposeToken()).ConfigureAwait(false);
                    throw CreatePublishUnavailableException($"RabbitMQ transport I/O failure ({ex.GetType().Name}).");
                }
                catch (SocketException ex)
                {
                    _declaredExchanges.Clear();
                    await slot.ResetChannelIfCurrentAsync(channel, GetSafeDisposeToken()).ConfigureAwait(false);
                    throw CreatePublishUnavailableException($"RabbitMQ transport socket failure ({ex.GetType().Name}).");
                }
                catch (OperationInterruptedException ex)
                {
                    var openConnection = TryGetOpenConnection();
                    var refusalForPublish = IsChannelLevelRefusalForPublish(ex.ShutdownReason, openConnection, basicPublishInvoked, exchangeName, isRetryAttempt0: false);
                    _declaredExchanges.TryRemove(exchangeName, out _);
                    await slot.ResetChannelIfCurrentAsync(channel, GetSafeDisposeToken()).ConfigureAwait(false);
                    if (refusalForPublish)
                        throw new MessagingException($"RabbitMQ refused the operation (replyCode={ex.ShutdownReason?.ReplyCode ?? 0}).");
                    if (IsConnectionLevelInterruption(ex) || IsChannelLevelRefusal(ex, openConnection))
                    {
                        _declaredExchanges.Clear();
                        throw CreatePublishUnavailableException(
                            $"RabbitMQ connection was interrupted during publish ({ex.GetType().Name}, replyCode={ex.ShutdownReason?.ReplyCode ?? 0}).");
                    }

                    throw new MessagingException($"RabbitMQ publish failed (replyCode={ex.ShutdownReason?.ReplyCode ?? 0}).");
                }
                finally
                {
                    attemptCts?.Dispose();
                    channelState?.ReleaseRef();
                    slot.ReleaseInFlightPermit();
                }
            }

            throw CreatePublishUnavailableException("RabbitMQ publish failed after channel recovery retry.");
        }
        finally
        {
            ExitInFlightPublish();
        }
    }

    private bool IsDisposeRequested()
    {
        try
        {
            return _disposeCts.IsCancellationRequested;
        }
        catch (ObjectDisposedException)
        {
            return true;
        }
    }

    private CancellationToken GetSafeDisposeToken()
    {
        try
        {
            return _disposeCts.Token;
        }
        catch (ObjectDisposedException)
        {
            return new CancellationToken(canceled: true);
        }
    }

    private void CancelDisposeToken()
    {
        try
        {
            _disposeCts.Cancel();
        }
        catch (ObjectDisposedException)
        {
        }
    }

    private static ShutdownEventArgs? TryGetCloseReasonSafe(IChannel? channel, ChannelSessionState? state = null)
    {
        if (state?.ShutdownReason is { } stateReason)
        {
            return stateReason;
        }

        if (channel is null)
        {
            return null;
        }

        try
        {
            return channel.CloseReason;
        }
        catch (ObjectDisposedException)
        {
            return null;
        }
    }

    private async Task WaitGateWithPublishTimeoutAsync(
        SemaphoreSlim gate,
        CancellationTokenSource timeoutCts,
        CancellationToken callerCancellationToken,
        CancellationToken blockedToken,
        CancellationToken ct)
    {
        if (!callerCancellationToken.IsCancellationRequested && IsDisposeRequested())
        {
            throw new InvalidOperationException("RabbitMqTransport is stopping or stopped.");
        }

        try
        {
            ct.ThrowIfCancellationRequested();
            if (gate.Wait(0, CancellationToken.None))
            {
                return;
            }

            await gate.WaitAsync(ct).ConfigureAwait(false);
        }
        catch (ObjectDisposedException) when (IsDisposeRequested() || IsStoppingOrStopped())
        {
            throw new InvalidOperationException("RabbitMqTransport is stopping or stopped.");
        }
        catch (OperationCanceledException) when (!callerCancellationToken.IsCancellationRequested && IsDisposeRequested())
        {
            throw new InvalidOperationException("RabbitMqTransport is stopping or stopped.");
        }
        catch (OperationCanceledException) when (!callerCancellationToken.IsCancellationRequested && blockedToken.IsCancellationRequested && !IsStoppingOrStopped())
        {
            throw CreatePublishBlockedException();
        }
        catch (OperationCanceledException) when (!callerCancellationToken.IsCancellationRequested && timeoutCts.IsCancellationRequested)
        {
            if (IsPublishConnectionBlocked)
            {
                throw CreatePublishBlockedException();
            }

            throw CreatePublishTimeoutException(recordConfirmTimeout: false);
        }
    }

    private async Task DeclareExchangeAndRebindEndpointsAsync(
        IChannel channel,
        string exchangeName,
        MessageContractId contractId,
        CancellationToken ct)
    {
        await channel.ExchangeDeclareAsync(
            exchange: exchangeName,
            type: ExchangeType.Fanout,
            durable: true,
            autoDelete: false,
            arguments: null,
            cancellationToken: ct).ConfigureAwait(false);

        // Re-bind any provisioned endpoints subscribed to this contract (handles out-of-band exchange deletion).
        string[] subscribedEndpoints;
        lock (_gate)
        {
            subscribedEndpoints = _endpoints.Values
                .Where(r => !r.Definition.Temporary && r.MessageTypes.Contains(contractId) && _declaredEndpoints.ContainsKey(r.Definition.Name))
                .Select(r => r.Definition.Name)
                .ToArray();
        }

        foreach (var endpointName in subscribedEndpoints)
        {
            await channel.QueueBindAsync(
                queue: endpointName,
                exchange: exchangeName,
                routingKey: string.Empty,
                arguments: null,
                cancellationToken: ct).ConfigureAwait(false);
        }

        _declaredExchanges.TryAdd(exchangeName, 0);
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
            using var timeoutCts = CreatePublishTimeoutCtsOrThrow("send", cancellationToken, out var blockedToken);
            var slot = SelectIdleFirstSlot(_publisherSlots, ref _nextPublisherSlot, "publisher");
            var ct = timeoutCts.Token;

            for (var attempt = 0; attempt < 2; attempt++)
            {
                await WaitGateWithPublishTimeoutAsync(
                    slot.InFlightGate,
                    timeoutCts,
                    cancellationToken,
                    blockedToken,
                    ct).ConfigureAwait(false);

                IChannel? channel = null;
                ChannelSessionState? channelState = null;
                CancellationTokenSource? attemptCts = null;
                var enteredBrokerSection = false;
                var basicPublishInvoked = false;
                try
                {
                    await WaitGateWithPublishTimeoutAsync(
                        slot.WriteGate,
                        timeoutCts,
                        cancellationToken,
                        blockedToken,
                        ct).ConfigureAwait(false);

                    Task publishTask;
                    try
                    {
                        using var guard = slot.Guard.Enter();
                        channel = await slot.GetOrCreateChannelLockedAsync(
                            this,
                            onBeforeBrokerCreateChannel: () => enteredBrokerSection = true,
                            cancellationToken: ct).ConfigureAwait(false);
                        channelState = slot.TryAcquireChannelState(channel);
                        if (channelState is null || !channel.IsOpen || channelState.IsShutdownRequested)
                        {
                            throw new AlreadyClosedException(
                                TryGetCloseReasonSafe(channel, channelState)
                                ?? new ShutdownEventArgs(ShutdownInitiator.Peer, 200, "RabbitMQ channel closed before send dispatch."));
                        }

                        attemptCts = CancellationTokenSource.CreateLinkedTokenSource(ct, channelState.ShutdownCts.Token);
                        var attemptCt = attemptCts.Token;

                        ct.ThrowIfCancellationRequested();
                        enteredBrokerSection = true;
                        if (TestHooks?.BeforeBasicPublish is { } beforePub)
                        {
                            await beforePub(ct).ConfigureAwait(false);
                        }

                        if (!channel.IsOpen || channelState.IsShutdownRequested)
                        {
                            throw new AlreadyClosedException(
                                TryGetCloseReasonSafe(channel, channelState)
                                ?? new ShutdownEventArgs(ShutdownInitiator.Peer, 200, "RabbitMQ channel closed before send dispatch."));
                        }

                        basicPublishInvoked = true;
                        publishTask = channel.BasicPublishAsync(
                            exchange: string.Empty,
                            routingKey: destination,
                            mandatory: true,
                            basicProperties: props,
                            body: envelope.Body,
                            cancellationToken: attemptCt).AsTask();
                    }
                    catch (Exception ex) when (ex is not PublishException and not MessagingConfigurationException)
                    {
                        if (channel is not null && (ex is not OperationCanceledException || enteredBrokerSection || !channel.IsOpen))
                        {
                            await slot.ResetChannelCoreAsync(channel).ConfigureAwait(false);
                        }

                        throw;
                    }
                    finally
                    {
                        slot.ReleaseWriteGate();
                    }

                    await publishTask.ConfigureAwait(false);

                    return _publisherConfirms
                        ? new TransportPublishResult(Confirmed: true, Routed: true)
                        : new TransportPublishResult(Confirmed: false, Routed: true, Reason: "Publisher confirms are disabled.");
                }
                catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested && IsDisposeRequested())
                {
                    if (enteredBrokerSection)
                    {
                        await slot.ResetChannelIfCurrentAsync(channel, GetSafeDisposeToken()).ConfigureAwait(false);
                    }

                    throw new InvalidOperationException("RabbitMqTransport is stopping or stopped.");
                }
                catch (ObjectDisposedException) when (IsDisposeRequested() || IsStoppingOrStopped())
                {
                    throw new InvalidOperationException("RabbitMqTransport is stopping or stopped.");
                }
                catch (ObjectDisposedException ex)
                {
                    _declaredExchanges.Clear();
                    await slot.ResetChannelIfCurrentAsync(channel, GetSafeDisposeToken()).ConfigureAwait(false);
                    throw CreatePublishUnavailableException($"RabbitMQ transport channel was disposed ({ex.GetType().Name}).");
                }
                catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested && blockedToken.IsCancellationRequested && !IsStoppingOrStopped())
                {
                    await slot.ResetChannelIfCurrentAsync(channel, GetSafeDisposeToken()).ConfigureAwait(false);
                    throw CreatePublishBlockedException();
                }
                catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested && timeoutCts.IsCancellationRequested)
                {
                    if (enteredBrokerSection)
                    {
                        await slot.ResetChannelIfCurrentAsync(channel, GetSafeDisposeToken()).ConfigureAwait(false);
                    }

                    if (IsPublishConnectionBlocked)
                    {
                        throw CreatePublishBlockedException();
                    }

                    throw CreatePublishTimeoutException(recordConfirmTimeout: enteredBrokerSection);
                }
                catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested
                    && !IsDisposeRequested()
                    && !blockedToken.IsCancellationRequested
                    && !timeoutCts.IsCancellationRequested
                    && channelState is { IsShutdownRequested: true })
                {
                    var (shouldRetry, mappedEx) = await HandleChannelShutdownCancellationAsync(
                        slot,
                        channel,
                        channelState,
                        attempt,
                        isSend: true,
                        basicPublishInvoked: basicPublishInvoked,
                        exchangeName: string.Empty).ConfigureAwait(false);
                    if (shouldRetry)
                    {
                        continue;
                    }

                    throw mappedEx!;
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
                    // Nack without basic.return (e.g. quorum queue reject-publish overflow): routed=true, confirmed=false (B2/C2).
                    return new TransportPublishResult(
                        Confirmed: false,
                        Routed: true,
                        Reason: "Broker negatively acknowledged the send.");
                }
                catch (Exception ex) when (IsStoppingOrStopped() && ex is not OperationCanceledException)
                {
                    throw new InvalidOperationException("RabbitMqTransport is stopping or stopped.");
                }
                catch (OperationInterruptedException ex) when (attempt == 0 && !IsStoppingOrStopped()
                    && ((!basicPublishInvoked && ex is AlreadyClosedException)
                        || IsChannelLevelRefusalForPublish(ex.ShutdownReason, TryGetOpenConnection(), basicPublishInvoked, string.Empty, isRetryAttempt0: true)))
                {
                    if (ex.ShutdownReason is { Initiator: not ShutdownInitiator.Application })
                    {
                        _declaredExchanges.Clear();
                    }

                    await slot.ResetChannelIfCurrentAsync(channel, GetSafeDisposeToken()).ConfigureAwait(false);
                }
                catch (AlreadyClosedException ex)
                {
                    await slot.ResetChannelIfCurrentAsync(channel, GetSafeDisposeToken()).ConfigureAwait(false);
                    if (IsChannelLevelRefusalForPublish(ex.ShutdownReason, TryGetOpenConnection(), basicPublishInvoked, string.Empty, isRetryAttempt0: false))
                        throw new MessagingException($"RabbitMQ refused the operation (replyCode={ex.ShutdownReason?.ReplyCode ?? 0}).");
                    throw CreatePublishUnavailableException(
                        $"RabbitMQ transport channel or connection is closed ({ex.GetType().Name}, replyCode={ex.ShutdownReason?.ReplyCode ?? 0}).");
                }
                catch (BrokerUnreachableException ex)
                {
                    await slot.ResetChannelIfCurrentAsync(channel, GetSafeDisposeToken()).ConfigureAwait(false);
                    throw CreatePublishUnavailableException($"RabbitMQ broker is unreachable ({ex.GetType().Name}).");
                }
                catch (ConnectFailureException ex)
                {
                    await slot.ResetChannelIfCurrentAsync(channel, GetSafeDisposeToken()).ConfigureAwait(false);
                    throw CreatePublishUnavailableException($"RabbitMQ broker connection failed ({ex.GetType().Name}).");
                }
                catch (IOException ex)
                {
                    await slot.ResetChannelIfCurrentAsync(channel, GetSafeDisposeToken()).ConfigureAwait(false);
                    throw CreatePublishUnavailableException($"RabbitMQ transport I/O failure ({ex.GetType().Name}).");
                }
                catch (SocketException ex)
                {
                    await slot.ResetChannelIfCurrentAsync(channel, GetSafeDisposeToken()).ConfigureAwait(false);
                    throw CreatePublishUnavailableException($"RabbitMQ transport socket failure ({ex.GetType().Name}).");
                }
                catch (OperationInterruptedException ex)
                {
                    var openConnection = TryGetOpenConnection();
                    var refusalForPublish = IsChannelLevelRefusalForPublish(ex.ShutdownReason, openConnection, basicPublishInvoked, string.Empty, isRetryAttempt0: false);
                    await slot.ResetChannelIfCurrentAsync(channel, GetSafeDisposeToken()).ConfigureAwait(false);
                    if (refusalForPublish)
                        throw new MessagingException($"RabbitMQ refused the operation (replyCode={ex.ShutdownReason?.ReplyCode ?? 0}).");
                    if (IsConnectionLevelInterruption(ex) || IsChannelLevelRefusal(ex, openConnection))
                    {
                        throw CreatePublishUnavailableException(
                            $"RabbitMQ connection was interrupted during send ({ex.GetType().Name}, replyCode={ex.ShutdownReason?.ReplyCode ?? 0}).");
                    }

                    throw new MessagingException($"RabbitMQ send failed (replyCode={ex.ShutdownReason?.ReplyCode ?? 0}).");
                }
                finally
                {
                    attemptCts?.Dispose();
                    channelState?.ReleaseRef();
                    slot.ReleaseInFlightPermit();
                }
            }

            throw CreatePublishUnavailableException("RabbitMQ send failed after channel recovery retry.");
        }
        finally
        {
            ExitInFlightPublish();
        }
    }

    private async Task<IReadOnlyList<TransportBatchResult>> PublishBatchCore(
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

        EnterInFlightPublish();
        try
        {
            EnsurePublishOperationalOrThrow("publish batch");

            var count = items.Count;
            var results = new TransportBatchResult?[count];
            var isSend = new bool[count];
            var exchanges = new string[count];
            var routingKeys = new string[count];
            var mandatory = new bool[count];
            var props = new BasicProperties?[count];
            var publishExchanges = new Dictionary<string, MessageContractId>(StringComparer.Ordinal);

            // Validate all items upfront (§1.1, §4.7).
            for (var i = 0; i < count; i++)
            {
                var item = items[i];
                if (item.Envelope is null)
                {
                    results[i] = new TransportBatchResult(new ArgumentNullException(nameof(items), $"Batch item at index {i} has a null envelope."));
                    continue;
                }

                isSend[i] = item.Destination is not null;
                try
                {
                    RabbitMqValidation.ValidateOutgoingEnvelope(item.Envelope, _maxMessageSizeBytes, validateExchangeName: !isSend[i]);
                    if (isSend[i])
                    {
                        RabbitMqValidation.ValidateRoutingKey(item.Destination!, nameof(items));
                    }
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    results[i] = new TransportBatchResult(ex);
                    continue;
                }

                props[i] = RabbitMqEnvelopeMapper.ToBasicProperties(item.Envelope);
                if (isSend[i])
                {
                    exchanges[i] = string.Empty;
                    routingKeys[i] = item.Destination!;
                    mandatory[i] = true;
                }
                else
                {
                    var exchangeName = RabbitMqValidation.FormatContractExchangeName(item.Envelope.MessageType, item.Envelope.SchemaVersion);
                    exchanges[i] = exchangeName;
                    routingKeys[i] = string.Empty;
                    mandatory[i] = false;
                }
            }

            TestHooks?.BeforeBatchAcquireSlot?.Invoke();
            cancellationToken.ThrowIfCancellationRequested();
            if (!TryCreatePublishTimeoutCts("publish batch", cancellationToken, out var timeoutCts, out var blockedToken, out var unavailableError))
            {
                for (var i = 0; i < count; i++)
                {
                    results[i] ??= new TransportBatchResult(unavailableError!);
                }

                return FinalizeBatchResults(results);
            }

            using var timeoutCtsLifetime = timeoutCts!;
            var slot = SelectIdleFirstSlot(_publisherSlots, ref _nextPublisherSlot, "publisher");
            var ct = timeoutCtsLifetime.Token;
            var batchConfirmTimeoutRecorded = false;
            TransportUnavailableException? sharedBatchTimeoutEx = null;

            TransportUnavailableException GetBatchTimeoutException()
            {
                if (!batchConfirmTimeoutRecorded)
                {
                    batchConfirmTimeoutRecorded = true;
                    sharedBatchTimeoutEx = CreateBatchTimeoutException(recordConfirmTimeout: true);
                }

                return sharedBatchTimeoutEx!;
            }

            TransportUnavailableException? sharedClientWaitTimeoutEx = null;
            TransportUnavailableException GetClientGateTimeoutException() =>
                sharedClientWaitTimeoutEx ??= CreateBatchTimeoutException(recordConfirmTimeout: false);

            for (var attempt = 0; attempt < 2; attempt++)
            {
                var hasRemaining = false;
                publishExchanges.Clear();
                for (var i = 0; i < count; i++)
                {
                    if (results[i] is not null)
                    {
                        continue;
                    }

                    hasRemaining = true;
                    if (!isSend[i] && !_declaredExchanges.ContainsKey(exchanges[i]))
                    {
                        publishExchanges.TryAdd(exchanges[i], new MessageContractId(items[i].Envelope.MessageType, items[i].Envelope.SchemaVersion));
                    }
                }

                if (!hasRemaining)
                {
                    break;
                }

                var publishTasks = new Task?[count];
                var itemChannels = new IChannel?[count];
                var itemChannelStates = new ChannelSessionState?[count];
                var itemBasicPublishInvoked = new bool[count];
                var attemptChannelStates = new List<ChannelSessionState>();
                var attemptLinkedCts = new List<CancellationTokenSource>();
                IChannel? attemptChannel = null;
                var declareRetryNeeded = false;
                var enteredBrokerPublishWait = false;
                var timedOutWaitingForClientGate = false;
                var nextIndex = 0;

                TransportUnavailableException ResolveBatchHelperTimeoutException(bool enteredBrokerRpcWait)
                {
                    if (enteredBrokerRpcWait)
                    {
                        enteredBrokerPublishWait = true;
                        return GetBatchTimeoutException();
                    }

                    if (!cancellationToken.IsCancellationRequested
                        && !IsDisposeRequested()
                        && !IsStoppingOrStopped()
                        && !blockedToken.IsCancellationRequested
                        && timeoutCtsLifetime.IsCancellationRequested)
                    {
                        timedOutWaitingForClientGate = true;
                    }

                    return GetClientGateTimeoutException();
                }

                try
                {
                    async Task<(bool CallerCancelled, bool NeedsChannelReset, bool RefusalForPublish, IChannel? ResetChannel, OperationInterruptedException? DeferredInterrupted)> HarvestSingleBatchTaskAsync(
                        int idx,
                        Task task)
                    {
                        try
                        {
                            await task.ConfigureAwait(false);
                            results[idx] = new TransportBatchResult(_publisherConfirms
                                ? new TransportPublishResult(Confirmed: true, Routed: true)
                                : new TransportPublishResult(Confirmed: false, Routed: true, Reason: "Publisher confirms are disabled."));
                            return default;
                        }
                        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                        {
                            return (true, true, false, null, null);
                        }
                        catch (OperationCanceledException) when (blockedToken.IsCancellationRequested && !IsStoppingOrStopped())
                        {
                            results[idx] = new TransportBatchResult(CreatePublishBlockedException());
                            return (false, true, false, null, null);
                        }
                        catch (OperationCanceledException) when (IsDisposeRequested() || IsStoppingOrStopped())
                        {
                            results[idx] = new TransportBatchResult(CreatePublishUnavailableException("RabbitMqTransport is stopping or stopped."));
                            return (false, true, false, null, null);
                        }
                        catch (OperationCanceledException) when (timeoutCtsLifetime.IsCancellationRequested)
                        {
                            results[idx] = new TransportBatchResult(IsPublishConnectionBlocked
                                ? CreatePublishBlockedException()
                                : GetBatchTimeoutException());
                            return (false, true, false, null, null);
                        }
                        catch (OperationCanceledException) when (itemChannelStates[idx] is { IsShutdownRequested: true } shutState)
                        {
                            var openConnection = TryGetOpenConnection();
                            var reason = shutState.ShutdownReason;
                            var invoked = itemBasicPublishInvoked[idx];
                            var targetExchange = isSend[idx] ? string.Empty : exchanges[idx];
                            var isChannelRefusal = IsChannelLevelRefusal(reason, openConnection);
                            var isRefusalForPublish = IsChannelLevelRefusalForPublish(
                                reason,
                                openConnection,
                                invoked,
                                targetExchange,
                                isRetryAttempt0: attempt == 0);
                            var interruptedEx = reason is not null ? new AlreadyClosedException(reason) : null;

                            if (attempt == 0 && (isRefusalForPublish || (isChannelRefusal && interruptedEx is not null)))
                            {
                                if (!isSend[idx] && isRefusalForPublish)
                                {
                                    _declaredExchanges.TryRemove(exchanges[idx], out _);
                                }

                                return (false, true, isRefusalForPublish, itemChannels[idx], interruptedEx);
                            }

                            results[idx] = new TransportBatchResult(interruptedEx is not null && isRefusalForPublish
                                ? MapChannelInterruptedException(interruptedEx, isSend[idx], exchanges[idx])
                                : CreatePublishUnavailableException(
                                    $"RabbitMQ batch item aborted due to channel shutdown or reset (replyCode={reason?.ReplyCode ?? 0})."));
                            return (false, true, false, itemChannels[idx], null);
                        }
                    catch (PublishException ex) when (ex.IsReturn)
                    {
                        results[idx] = new TransportBatchResult(new TransportPublishResult(
                            Confirmed: _publisherConfirms,
                            Routed: false,
                            Reason: "Destination endpoint is unroutable."));
                        return default;
                    }
                    catch (PublishException)
                    {
                        results[idx] = new TransportBatchResult(new TransportPublishResult(
                            Confirmed: false,
                            Routed: true,
                            Reason: isSend[idx] ? "Broker negatively acknowledged the send." : "Broker negatively acknowledged the publish."));
                        return default;
                    }
                    catch (OperationInterruptedException ex)
                    {
                        if (ex.ShutdownReason?.Initiator == ShutdownInitiator.Application)
                        {
                            if (cancellationToken.IsCancellationRequested)
                            {
                                return (true, true, false, null, null);
                            }

                            if (blockedToken.IsCancellationRequested && !IsStoppingOrStopped())
                            {
                                results[idx] = new TransportBatchResult(CreatePublishBlockedException());
                                return (false, true, false, itemChannels[idx], null);
                            }

                            if (IsDisposeRequested() || IsStoppingOrStopped())
                            {
                                results[idx] = new TransportBatchResult(CreatePublishUnavailableException("RabbitMqTransport is stopping or stopped."));
                                return (false, true, false, itemChannels[idx], null);
                            }

                            if (timeoutCtsLifetime.IsCancellationRequested)
                            {
                                var isBrokerConfirmTimeout = itemBasicPublishInvoked[idx]
                                    || (enteredBrokerPublishWait && (!timedOutWaitingForClientGate || batchConfirmTimeoutRecorded));
                                results[idx] = new TransportBatchResult(IsPublishConnectionBlocked
                                    ? CreatePublishBlockedException()
                                    : (isBrokerConfirmTimeout ? GetBatchTimeoutException() : GetClientGateTimeoutException()));
                                return (false, true, false, itemChannels[idx], null);
                            }
                        }

                        if (IsDisposeRequested() || IsStoppingOrStopped())
                        {
                            results[idx] = new TransportBatchResult(CreatePublishUnavailableException("RabbitMqTransport is stopping or stopped."));
                            return (false, true, false, itemChannels[idx], null);
                        }

                        var openConnection = TryGetOpenConnection();
                        var invoked = itemBasicPublishInvoked[idx];
                        var targetExchange = isSend[idx] ? string.Empty : exchanges[idx];
                        var isChannelOpenPerCallRefusal = ex is not AlreadyClosedException
                            && openConnection is { IsOpen: true }
                            && itemChannels[idx] is { IsOpen: true }
                            && itemChannelStates[idx] is not { IsShutdownRequested: true }
                            && ex.ShutdownReason is { Initiator: ShutdownInitiator.Peer, ReplyCode: Constants.AccessRefused or Constants.NotFound }
                            && (!isSend[idx] || ex.ShutdownReason.ReplyCode == Constants.AccessRefused)
                            && !IsChannelLevelRefusalForDifferentExchange(ex.ShutdownReason, targetExchange, Volatile.Read(ref _virtualHost));
                        var isRefusalForPublish = IsChannelLevelRefusalForPublish(
                            ex.ShutdownReason,
                            openConnection,
                            invoked,
                            targetExchange,
                            isRetryAttempt0: attempt == 0) || isChannelOpenPerCallRefusal;
                        var isChannelRefusal = IsChannelLevelRefusal(ex, openConnection);

                        // On attempt 0, defer channel-refusal candidates to the post-harvest pass (which isolates
                        // upstream dispatched siblings vs the refusing exchange and downstream frames).
                        if (attempt == 0 && (isRefusalForPublish || (ex is AlreadyClosedException && isChannelRefusal)))
                        {
                            if (!isSend[idx] && isRefusalForPublish)
                            {
                                _declaredExchanges.TryRemove(exchanges[idx], out _);
                            }

                            return (false, true, isRefusalForPublish, itemChannels[idx], ex);
                        }

                        results[idx] = new TransportBatchResult(isRefusalForPublish
                            ? MapChannelInterruptedException(ex, isSend[idx], exchanges[idx])
                            : CreatePublishUnavailableException(
                                $"RabbitMQ batch item aborted due to channel interruption (replyCode={ex.ShutdownReason?.ReplyCode ?? 0})."));
                        return (false, true, false, itemChannels[idx], null);
                    }
                    catch (Exception ex) when (ex is BrokerUnreachableException or ConnectFailureException or IOException or SocketException)
                    {
                        _declaredExchanges.Clear();
                        results[idx] = new TransportBatchResult(
                            CreatePublishUnavailableException($"RabbitMQ transport I/O or connectivity failure ({ex.GetType().Name})."));
                        return (false, true, false, itemChannels[idx], null);
                    }
                    catch (ObjectDisposedException) when (IsDisposeRequested() || IsStoppingOrStopped())
                    {
                        results[idx] = new TransportBatchResult(CreatePublishUnavailableException("RabbitMqTransport is stopping or stopped."));
                        return (false, true, false, itemChannels[idx], null);
                    }
                    catch (ObjectDisposedException ex)
                    {
                        _declaredExchanges.Clear();
                        results[idx] = new TransportBatchResult(
                            CreatePublishUnavailableException($"RabbitMQ transport channel was disposed ({ex.GetType().Name})."));
                        return (false, true, false, itemChannels[idx], null);
                    }
                    catch (Exception ex)
                    {
                        results[idx] = new TransportBatchResult(ex);
                        return default;
                    }
                }

                async Task<bool> ObserveAndHarvestBatchTasksAsync(
                    int limit,
                    Exception? fallbackException,
                    bool leaveRefusalsForRetry)
                {
                    var sawCallerCancel = false;
                    for (var idx = 0; idx < limit; idx++)
                    {
                        if (results[idx] is not null)
                        {
                            continue;
                        }

                        var task = publishTasks[idx];
                        if (task is null)
                        {
                            continue;
                        }

                        if (sawCallerCancel)
                        {
                            try
                            {
                                await task.ConfigureAwait(false);
                            }
                            catch
                            {
                            }

                            continue;
                        }

                        var outcome = await HarvestSingleBatchTaskAsync(idx, task).ConfigureAwait(false);
                        if (outcome.CallerCancelled)
                        {
                            sawCallerCancel = true;
                            continue;
                        }

                        if (results[idx] is null && outcome.DeferredInterrupted is { } interrupted)
                        {
                            if (!leaveRefusalsForRetry || !outcome.RefusalForPublish)
                            {
                                var refusalForItem = (interrupted is not AlreadyClosedException && outcome.RefusalForPublish)
                                    || IsChannelLevelRefusalForPublish(
                                        interrupted.ShutdownReason,
                                        TryGetOpenConnection(),
                                        itemBasicPublishInvoked[idx],
                                        isSend[idx] ? string.Empty : exchanges[idx],
                                        isRetryAttempt0: false);
                                results[idx] = new TransportBatchResult(
                                    fallbackException ?? (refusalForItem
                                        ? MapChannelInterruptedException(interrupted, isSend[idx], exchanges[idx])
                                        : CreatePublishUnavailableException(
                                            $"RabbitMQ batch item aborted due to sibling channel refusal or interruption (replyCode={interrupted.ShutdownReason?.ReplyCode ?? 0}).")));
                            }
                        }
                    }

                    return sawCallerCancel;
                }

                var stopEmitting = false;
                while (nextIndex < count && !stopEmitting)
                {
                    while (nextIndex < count && results[nextIndex] is not null)
                    {
                        nextIndex++;
                    }

                    if (nextIndex >= count)
                    {
                        break;
                    }

                    if (ct.IsCancellationRequested)
                    {
                        if (!cancellationToken.IsCancellationRequested
                            && !IsDisposeRequested()
                            && !IsStoppingOrStopped()
                            && !blockedToken.IsCancellationRequested
                            && timeoutCtsLifetime.IsCancellationRequested)
                        {
                            timedOutWaitingForClientGate = true;
                        }

                        break;
                    }

                    var firstPermitHeld = false;
                    var writeGateHeld = false;
                    var waitingOnClientGate = true;
                    try
                    {
                        if (!slot.InFlightGate.Wait(0, CancellationToken.None))
                        {
                            await slot.InFlightGate.WaitAsync(ct).ConfigureAwait(false);
                        }

                        firstPermitHeld = true;

                        if (!slot.WriteGate.Wait(0, CancellationToken.None))
                        {
                            await slot.WriteGate.WaitAsync(ct).ConfigureAwait(false);
                        }

                        writeGateHeld = true;
                        if (ct.IsCancellationRequested)
                        {
                            if (!cancellationToken.IsCancellationRequested
                                && !IsDisposeRequested()
                                && !IsStoppingOrStopped()
                                && !blockedToken.IsCancellationRequested
                                && timeoutCtsLifetime.IsCancellationRequested)
                            {
                                timedOutWaitingForClientGate = true;
                            }

                            break;
                        }

                        waitingOnClientGate = false;

                        using var guard = slot.Guard.Enter();

                        if (attemptChannel is not null && (!ReferenceEquals(slot.CurrentChannel, attemptChannel) || !attemptChannel.IsOpen))
                        {
                            // Another operation reset or closed the channel while we waited for permits; stop emitting and observe in-flight tasks cleanly.
                            break;
                        }

                        publishExchanges.Clear();
                        for (var i = nextIndex; i < count; i++)
                        {
                            if (results[i] is null && !isSend[i] && !_declaredExchanges.ContainsKey(exchanges[i]))
                            {
                                publishExchanges.TryAdd(exchanges[i], new MessageContractId(items[i].Envelope.MessageType, items[i].Envelope.SchemaVersion));
                            }
                        }

                        var exchangeList = publishExchanges.ToArray();
                        IChannel? channel;
                        try
                        {
                            (channel, declareRetryNeeded) = await GetChannelAndDeclareExchangesForBatchLockedAsync(
                                slot,
                                exchangeList,
                                results,
                                exchanges,
                                isSend,
                                attempt,
                                ResolveBatchHelperTimeoutException,
                                cancellationToken,
                                timeoutCtsLifetime.Token,
                                ct).ConfigureAwait(false);
                        }
                        catch (TransportUnavailableException ex) when (attempt > 0 || nextIndex > 0 || blockedToken.IsCancellationRequested || (!cancellationToken.IsCancellationRequested && timeoutCtsLifetime.IsCancellationRequested))
                        {
                            if (!ReferenceEquals(ex, sharedClientWaitTimeoutEx))
                            {
                                await slot.ResetChannelCoreAsync(slot.CurrentChannel).ConfigureAwait(false);
                            }

                            if (await ObserveAndHarvestBatchTasksAsync(nextIndex, ex, leaveRefusalsForRetry: false).ConfigureAwait(false))
                            {
                                throw new OperationCanceledException(cancellationToken);
                            }

                            for (var i = 0; i < count; i++)
                            {
                                results[i] ??= new TransportBatchResult(ex);
                            }

                            return FinalizeBatchResults(results);
                        }

                        if (declareRetryNeeded)
                        {
                            break;
                        }

                        attemptChannel ??= channel;
                        if (channel is null || !ReferenceEquals(channel, attemptChannel) || !channel.IsOpen)
                        {
                            break;
                        }

                        var chunkState = slot.TryAcquireChannelState(channel);
                        if (chunkState is not null)
                        {
                            attemptChannelStates.Add(chunkState);
                        }

                        if (chunkState is null || chunkState.IsShutdownRequested)
                        {
                            break;
                        }

                        var chunkLinkedCts = CancellationTokenSource.CreateLinkedTokenSource(ct, chunkState.ShutdownCts.Token);
                        attemptLinkedCts.Add(chunkLinkedCts);
                        var itemCt = chunkLinkedCts.Token;

                        while (nextIndex < count)
                        {
                            if (results[nextIndex] is not null)
                            {
                                nextIndex++;
                                continue;
                            }

                            if (!firstPermitHeld && !slot.InFlightGate.Wait(0, CancellationToken.None))
                            {
                                break;
                            }

                            var permitHeld = true;
                            firstPermitHeld = false;

                            if (itemCt.IsCancellationRequested)
                            {
                                slot.ReleaseInFlightPermit();
                                permitHeld = false;
                                if (ct.IsCancellationRequested
                                    && !cancellationToken.IsCancellationRequested
                                    && !IsDisposeRequested()
                                    && !IsStoppingOrStopped()
                                    && !blockedToken.IsCancellationRequested
                                    && timeoutCtsLifetime.IsCancellationRequested
                                    && !chunkState.IsShutdownRequested)
                                {
                                    timedOutWaitingForClientGate = true;
                                }

                                stopEmitting = true;
                                break;
                            }

                            if (!channel.IsOpen || chunkState.IsShutdownRequested)
                            {
                                slot.ReleaseInFlightPermit();
                                permitHeld = false;
                                var closeReason = TryGetCloseReasonSafe(channel, chunkState)
                                    ?? new ShutdownEventArgs(ShutdownInitiator.Peer, 200, "RabbitMQ channel closed before publish dispatch.");
                                await slot.ResetChannelCoreAsync(channel).ConfigureAwait(false);
                                itemChannelStates[nextIndex] = chunkState;
                                itemChannels[nextIndex] = channel;
                                publishTasks[nextIndex] = Task.FromException(new AlreadyClosedException(closeReason));
                                nextIndex++;
                                stopEmitting = true;
                                break;
                            }

                            var i = nextIndex;
                            nextIndex++;

                            if (ct.IsCancellationRequested)
                            {
                                slot.ReleaseInFlightPermit();
                                permitHeld = false;
                                if (!cancellationToken.IsCancellationRequested
                                    && !IsDisposeRequested()
                                    && !IsStoppingOrStopped()
                                    && !blockedToken.IsCancellationRequested
                                    && timeoutCtsLifetime.IsCancellationRequested)
                                {
                                    timedOutWaitingForClientGate = true;
                                }

                                stopEmitting = true;
                                break;
                            }

                            enteredBrokerPublishWait = true;
                            if (TestHooks?.BeforeBasicPublish is { } beforePub)
                            {
                                try
                                {
                                    await beforePub(ct).ConfigureAwait(false);
                                }
                                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                                {
                                    slot.ReleaseInFlightPermit();
                                    permitHeld = false;
                                    await slot.ResetChannelCoreAsync(channel).ConfigureAwait(false);
                                    itemChannelStates[i] = chunkState;
                                    itemChannels[i] = channel;
                                    publishTasks[i] = Task.FromCanceled(ct);
                                    stopEmitting = true;
                                    break;
                                }
                                catch (Exception hookEx)
                                {
                                    slot.ReleaseInFlightPermit();
                                    permitHeld = false;
                                    publishTasks[i] = Task.FromException(hookEx);
                                    if (!channel.IsOpen)
                                    {
                                        await slot.ResetChannelCoreAsync(channel).ConfigureAwait(false);
                                        stopEmitting = true;
                                        break;
                                    }

                                    continue;
                                }
                            }

                            if (!channel.IsOpen || chunkState.IsShutdownRequested)
                            {
                                slot.ReleaseInFlightPermit();
                                permitHeld = false;
                                var closeReason = TryGetCloseReasonSafe(channel, chunkState)
                                    ?? new ShutdownEventArgs(ShutdownInitiator.Peer, 200, "RabbitMQ channel closed before publish dispatch.");
                                await slot.ResetChannelCoreAsync(channel).ConfigureAwait(false);
                                itemChannelStates[i] = chunkState;
                                itemChannels[i] = channel;
                                publishTasks[i] = Task.FromException(new AlreadyClosedException(closeReason));
                                stopEmitting = true;
                                break;
                            }

                            try
                            {
                                itemBasicPublishInvoked[i] = true;
                                var rawTask = channel.BasicPublishAsync(
                                    exchange: exchanges[i],
                                    routingKey: routingKeys[i],
                                    mandatory: mandatory[i],
                                    basicProperties: props[i]!,
                                    body: items[i].Envelope.Body,
                                    cancellationToken: itemCt).AsTask();
                                itemChannels[i] = channel;
                                itemChannelStates[i] = chunkState;

                                if (rawTask.IsCompleted)
                                {
                                    slot.ReleaseInFlightPermit();
                                    permitHeld = false;
                                    publishTasks[i] = rawTask;
                                }
                                else
                                {
                                    publishTasks[i] = AwaitAndReleaseSlotPermitAsync(rawTask, slot);
                                    permitHeld = false;
                                }
                            }
                            catch (OperationCanceledException) when (itemCt.IsCancellationRequested)
                            {
                                if (permitHeld)
                                {
                                    slot.ReleaseInFlightPermit();
                                }

                                await slot.ResetChannelCoreAsync(channel).ConfigureAwait(false);
                                itemChannels[i] = channel;
                                itemChannelStates[i] = chunkState;
                                publishTasks[i] = Task.FromCanceled(itemCt);
                                stopEmitting = true;
                                break;
                            }
                            catch (Exception syncEx)
                            {
                                if (permitHeld)
                                {
                                    slot.ReleaseInFlightPermit();
                                }

                                itemChannels[i] = channel;
                                itemChannelStates[i] = chunkState;
                                publishTasks[i] = Task.FromException(syncEx);
                                if (!channel.IsOpen || chunkState.IsShutdownRequested)
                                {
                                    await slot.ResetChannelCoreAsync(channel).ConfigureAwait(false);
                                    stopEmitting = true;
                                    break;
                                }
                            }
                        }
                    }
                    catch (ObjectDisposedException) when (IsDisposeRequested() || IsStoppingOrStopped())
                    {
                        if (writeGateHeld)
                        {
                            await slot.ResetChannelCoreAsync(slot.CurrentChannel).ConfigureAwait(false);
                        }

                        var stoppedEx = CreatePublishUnavailableException("RabbitMqTransport is stopping or stopped.");
                        if (await ObserveAndHarvestBatchTasksAsync(nextIndex, stoppedEx, leaveRefusalsForRetry: false).ConfigureAwait(false))
                        {
                            throw new OperationCanceledException(cancellationToken);
                        }

                        for (var i = 0; i < count; i++)
                        {
                            results[i] ??= new TransportBatchResult(stoppedEx);
                        }

                        return FinalizeBatchResults(results);
                    }
                    catch (ObjectDisposedException ex)
                    {
                        if (writeGateHeld)
                        {
                            await slot.ResetChannelCoreAsync(slot.CurrentChannel).ConfigureAwait(false);
                        }

                        _declaredExchanges.Clear();
                        var disposedEx = CreatePublishUnavailableException($"RabbitMQ transport channel was disposed ({ex.GetType().Name}).");
                        if (nextIndex > 0)
                        {
                            if (await ObserveAndHarvestBatchTasksAsync(nextIndex, disposedEx, leaveRefusalsForRetry: false).ConfigureAwait(false))
                            {
                                throw new OperationCanceledException(cancellationToken);
                            }
                        }

                        for (var i = 0; i < count; i++)
                        {
                            results[i] ??= new TransportBatchResult(disposedEx);
                        }

                        return FinalizeBatchResults(results);
                    }
                    catch (OperationCanceledException) when (ct.IsCancellationRequested)
                    {
                        if (writeGateHeld)
                        {
                            await slot.ResetChannelCoreAsync(slot.CurrentChannel).ConfigureAwait(false);
                        }
                        else if (waitingOnClientGate
                            && !cancellationToken.IsCancellationRequested
                            && !IsDisposeRequested()
                            && !IsStoppingOrStopped()
                            && !blockedToken.IsCancellationRequested
                            && timeoutCtsLifetime.IsCancellationRequested)
                        {
                            timedOutWaitingForClientGate = true;
                        }

                        break;
                    }
                    catch (Exception ex)
                    {
                        if (writeGateHeld)
                        {
                            await slot.ResetChannelCoreAsync(slot.CurrentChannel).ConfigureAwait(false);
                        }

                        if (ex is not OperationCanceledException)
                        {
                            if (nextIndex > 0)
                            {
                                var sawCallerCancel = await ObserveAndHarvestBatchTasksAsync(nextIndex, ex, leaveRefusalsForRetry: false).ConfigureAwait(false);
                                if (!sawCallerCancel)
                                {
                                    for (var i = 0; i < count; i++)
                                    {
                                        results[i] ??= new TransportBatchResult(ex);
                                    }

                                    return FinalizeBatchResults(results);
                                }
                            }
                            else
                            {
                                await ObserveAbandonedBatchTasksAsync(publishTasks, nextIndex).ConfigureAwait(false);
                            }
                        }

                        throw;
                    }
                    finally
                    {
                        if (firstPermitHeld)
                        {
                            slot.ReleaseInFlightPermit();
                        }

                        if (writeGateHeld)
                        {
                            slot.ReleaseWriteGate();
                        }
                    }

                    if (declareRetryNeeded)
                    {
                        break;
                    }
                }

                if (declareRetryNeeded)
                {
                    if (await ObserveAndHarvestBatchTasksAsync(count, fallbackException: null, leaveRefusalsForRetry: true).ConfigureAwait(false))
                    {
                        throw new OperationCanceledException(cancellationToken);
                    }

                    continue;
                }

                // Observe every pending task cleanly before channel reset/retry (Spike S4 & R10-6).
                var callerCancelled = false;
                var needsChannelReset = false;
                var anyRetryableRefusal = false;
                var firstDispatchedMatchingRefusalIdx = int.MaxValue;
                OperationInterruptedException?[]? deferredRefusalExceptions = null;
                bool[]? deferredIsRefusal = null;
                IChannel? channelToReset = attemptChannel;

                for (var i = 0; i < count; i++)
                {
                    if (results[i] is not null)
                    {
                        continue;
                    }

                    var task = publishTasks[i];
                    if (task is null)
                    {
                        if (cancellationToken.IsCancellationRequested)
                        {
                            callerCancelled = true;
                            needsChannelReset = true;
                        }
                        else if (blockedToken.IsCancellationRequested && !IsStoppingOrStopped())
                        {
                            needsChannelReset = true;
                            results[i] = new TransportBatchResult(CreatePublishBlockedException());
                        }
                        else if (IsDisposeRequested() || IsStoppingOrStopped())
                        {
                            needsChannelReset = true;
                            results[i] = new TransportBatchResult(CreatePublishUnavailableException("RabbitMqTransport is stopping or stopped."));
                        }
                        else if (timeoutCtsLifetime.IsCancellationRequested)
                        {
                            var isBrokerConfirmTimeout = enteredBrokerPublishWait && (!timedOutWaitingForClientGate || batchConfirmTimeoutRecorded);
                            if (isBrokerConfirmTimeout)
                            {
                                needsChannelReset = true;
                            }

                            results[i] = new TransportBatchResult(IsPublishConnectionBlocked
                                ? CreatePublishBlockedException()
                                : (isBrokerConfirmTimeout ? GetBatchTimeoutException() : GetClientGateTimeoutException()));
                        }
                        else
                        {
                            needsChannelReset = true;
                        }

                        continue;
                    }

                    if (callerCancelled)
                    {
                        try
                        {
                            await task.ConfigureAwait(false);
                        }
                        catch
                        {
                            // Observed while unwinding caller cancellation.
                        }

                        continue;
                    }

                    var outcome = await HarvestSingleBatchTaskAsync(i, task).ConfigureAwait(false);
                    if (outcome.CallerCancelled)
                    {
                        callerCancelled = true;
                    }

                    if (outcome.NeedsChannelReset)
                    {
                        needsChannelReset = true;
                        channelToReset ??= outcome.ResetChannel;
                    }

                    if (outcome.RefusalForPublish)
                    {
                        anyRetryableRefusal = true;
                        if (itemBasicPublishInvoked[i] && i < firstDispatchedMatchingRefusalIdx)
                        {
                            firstDispatchedMatchingRefusalIdx = i;
                        }
                    }

                    if (outcome.DeferredInterrupted is { } interruptedEx)
                    {
                        deferredRefusalExceptions ??= new OperationInterruptedException?[count];
                        deferredIsRefusal ??= new bool[count];
                        deferredRefusalExceptions[i] = interruptedEx;
                        deferredIsRefusal[i] = outcome.RefusalForPublish;
                    }
                }

                var canRetryRefusal = attempt == 0
                    && anyRetryableRefusal
                    && !callerCancelled
                    && !blockedToken.IsCancellationRequested
                    && !timeoutCtsLifetime.IsCancellationRequested
                    && !IsStoppingOrStopped();

                if (canRetryRefusal)
                {
                    for (var i = 0; i < count; i++)
                    {
                        if (results[i] is not null)
                        {
                            continue;
                        }

                        if (deferredRefusalExceptions?[i] is { } deferredEx)
                        {
                            // Only retry the provably refused item(s), un-dispatched items, or items emitted strictly
                            // downstream of the first refusing frame on the same single-writer AMQP channel (the broker
                            // aborts the channel at the refusing frame before later frames are routed); items emitted
                            // before it or alongside an external caller's refusal fail unavailable to avoid duplicates.
                            var isSelfOrDownstreamRefusal = deferredIsRefusal![i] || i > firstDispatchedMatchingRefusalIdx;
                            if (isSelfOrDownstreamRefusal)
                            {
                                if (!isSend[i])
                                {
                                    _declaredExchanges.TryRemove(exchanges[i], out _);
                                }
                            }
                            else
                            {
                                results[i] = new TransportBatchResult(CreatePublishUnavailableException(
                                    $"RabbitMQ batch publish aborted due to sibling channel refusal (replyCode={deferredEx.ShutdownReason?.ReplyCode ?? 0})."));
                            }
                        }
                        else if (!isSend[i])
                        {
                            _declaredExchanges.TryRemove(exchanges[i], out _);
                        }
                    }
                }
                else if (!callerCancelled)
                {
                    for (var i = 0; i < count; i++)
                    {
                        if (results[i] is not null)
                        {
                            continue;
                        }

                        if (deferredIsRefusal is not null && deferredIsRefusal[i])
                        {
                            if (!isSend[i] && !string.IsNullOrEmpty(exchanges[i]))
                            {
                                _declaredExchanges.TryRemove(exchanges[i], out _);
                            }
                            else
                            {
                                _declaredExchanges.Clear();
                            }
                        }

                        if (blockedToken.IsCancellationRequested && !IsStoppingOrStopped())
                        {
                            results[i] = new TransportBatchResult(CreatePublishBlockedException());
                        }
                        else if (IsDisposeRequested() || IsStoppingOrStopped())
                        {
                            results[i] = new TransportBatchResult(CreatePublishUnavailableException("RabbitMqTransport is stopping or stopped."));
                        }
                        else if (timeoutCtsLifetime.IsCancellationRequested)
                        {
                            var isBrokerConfirmTimeout = enteredBrokerPublishWait && (!timedOutWaitingForClientGate || batchConfirmTimeoutRecorded);
                            results[i] = new TransportBatchResult(IsPublishConnectionBlocked
                                ? CreatePublishBlockedException()
                                : (isBrokerConfirmTimeout ? GetBatchTimeoutException() : GetClientGateTimeoutException()));
                        }
                        else if (deferredRefusalExceptions?[i] is { } interruptedEx)
                        {
                            var refusalForItem = (interruptedEx is not AlreadyClosedException && deferredIsRefusal?[i] == true)
                                || IsChannelLevelRefusalForPublish(
                                    interruptedEx.ShutdownReason,
                                    TryGetOpenConnection(),
                                    itemBasicPublishInvoked[i],
                                    isSend[i] ? string.Empty : exchanges[i],
                                    isRetryAttempt0: false);
                            results[i] = new TransportBatchResult(refusalForItem
                                ? MapChannelInterruptedException(interruptedEx, isSend[i], exchanges[i])
                                : CreatePublishUnavailableException(
                                    $"RabbitMQ batch publish aborted due to sibling channel refusal or interruption (replyCode={interruptedEx.ShutdownReason?.ReplyCode ?? 0})."));
                        }
                        else
                        {
                            results[i] = new TransportBatchResult(CreatePublishUnavailableException(
                                "RabbitMQ batch publish aborted due to transport channel or connection interruption."));
                        }
                    }
                }

                if (needsChannelReset)
                {
                    await slot.ResetChannelIfCurrentAsync(channelToReset, GetSafeDisposeToken()).ConfigureAwait(false);
                }

                if (callerCancelled)
                {
                    throw new OperationCanceledException(cancellationToken);
                }

                if (canRetryRefusal)
                {
                    continue;
                }

                break;
                }
                finally
                {
                    foreach (var linked in attemptLinkedCts)
                    {
                        linked.Dispose();
                    }

                    foreach (var state in attemptChannelStates)
                    {
                        state.ReleaseRef();
                    }
                }
            }

            return FinalizeBatchResults(results);
        }
        finally
        {
            ExitInFlightPublish();
        }
    }

    private static async Task AwaitAndReleaseSlotPermitAsync(Task publishTask, PublisherChannelSlot slot)
    {
        try
        {
            await publishTask.ConfigureAwait(false);
        }
        finally
        {
            slot.ReleaseInFlightPermit();
        }
    }

    private static async Task ObserveAbandonedBatchTasksAsync(Task?[] publishTasks, int limit)
    {
        for (var i = 0; i < limit; i++)
        {
            var task = publishTasks[i];
            if (task is null)
            {
                continue;
            }

            try
            {
                await task.ConfigureAwait(false);
            }
            catch
            {
            }
        }
    }

    private TransportBatchResult[] FinalizeBatchResults(TransportBatchResult?[] results)
    {
        for (var i = 0; i < results.Length; i++)
        {
            if (results[i] is null)
            {
                results[i] = new TransportBatchResult(CreatePublishUnavailableException(
                    "RabbitMQ batch publish did not produce a result for one or more items."));
            }
        }

        return Array.ConvertAll(results, static r => r!);
    }

    private async Task<(IChannel? Channel, bool RetryNeeded)> GetChannelAndDeclareExchangesForBatchLockedAsync(
        PublisherChannelSlot slot,
        KeyValuePair<string, MessageContractId>[] missingExchanges,
        TransportBatchResult?[] results,
        string[] itemExchanges,
        bool[] itemIsSend,
        int attempt,
        Func<bool, TransportUnavailableException> getTimeoutException,
        CancellationToken callerCancellationToken,
        CancellationToken timeoutToken,
        CancellationToken ct)
    {
        var channel = await AcquireBatchChannelSafeLockedAsync(slot, getTimeoutException, callerCancellationToken, timeoutToken, ct).ConfigureAwait(false);

        if (missingExchanges.Length == 0)
        {
            return (channel, false);
        }

        var enteredBrokerRpcWait = false;
        foreach (var kvp in missingExchanges)
        {
            var exchangeName = kvp.Key;
            if (_declaredExchanges.ContainsKey(exchangeName))
            {
                continue;
            }

            try
            {
                ct.ThrowIfCancellationRequested();
                enteredBrokerRpcWait = true;
                await DeclareExchangeAndRebindEndpointsAsync(channel, exchangeName, kvp.Value, ct).ConfigureAwait(false);
            }
            catch (OperationInterruptedException ex) when (ex.ShutdownReason?.ReplyCode == Constants.PreconditionFailed)
            {
                _declaredExchanges.TryRemove(exchangeName, out _);
                await slot.ResetChannelCoreAsync(channel).ConfigureAwait(false);
                var cfgEx = new MessagingConfigurationException(
                    [$"RabbitMQ exchange declaration failed with PRECONDITION_FAILED (406) for exchange '{exchangeName}'. An existing exchange has incompatible type or arguments."]);
                for (var i = 0; i < results.Length; i++)
                {
                    if (results[i] is null && !itemIsSend[i] && string.Equals(itemExchanges[i], exchangeName, StringComparison.Ordinal))
                    {
                        results[i] = new TransportBatchResult(cfgEx);
                    }
                }

                // Channel was reset due to 406; reopen fresh channel once so non-conflicting batch items can proceed.
                channel = await AcquireBatchChannelSafeLockedAsync(slot, getTimeoutException, callerCancellationToken, timeoutToken, ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (callerCancellationToken.IsCancellationRequested)
            {
                throw new OperationCanceledException(callerCancellationToken);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested && IsPublishConnectionBlocked && !IsStoppingOrStopped())
            {
                await slot.ResetChannelCoreAsync(channel).ConfigureAwait(false);
                throw CreatePublishBlockedException();
            }
            catch (OperationCanceledException) when (!callerCancellationToken.IsCancellationRequested && (IsDisposeRequested() || IsStoppingOrStopped()))
            {
                await slot.ResetChannelCoreAsync(channel).ConfigureAwait(false);
                throw CreatePublishUnavailableException("RabbitMqTransport is stopping or stopped.");
            }
            catch (OperationCanceledException) when (timeoutToken.IsCancellationRequested)
            {
                if (enteredBrokerRpcWait)
                {
                    await slot.ResetChannelCoreAsync(channel).ConfigureAwait(false);
                }

                throw getTimeoutException(enteredBrokerRpcWait);
            }
            catch (Exception ex) when (attempt == 0 && !IsStoppingOrStopped()
                && (ex is AlreadyClosedException || (ex is OperationInterruptedException oie && IsChannelLevelRefusal(oie, TryGetOpenConnection()))))
            {
                _declaredExchanges.TryRemove(exchangeName, out _);
                await slot.ResetChannelCoreAsync(channel).ConfigureAwait(false);
                return (null, true);
            }
            catch (OperationInterruptedException ex) when (!IsStoppingOrStopped() && IsChannelLevelRefusal(ex, TryGetOpenConnection()))
            {
                _declaredExchanges.TryRemove(exchangeName, out _);
                await slot.ResetChannelCoreAsync(channel).ConfigureAwait(false);
                var forDifferentExchange = ex.ShutdownReason is { } shutdownReason
                    && IsChannelLevelRefusalForDifferentExchange(shutdownReason, exchangeName, Volatile.Read(ref _virtualHost));
                Exception refusalEx = forDifferentExchange
                    ? CreatePublishUnavailableException(
                        $"RabbitMQ exchange declaration aborted due to sibling channel refusal (replyCode={ex.ShutdownReason?.ReplyCode ?? 0}).")
                    : new MessagingException($"RabbitMQ refused the operation (replyCode={ex.ShutdownReason?.ReplyCode ?? 0}).");
                for (var i = 0; i < results.Length; i++)
                {
                    if (results[i] is null && !itemIsSend[i] && string.Equals(itemExchanges[i], exchangeName, StringComparison.Ordinal))
                    {
                        results[i] = new TransportBatchResult(refusalEx);
                    }
                }

                channel = await AcquireBatchChannelSafeLockedAsync(slot, getTimeoutException, callerCancellationToken, timeoutToken, ct).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is OperationInterruptedException or BrokerUnreachableException or ConnectFailureException or IOException or SocketException)
            {
                _declaredExchanges.Clear();
                await slot.ResetChannelCoreAsync(channel).ConfigureAwait(false);
                throw CreatePublishUnavailableException($"RabbitMQ connection was interrupted during exchange declaration ({ex.GetType().Name}).");
            }
        }

        return (channel, false);
    }

    private async Task<IChannel> AcquireBatchChannelSafeLockedAsync(
        PublisherChannelSlot slot,
        Func<bool, TransportUnavailableException> getTimeoutException,
        CancellationToken callerCancellationToken,
        CancellationToken timeoutToken,
        CancellationToken ct)
    {
        for (var attempt = 0; attempt < 2; attempt++)
        {
            var enteredBrokerRpcWait = false;
            try
            {
                return await slot.GetOrCreateChannelLockedAsync(
                    this,
                    onBeforeBrokerCreateChannel: () => enteredBrokerRpcWait = true,
                    cancellationToken: ct).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (callerCancellationToken.IsCancellationRequested)
            {
                throw new OperationCanceledException(callerCancellationToken);
            }
            catch (OperationCanceledException) when (ct.IsCancellationRequested && IsPublishConnectionBlocked && !IsStoppingOrStopped())
            {
                await slot.ResetChannelCoreAsync(slot.CurrentChannel).ConfigureAwait(false);
                throw CreatePublishBlockedException();
            }
            catch (OperationCanceledException) when (!callerCancellationToken.IsCancellationRequested && (IsDisposeRequested() || IsStoppingOrStopped()))
            {
                await slot.ResetChannelCoreAsync(slot.CurrentChannel).ConfigureAwait(false);
                throw CreatePublishUnavailableException("RabbitMqTransport is stopping or stopped.");
            }
            catch (OperationCanceledException) when (timeoutToken.IsCancellationRequested)
            {
                if (enteredBrokerRpcWait)
                {
                    await slot.ResetChannelCoreAsync(slot.CurrentChannel).ConfigureAwait(false);
                }

                throw getTimeoutException(enteredBrokerRpcWait);
            }
            catch (TransportUnavailableException)
            {
                throw;
            }
            catch (Exception ex) when (attempt == 0 && !IsStoppingOrStopped() && ex is OperationInterruptedException or IOException or SocketException)
            {
                await slot.ResetChannelCoreAsync(slot.CurrentChannel).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is OperationInterruptedException or BrokerUnreachableException or ConnectFailureException or IOException or SocketException)
            {
                await slot.ResetChannelCoreAsync(slot.CurrentChannel).ConfigureAwait(false);
                throw CreatePublishUnavailableException($"RabbitMQ broker connection unavailable ({ex.GetType().Name}).");
            }
        }

        throw CreatePublishUnavailableException("RabbitMQ batch channel recovery failed.");
    }

    private async Task<(bool ShouldRetry, Exception? ExceptionToThrow)> HandleChannelShutdownCancellationAsync(
        PublisherChannelSlot slot,
        IChannel? channel,
        ChannelSessionState channelState,
        int attempt,
        bool isSend,
        bool basicPublishInvoked,
        string? exchangeName)
    {
        var shutdownReason = channelState.ShutdownReason;
        var openConnection = TryGetOpenConnection();
        var isRefusalForPublish = IsChannelLevelRefusalForPublish(
            shutdownReason,
            openConnection,
            basicPublishInvoked,
            exchangeName,
            isRetryAttempt0: attempt == 0);
        var isChannelRefusal = IsChannelLevelRefusal(shutdownReason, openConnection);

        if (attempt == 0 && !IsStoppingOrStopped() && (isRefusalForPublish || (!basicPublishInvoked && openConnection is { IsOpen: true } && shutdownReason?.Initiator == ShutdownInitiator.Peer)))
        {
            if (isRefusalForPublish && !isSend && !string.IsNullOrEmpty(exchangeName))
            {
                _declaredExchanges.TryRemove(exchangeName, out _);
            }
            else if (!isChannelRefusal && shutdownReason is { Initiator: not ShutdownInitiator.Application })
            {
                _declaredExchanges.Clear();
            }

            await slot.ResetChannelIfCurrentAsync(channel, GetSafeDisposeToken()).ConfigureAwait(false);
            return (true, null);
        }

        if (shutdownReason is { Initiator: not ShutdownInitiator.Application } && !isChannelRefusal)
        {
            _declaredExchanges.Clear();
        }
        else if (isRefusalForPublish && !isSend && !string.IsNullOrEmpty(exchangeName))
        {
            _declaredExchanges.TryRemove(exchangeName, out _);
        }

        await slot.ResetChannelIfCurrentAsync(channel, GetSafeDisposeToken()).ConfigureAwait(false);

        if (IsStoppingOrStopped())
        {
            return (false, new InvalidOperationException("RabbitMqTransport is stopping or stopped."));
        }

        if (isRefusalForPublish)
        {
            return (false, new MessagingException($"RabbitMQ refused the operation (replyCode={shutdownReason!.ReplyCode})."));
        }

        return (false, CreatePublishUnavailableException(
            $"RabbitMQ transport channel closed or reset during {(isSend ? "send" : "publish")} (replyCode={shutdownReason?.ReplyCode ?? 0})."));
    }

    private Exception MapChannelInterruptedException(OperationInterruptedException ex, bool isSend, string? exchangeName = null)
    {
        if (IsStoppingOrStopped())
        {
            return CreatePublishUnavailableException("RabbitMqTransport is stopping or stopped.");
        }

        if (IsChannelLevelRefusal(ex, TryGetOpenConnection()))
        {
            if (!isSend && !string.IsNullOrEmpty(exchangeName))
            {
                _declaredExchanges.TryRemove(exchangeName, out _);
            }
            else
            {
                _declaredExchanges.Clear();
            }

            return new MessagingException($"RabbitMQ refused the operation (replyCode={ex.ShutdownReason?.ReplyCode ?? 0}).");
        }

        _declaredExchanges.Clear();
        return CreatePublishUnavailableException(
            $"RabbitMQ connection was interrupted during {(isSend ? "send" : "publish")} ({ex.GetType().Name}, replyCode={ex.ShutdownReason?.ReplyCode ?? 0}).");
    }

    private bool IsConnectionLevelInterruption(OperationInterruptedException ex)
    {
        if (TryGetOpenConnection() is null)
        {
            return true;
        }

        var reason = ex.ShutdownReason;
        if (reason is null)
        {
            return true;
        }

        if (reason.Initiator == ShutdownInitiator.Library || reason.ClassId == 10)
        {
            return true;
        }

        var code = reason.ReplyCode;
        return code == 0 || code == Constants.ConnectionForced || code >= 500;
    }

    private MessagingException CreatePublishTimeoutException(bool recordConfirmTimeout)
    {
        var ex = new MessagingException(PublishConfirmTimeoutMessage, new TimeoutException(PublishConfirmTimeoutMessage));
        if (recordConfirmTimeout)
        {
            RecordPublishConfirmTimeout();
            return MarkPublishOrigin(ex);
        }

        return ex;
    }

    private TransportUnavailableException CreateBatchTimeoutException(bool recordConfirmTimeout)
    {
        var ex = new TransportUnavailableException(PublishConfirmTimeoutMessage, new TimeoutException(PublishConfirmTimeoutMessage));
        if (recordConfirmTimeout)
        {
            RecordPublishConfirmTimeout();
            return MarkPublishOrigin(ex);
        }

        return ex;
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

    private static PublisherChannelSlot SelectIdleFirstSlot(PublisherChannelSlot[] slots, ref int cursor, string poolName)
    {
        if (slots.Length == 0)
        {
            throw new InvalidOperationException($"RabbitMqTransport {poolName} channel pool is not initialized.");
        }

        var start = (int)((uint)Interlocked.Increment(ref cursor) % (uint)slots.Length);
        var best = slots[start];
        var bestAvailable = best.InFlightGate.CurrentCount;
        if (bestAvailable == best.MaxInFlight)
        {
            return best;
        }

        for (var i = 1; i < slots.Length; i++)
        {
            var candidate = slots[(start + i) % slots.Length];
            var available = candidate.InFlightGate.CurrentCount;
            if (available > bestAvailable)
            {
                best = candidate;
                bestAvailable = available;
                if (bestAvailable == candidate.MaxInFlight)
                {
                    break;
                }
            }
        }

        return best;
    }

    private async Task DisposeConnectionAndPoolsAsync(CancellationToken cancellationToken)
    {
        PublisherChannelSlot[] slots;
        PublisherChannelSlot[] dlqSlots;
        IConnection? connection;
        IConnection? consumerConnection;
        ITimer? resumeTimer;
        CancellationTokenSource? publishBlockedCts;

        lock (_gate)
        {
            slots = _publisherSlots;
            dlqSlots = _deadLetterSlots;
            connection = _connection;
            consumerConnection = _consumerConnection;
            _connection = null;
            _consumerConnection = null;
            resumeTimer = _consumerResumeTimer;
            _consumerResumeTimer = null;
            publishBlockedCts = _publishBlockedCts;
            _publishBlockedCts = null;
        }

        if (resumeTimer is not null)
        {
            await resumeTimer.DisposeAsync().ConfigureAwait(false);
        }

        publishBlockedCts?.Dispose();

        var totalSlots = slots.Length + dlqSlots.Length;
        if (totalSlots > 0)
        {
            var disposeTasks = new Task[totalSlots];
            for (var i = 0; i < slots.Length; i++)
            {
                disposeTasks[i] = slots[i].DisposeAsync(cancellationToken).AsTask();
            }

            for (var i = 0; i < dlqSlots.Length; i++)
            {
                disposeTasks[slots.Length + i] = dlqSlots[i].DisposeAsync(cancellationToken).AsTask();
            }

            await Task.WhenAll(disposeTasks).ConfigureAwait(false);
        }

        if (consumerConnection is not null)
        {
            consumerConnection.ConnectionShutdownAsync -= OnConsumerConnectionShutdownAsync;
            consumerConnection.RecoverySucceededAsync -= OnConsumerConnectionRecoverySucceededAsync;
            if (!ReferenceEquals(consumerConnection, connection))
            {
                await CloseConnectionSafeAsync(consumerConnection).ConfigureAwait(false);
            }
        }

        if (connection is not null)
        {
            connection.ConnectionShutdownAsync -= OnConnectionShutdownAsync;
            connection.RecoverySucceededAsync -= OnConnectionRecoverySucceededAsync;
            connection.ConnectionBlockedAsync -= OnConnectionBlockedAsync;
            connection.ConnectionUnblockedAsync -= OnConnectionUnblockedAsync;
            await CloseConnectionSafeAsync(connection).ConfigureAwait(false);
        }
    }

    private static async Task CloseConnectionSafeAsync(IConnection connection)
    {
        // RabbitMQ.Client may wait (even synchronously on DisposeAsync) for consumer dispatchers whose handlers ignore
        // cancellation; run off the caller stack and bound the wait so Stop/Dispose cannot hang. The self-contained
        // cleanup continues in the background until the handler returns.
        var closeTask = Task.Run(() => CloseAndDisposeConnectionCoreAsync(connection), CancellationToken.None);
        try
        {
            await closeTask.WaitAsync(ConnectionCloseTimeout, CancellationToken.None).ConfigureAwait(false);
        }
        catch (TimeoutException)
        {
        }
    }

    private static async Task CloseAndDisposeConnectionCoreAsync(IConnection connection)
    {
        try
        {
            if (connection.IsOpen)
            {
                using var timeoutCts = new CancellationTokenSource(ConnectionCloseTimeout);
                await connection.CloseAsync(timeoutCts.Token).ConfigureAwait(false);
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

    private sealed class RabbitMqTransportPublisher(RabbitMqTransport owner) : ITransportPublisher, ITransportBatchPublisher
    {
        public Task<TransportPublishResult> Publish(MessageEnvelope envelope, CancellationToken cancellationToken = default) =>
            owner.PublishCore(envelope, cancellationToken);

        public Task<TransportPublishResult> Send(MessageEnvelope envelope, string destination, CancellationToken cancellationToken = default) =>
            owner.SendCore(envelope, destination, cancellationToken);

        public Task<IReadOnlyList<TransportBatchResult>> PublishBatch(
            IReadOnlyList<TransportBatchItem> items,
            CancellationToken cancellationToken = default) =>
            owner.PublishBatchCore(items, cancellationToken);
    }

    private sealed class RabbitMqEndpointProvisioner(RabbitMqTransport owner) : IEndpointProvisioner
    {
        public Task Provision(EndpointDefinition endpoint, CancellationToken cancellationToken = default) =>
            owner.ProvisionCore(endpoint, cancellationToken);
    }

    private sealed class ChannelSessionState(IChannel channel)
    {
        private int _refCount = 1; // Slot owns initial reference.
        private int _shutdownSignaled;
        private ShutdownEventArgs? _shutdownReason;

        public IChannel Channel { get; } = channel;

        public CancellationTokenSource ShutdownCts { get; } = new();

        public AsyncEventHandler<ShutdownEventArgs>? ShutdownHandler { get; set; }

        public bool IsShutdownRequested => Volatile.Read(ref _shutdownSignaled) != 0;

        public ShutdownEventArgs? ShutdownReason => Volatile.Read(ref _shutdownReason);

        public bool TryAddRef()
        {
            while (true)
            {
                var current = Volatile.Read(ref _refCount);
                if (current <= 0)
                {
                    return false;
                }

                if (Interlocked.CompareExchange(ref _refCount, current + 1, current) == current)
                {
                    return true;
                }
            }
        }

        public void ReleaseRef()
        {
            if (Interlocked.Decrement(ref _refCount) == 0)
            {
                ShutdownCts.Dispose();
            }
        }

        public void SignalShutdown(ShutdownEventArgs? reason)
        {
            if (reason is not null)
            {
                Interlocked.CompareExchange(ref _shutdownReason, reason, null);
            }

            if (Interlocked.Exchange(ref _shutdownSignaled, 1) == 0 && TryAddRef())
            {
                try
                {
                    ShutdownCts.Cancel();
                }
                catch (ObjectDisposedException)
                {
                }
                finally
                {
                    ReleaseRef();
                }
            }
        }
    }

    private sealed class PublisherChannelSlot : IAsyncDisposable
    {
        private readonly bool _confirmsEnabled;
        private readonly int _maxInFlight;
        private IChannel? _channel;
        private ChannelSessionState? _channelState;
        private RabbitMqTransport? _owner;
        private int _disposed;
        private int _gatesDisposed;

        public PublisherChannelSlot(bool confirmsEnabled, int maxInFlight)
        {
            _confirmsEnabled = confirmsEnabled;
            _maxInFlight = maxInFlight;
            InFlightGate = new SemaphoreSlim(maxInFlight, maxInFlight);
        }

        public SemaphoreSlim InFlightGate { get; }

        public SemaphoreSlim WriteGate { get; } = new(1, 1);

        public ChannelGuard Guard { get; } = new();

        public int MaxInFlight => _maxInFlight;

        public IChannel? CurrentChannel => Volatile.Read(ref _channel);

        public ChannelSessionState? TryAcquireChannelState(IChannel channel)
        {
            var state = Volatile.Read(ref _channelState);
            return state is not null && ReferenceEquals(state.Channel, channel) && state.TryAddRef()
                ? state
                : null;
        }

        public void ReleaseInFlightPermit()
        {
            if (Volatile.Read(ref _gatesDisposed) != 0)
            {
                return;
            }

            try
            {
                InFlightGate.Release();
            }
            catch (ObjectDisposedException)
            {
            }
        }

        public void ReleaseWriteGate()
        {
            if (Volatile.Read(ref _gatesDisposed) != 0)
            {
                return;
            }

            try
            {
                WriteGate.Release();
            }
            catch (ObjectDisposedException)
            {
            }
        }

        public async Task<IChannel> GetOrCreateChannelLockedAsync(
            RabbitMqTransport owner,
            Action? onBeforeBrokerCreateChannel = null,
            CancellationToken cancellationToken = default)
        {
            _owner = owner;
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);

            var current = Volatile.Read(ref _channel);
            var currentState = Volatile.Read(ref _channelState);
            if (current is { IsOpen: true }
                && currentState is { IsShutdownRequested: false }
                && ReferenceEquals(currentState.Channel, current))
            {
                return current;
            }

            await ResetChannelCoreAsync(targetChannel: null).ConfigureAwait(false);

            cancellationToken.ThrowIfCancellationRequested();

            var connection = owner.TryGetOpenConnection()
                ?? throw owner.CreatePublishUnavailableException("RabbitMQ transport is not currently connected to the broker.");

            var options = new CreateChannelOptions(
                publisherConfirmationsEnabled: _confirmsEnabled,
                publisherConfirmationTrackingEnabled: _confirmsEnabled);

            onBeforeBrokerCreateChannel?.Invoke();
            var channel = await connection.CreateChannelAsync(options, cancellationToken).ConfigureAwait(false);
            if (Volatile.Read(ref _disposed) != 0)
            {
                await CloseAndDisposePublisherChannelCoreAsync(channel).ConfigureAwait(false);
                throw new ObjectDisposedException(nameof(PublisherChannelSlot));
            }

            var state = new ChannelSessionState(channel);
            AsyncEventHandler<ShutdownEventArgs> handler = (_, e) => OnPublisherChannelShutdownAsync(state, e);
            state.ShutdownHandler = handler;
            channel.ChannelShutdownAsync += handler;
            Volatile.Write(ref _channelState, state);
            Volatile.Write(ref _channel, channel);
            if (Volatile.Read(ref _disposed) != 0)
            {
                await ResetChannelCoreAsync(channel).ConfigureAwait(false);
                throw new ObjectDisposedException(nameof(PublisherChannelSlot));
            }

            return channel;
        }

        public async Task ResetChannelIfCurrentAsync(IChannel? targetChannel, CancellationToken cancellationToken)
        {
            if (targetChannel is null || !ReferenceEquals(Volatile.Read(ref _channel), targetChannel))
            {
                return;
            }

            if (Volatile.Read(ref _disposed) != 0)
            {
                return;
            }

            try
            {
                await WriteGate.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                return;
            }
            catch (ObjectDisposedException)
            {
                return;
            }

            try
            {
                await ResetChannelCoreAsync(targetChannel).ConfigureAwait(false);
            }
            finally
            {
                ReleaseWriteGate();
            }
        }

        public async Task ResetChannelCoreAsync(IChannel? targetChannel)
        {
            var existing = Volatile.Read(ref _channel);
            if (existing is null || (targetChannel is not null && !ReferenceEquals(existing, targetChannel)))
            {
                return;
            }

            if (Interlocked.CompareExchange(ref _channel, null, existing) != existing)
            {
                return;
            }

            var existingState = Interlocked.Exchange(ref _channelState, null);
            if (existingState?.ShutdownHandler is { } handler)
            {
                existing.ChannelShutdownAsync -= handler;
            }

            var closeReason = TryGetCloseReasonSafe(existing, existingState);
            if (existingState is not { IsShutdownRequested: true }
                && closeReason is { Initiator: not ShutdownInitiator.Application })
            {
                var owner = _owner;
                if (owner is not null)
                {
                    owner._declaredExchanges.Clear();
                    RabbitMqTransportLog.PublisherChannelShutdown(owner._logger, owner._transportName, closeReason.ReplyCode);
                }
            }

            if (existingState is not null)
            {
                existingState.SignalShutdown(closeReason);
                existingState.ReleaseRef();
            }

            _owner?.IncrementPublisherChannelResetCount();
            var closeTask = Task.Run(() => CloseAndDisposePublisherChannelCoreAsync(existing), CancellationToken.None);
            try
            {
                await closeTask.WaitAsync(ChannelCloseTimeout, CancellationToken.None).ConfigureAwait(false);
            }
            catch (TimeoutException)
            {
            }
        }

        private static async Task CloseAndDisposePublisherChannelCoreAsync(IChannel channel)
        {
            try
            {
                if (channel.IsOpen)
                {
                    using var timeoutCts = new CancellationTokenSource(ChannelCloseTimeout);
                    await channel.CloseAsync(timeoutCts.Token).ConfigureAwait(false);
                }
            }
            catch
            {
            }

            try
            {
                await channel.DisposeAsync().ConfigureAwait(false);
            }
            catch
            {
            }
        }

        public ValueTask DisposeAsync() => DisposeAsync(CancellationToken.None);

        public async ValueTask DisposeAsync(CancellationToken cancellationToken)
        {
            _ = cancellationToken;
            Volatile.Write(ref _disposed, 1);
            var acquiredWriteGate = false;
            try
            {
                acquiredWriteGate = await WriteGate.WaitAsync(ChannelCloseTimeout, CancellationToken.None).ConfigureAwait(false);
            }
            catch (ObjectDisposedException)
            {
            }

            try
            {
                await ResetChannelCoreAsync(targetChannel: null).ConfigureAwait(false);
            }
            finally
            {
                if (acquiredWriteGate)
                {
                    try
                    {
                        WriteGate.Release();
                    }
                    catch (ObjectDisposedException)
                    {
                    }
                }
            }

            Volatile.Write(ref _gatesDisposed, 1);
            WriteGate.Dispose();
            InFlightGate.Dispose();
        }

        private Task OnPublisherChannelShutdownAsync(ChannelSessionState state, ShutdownEventArgs e)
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

            state.SignalShutdown(e);
            return Task.CompletedTask;
        }
    }
}
