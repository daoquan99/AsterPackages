using Confluent.Kafka;
using Confluent.Kafka.Admin;

namespace Aster.Messaging.Transport.Kafka;

internal interface IKafkaPortFactory
{
    IKafkaAdminPort CreateAdmin(AdminClientConfig config, Action<Error> errorHandler, Action<LogMessage> logHandler);

    IKafkaProducerPort CreateProducer(ProducerConfig config, Action<Error> errorHandler, Action<LogMessage> logHandler);

    IKafkaConsumerPort CreateConsumer(
        ConsumerConfig config,
        Action<Error> errorHandler,
        Action<LogMessage> logHandler,
        Action<List<TopicPartition>>? assignedHandler,
        Action<List<TopicPartitionOffset>>? revokedHandler,
        Action<List<TopicPartitionOffset>>? lostHandler,
        Action<CommittedOffsets>? offsetsCommittedHandler);
}

internal sealed class DefaultKafkaPortFactory : IKafkaPortFactory
{
    public static readonly DefaultKafkaPortFactory Instance = new();

    private DefaultKafkaPortFactory()
    {
    }

    public IKafkaAdminPort CreateAdmin(AdminClientConfig config, Action<Error> errorHandler, Action<LogMessage> logHandler)
    {
        var client = new AdminClientBuilder(config)
            .SetErrorHandler((_, e) => errorHandler(e))
            .SetLogHandler((_, m) => logHandler(m))
            .Build();
        return new ConfluentKafkaAdminPort(client);
    }

    public IKafkaProducerPort CreateProducer(ProducerConfig config, Action<Error> errorHandler, Action<LogMessage> logHandler)
    {
        var producer = new ProducerBuilder<byte[]?, byte[]>(config)
            .SetErrorHandler((_, e) => errorHandler(e))
            .SetLogHandler((_, m) => logHandler(m))
            .Build();
        return new ConfluentKafkaProducerPort(producer);
    }

    public IKafkaConsumerPort CreateConsumer(
        ConsumerConfig config,
        Action<Error> errorHandler,
        Action<LogMessage> logHandler,
        Action<List<TopicPartition>>? assignedHandler,
        Action<List<TopicPartitionOffset>>? revokedHandler,
        Action<List<TopicPartitionOffset>>? lostHandler,
        Action<CommittedOffsets>? offsetsCommittedHandler)
    {
        var builder = new ConsumerBuilder<byte[]?, byte[]>(config)
            .SetErrorHandler((_, e) => errorHandler(e))
            .SetLogHandler((_, m) => logHandler(m));

        if (assignedHandler is not null)
        {
            builder.SetPartitionsAssignedHandler((_, partitions) => assignedHandler(partitions));
        }

        if (revokedHandler is not null)
        {
            builder.SetPartitionsRevokedHandler((_, partitions) => revokedHandler(partitions));
        }

        if (lostHandler is not null)
        {
            builder.SetPartitionsLostHandler((_, partitions) => lostHandler(partitions));
        }

        if (offsetsCommittedHandler is not null)
        {
            builder.SetOffsetsCommittedHandler((_, offsets) => offsetsCommittedHandler(offsets));
        }

        return new ConfluentKafkaConsumerPort(builder.Build());
    }
}

/// <summary>
/// Tracks blocking and asynchronous native calls so <c>Dispose</c> never frees a librdkafka handle while another thread
/// or pending task is still using it. If calls do not drain within the wait bound, disposal is deferred until the final
/// active call finishes.
/// </summary>
internal sealed class NativeCallGuard(TimeSpan maxDisposeWait)
{
    private static readonly TimeSpan DefaultMaxDisposeWait = TimeSpan.FromSeconds(30);

    private readonly object _gate = new();
    private readonly TimeSpan _maxDisposeWait = maxDisposeWait;
    private int _active;
    private bool _disposed;
    private Action? _deferredDispose;

    public NativeCallGuard()
        : this(DefaultMaxDisposeWait)
    {
    }

    public T Run<T>(Func<T> call)
    {
        Enter();
        try
        {
            return call();
        }
        finally
        {
            Exit();
        }
    }

    public async Task RunAsync(Func<Task> call)
    {
        Enter();
        try
        {
            await call().ConfigureAwait(false);
        }
        finally
        {
            Exit();
        }
    }

    public async Task<T> RunAsync<T>(Func<Task<T>> call)
    {
        Enter();
        try
        {
            return await call().ConfigureAwait(false);
        }
        finally
        {
            Exit();
        }
    }

    private void Enter()
    {
        lock (_gate)
        {
            ObjectDisposedException.ThrowIf(_disposed, this);
            _active++;
        }
    }

    private void Exit()
    {
        Action? deferred = null;
        lock (_gate)
        {
            _active--;
            Monitor.PulseAll(_gate);
            if (_active == 0 && _disposed && _deferredDispose is not null)
            {
                deferred = _deferredDispose;
                _deferredDispose = null;
            }
        }

        if (deferred is not null)
        {
            try
            {
                deferred();
            }
            catch
            {
                // Best-effort deferred disposal once all native calls have completed.
            }
        }
    }

    /// <summary>
    /// Marks the guard disposed and waits (bounded) for in-flight calls; returns <see langword="false"/> if calls are
    /// still active after the wait bound and defers <paramref name="onDrained"/> until the last call finishes.
    /// </summary>
    public bool BeginDispose(Action? onDrained = null)
    {
        Action? immediate = null;
        lock (_gate)
        {
            if (_disposed)
            {
                return _active == 0;
            }

            _disposed = true;
            var deadline = Environment.TickCount64 + (long)_maxDisposeWait.TotalMilliseconds;
            while (_active > 0)
            {
                var remaining = deadline - Environment.TickCount64;
                if (remaining <= 0 || !Monitor.Wait(_gate, TimeSpan.FromMilliseconds(remaining)))
                {
                    if (_active > 0)
                    {
                        _deferredDispose = onDrained;
                        return false;
                    }

                    break;
                }
            }

            immediate = onDrained;
        }

        immediate?.Invoke();
        return true;
    }
}

internal sealed class ConfluentKafkaAdminPort(IAdminClient inner) : IKafkaAdminPort
{
    private readonly NativeCallGuard _guard = new();

    public Metadata GetMetadata(TimeSpan timeout) => _guard.Run(() => inner.GetMetadata(timeout));

    public Metadata GetMetadata(string topic, TimeSpan timeout) => _guard.Run(() => inner.GetMetadata(topic, timeout));

    public Task<DescribeTopicsResult> DescribeTopicsAsync(TopicCollection topicCollection, DescribeTopicsOptions? options = null) =>
        _guard.RunAsync(() => inner.DescribeTopicsAsync(topicCollection, options));

    public Task CreateTopicsAsync(IEnumerable<TopicSpecification> topics, CreateTopicsOptions? options = null) =>
        _guard.RunAsync(() => inner.CreateTopicsAsync(topics, options));

    public Task DeleteTopicsAsync(IEnumerable<string> topics, DeleteTopicsOptions? options = null) =>
        _guard.RunAsync(() => inner.DeleteTopicsAsync(topics, options));

    public Task<List<DescribeConfigsResult>> DescribeConfigsAsync(IEnumerable<ConfigResource> resources, DescribeConfigsOptions? options = null) =>
        _guard.RunAsync(() => inner.DescribeConfigsAsync(resources, options));

    public void Dispose() => _guard.BeginDispose(inner.Dispose);
}

internal sealed class ConfluentKafkaProducerPort(IProducer<byte[]?, byte[]> inner) : IKafkaProducerPort
{
    private readonly NativeCallGuard _guard = new();

    public Task<DeliveryResult<byte[]?, byte[]>> ProduceAsync(
        string topic,
        Message<byte[]?, byte[]> message,
        CancellationToken cancellationToken = default) =>
        _guard.RunAsync(() => inner.ProduceAsync(topic, message, cancellationToken));

    public int Flush(TimeSpan timeout) => _guard.Run(() => inner.Flush(timeout));

    public void Dispose() => _guard.BeginDispose(inner.Dispose);
}

internal sealed class ConfluentKafkaConsumerPort(IConsumer<byte[]?, byte[]> inner) : IKafkaConsumerPort
{
    private readonly NativeCallGuard _guard = new();

    public IReadOnlyList<TopicPartition> Assignment => _guard.Run(() => inner.Assignment);

    public void Subscribe(IEnumerable<string> topics) => _guard.Run(() => { inner.Subscribe(topics); return 0; });

    public void Assign(IEnumerable<TopicPartitionOffset> partitions) => _guard.Run(() => { inner.Assign(partitions); return 0; });

    public void Assign(IEnumerable<TopicPartition> partitions) => _guard.Run(() => { inner.Assign(partitions); return 0; });

    public ConsumeResult<byte[]?, byte[]>? Consume(CancellationToken cancellationToken) => _guard.Run(() => inner.Consume(cancellationToken));

    public ConsumeResult<byte[]?, byte[]>? Consume(TimeSpan timeout) => _guard.Run(() => inner.Consume(timeout));

    public void StoreOffset(TopicPartitionOffset offset) => _guard.Run(() => { inner.StoreOffset(offset); return 0; });

    public List<TopicPartitionOffset> Commit() => _guard.Run(inner.Commit);

    public void Commit(IEnumerable<TopicPartitionOffset> offsets) => _guard.Run(() => { inner.Commit(offsets); return 0; });

    public void Pause(IEnumerable<TopicPartition> partitions) => _guard.Run(() => { inner.Pause(partitions); return 0; });

    public void Resume(IEnumerable<TopicPartition> partitions) => _guard.Run(() => { inner.Resume(partitions); return 0; });

    public void Seek(TopicPartitionOffset tpo) => _guard.Run(() => { inner.Seek(tpo); return 0; });

    public WatermarkOffsets QueryWatermarkOffsets(TopicPartition topicPartition, TimeSpan timeout) =>
        _guard.Run(() => inner.QueryWatermarkOffsets(topicPartition, timeout));

    public void Close() => _guard.Run(() => { inner.Close(); return 0; });

    public void Dispose() => _guard.BeginDispose(inner.Dispose);
}