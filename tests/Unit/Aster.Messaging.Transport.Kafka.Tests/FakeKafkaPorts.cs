using System.Collections.Concurrent;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.Extensions.Logging;

namespace Aster.Messaging.Transport.Kafka.Tests;

internal sealed class FakeKafkaPortFactory : IKafkaPortFactory
{
    public Func<AdminClientConfig, Action<Error>, Action<LogMessage>, IKafkaAdminPort>? AdminFactory { get; set; }

    public Func<ProducerConfig, Action<Error>, Action<LogMessage>, IKafkaProducerPort>? ProducerFactory { get; set; }

    public Func<
        ConsumerConfig,
        Action<Error>,
        Action<LogMessage>,
        Action<List<TopicPartition>>?,
        Action<List<TopicPartitionOffset>>?,
        Action<List<TopicPartitionOffset>>?,
        Action<CommittedOffsets>?,
        IKafkaConsumerPort>? ConsumerFactory { get; set; }

    public List<AdminClientConfig> AdminConfigs { get; } = [];
    public List<ProducerConfig> ProducerConfigs { get; } = [];
    public List<ConsumerConfig> ConsumerConfigs { get; } = [];

    public Action<Error>? LastAdminErrorHandler { get; private set; }
    public Action<LogMessage>? LastAdminLogHandler { get; private set; }
    public Action<Error>? LastProducerErrorHandler { get; private set; }
    public Action<LogMessage>? LastProducerLogHandler { get; private set; }
    public Action<Error>? LastConsumerErrorHandler { get; private set; }
    public Action<LogMessage>? LastConsumerLogHandler { get; private set; }

    public FakeKafkaAdminPort DefaultAdmin { get; } = new();
    public FakeKafkaProducerPort DefaultProducer { get; } = new();
    public FakeKafkaConsumerPort DefaultConsumer { get; } = new();

    public IKafkaAdminPort CreateAdmin(AdminClientConfig config, Action<Error> errorHandler, Action<LogMessage> logHandler)
    {
        AdminConfigs.Add(config);
        LastAdminErrorHandler = errorHandler;
        LastAdminLogHandler = logHandler;
        return AdminFactory is not null ? AdminFactory(config, errorHandler, logHandler) : DefaultAdmin;
    }

    public IKafkaProducerPort CreateProducer(ProducerConfig config, Action<Error> errorHandler, Action<LogMessage> logHandler)
    {
        ProducerConfigs.Add(config);
        LastProducerErrorHandler = errorHandler;
        LastProducerLogHandler = logHandler;
        return ProducerFactory is not null ? ProducerFactory(config, errorHandler, logHandler) : DefaultProducer;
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
        ConsumerConfigs.Add(config);
        LastConsumerErrorHandler = errorHandler;
        LastConsumerLogHandler = logHandler;

        if (ConsumerFactory is not null)
        {
            return ConsumerFactory(
                config,
                errorHandler,
                logHandler,
                assignedHandler,
                revokedHandler,
                lostHandler,
                offsetsCommittedHandler);
        }

        DefaultConsumer.BindCallbacks(assignedHandler, revokedHandler, lostHandler, offsetsCommittedHandler);
        return DefaultConsumer;
    }
}

internal sealed class FakeKafkaAdminPort : IKafkaAdminPort
{
    public Func<TimeSpan, Metadata>? GetMetadataAllHandler { get; set; }
    public Func<string, TimeSpan, Metadata>? GetMetadataTopicHandler { get; set; }
    public Func<TopicCollection, DescribeTopicsOptions?, Task<DescribeTopicsResult>>? DescribeTopicsHandler { get; set; }
    public Func<IEnumerable<TopicSpecification>, CreateTopicsOptions?, Task>? CreateTopicsHandler { get; set; }
    public Func<IEnumerable<string>, DeleteTopicsOptions?, Task>? DeleteTopicsHandler { get; set; }
    public Func<IEnumerable<ConfigResource>, DescribeConfigsOptions?, Task<List<DescribeConfigsResult>>>? DescribeConfigsHandler { get; set; }

    public int GetMetadataCalls { get; private set; }
    public int DescribeTopicsCalls { get; private set; }
    public int CreateTopicsCalls { get; private set; }
    public List<string> CreatedTopics { get; } = [];
    public ConcurrentDictionary<string, TopicDescription> ExistingTopics { get; } = new(StringComparer.Ordinal);
    public bool Disposed { get; private set; }

    public static TopicDescription CreateHealthyDescription(string topic, int partitions = 3)
    {
        var list = new List<TopicPartitionInfo>(partitions);
        var leader = new Node { Id = 1, Host = "127.0.0.1", Port = 9092 };
        for (var i = 0; i < partitions; i++)
        {
            list.Add(new TopicPartitionInfo
            {
                Partition = i,
                Leader = leader,
                Replicas = [leader],
                ISR = [leader],
            });
        }

        return new TopicDescription
        {
            Name = topic,
            Error = new Error(ErrorCode.NoError),
            Partitions = list,
        };
    }

    public static Metadata CreateSimpleMetadata(params string[] topicNames)
    {
        var brokers = new List<BrokerMetadata> { new(1, "127.0.0.1", 9092) };
        var topics = topicNames
            .Select(n => new TopicMetadata(
                n,
                [new PartitionMetadata(0, 1, [1], [1], new Error(ErrorCode.NoError))],
                new Error(ErrorCode.NoError)))
            .ToList();
        return new Metadata(brokers, topics, 1, "fake-cluster");
    }

    public Metadata GetMetadata(TimeSpan timeout)
    {
        GetMetadataCalls++;
        if (GetMetadataAllHandler is not null)
        {
            return GetMetadataAllHandler(timeout);
        }

        return CreateSimpleMetadata(ExistingTopics.Keys.ToArray());
    }

    public Metadata GetMetadata(string topic, TimeSpan timeout)
    {
        GetMetadataCalls++;
        if (GetMetadataTopicHandler is not null)
        {
            return GetMetadataTopicHandler(topic, timeout);
        }

        return ExistingTopics.ContainsKey(topic)
            ? CreateSimpleMetadata(topic)
            : CreateSimpleMetadata();
    }

    public Task<DescribeTopicsResult> DescribeTopicsAsync(TopicCollection topicCollection, DescribeTopicsOptions? options = null)
    {
        DescribeTopicsCalls++;
        if (DescribeTopicsHandler is not null)
        {
            return DescribeTopicsHandler(topicCollection, options);
        }

        var descriptions = new List<TopicDescription>();
        var hasError = false;
        var topicNames = ExtractTopicNames(topicCollection);
        foreach (var name in topicNames)
        {
            if (ExistingTopics.TryGetValue(name, out var desc))
            {
                descriptions.Add(desc);
            }
            else
            {
                hasError = true;
                descriptions.Add(new TopicDescription
                {
                    Name = name,
                    Error = new Error(ErrorCode.UnknownTopicOrPart, "Unknown topic"),
                    Partitions = [],
                });
            }
        }

        if (hasError)
        {
            return Task.FromException<DescribeTopicsResult>(
                new DescribeTopicsException(new DescribeTopicsReport { TopicDescriptions = descriptions }));
        }

        return Task.FromResult(new DescribeTopicsResult { TopicDescriptions = descriptions });
    }

    private static string[] ExtractTopicNames(TopicCollection topicCollection)
    {
        using var doc = System.Text.Json.JsonDocument.Parse(topicCollection.ToString() ?? "{}");
        if (!doc.RootElement.TryGetProperty("Topics", out var topicsProp))
        {
            return [];
        }

        return [.. topicsProp.EnumerateArray().Select(static e => e.GetString()!).Where(static s => !string.IsNullOrEmpty(s))];
    }

    public Task CreateTopicsAsync(IEnumerable<TopicSpecification> topics, CreateTopicsOptions? options = null)
    {
        CreateTopicsCalls++;
        if (CreateTopicsHandler is not null)
        {
            return CreateTopicsHandler(topics, options);
        }

        foreach (var spec in topics)
        {
            CreatedTopics.Add(spec.Name);
            ExistingTopics.TryAdd(spec.Name, CreateHealthyDescription(spec.Name, spec.NumPartitions));
        }

        return Task.CompletedTask;
    }

    public Task DeleteTopicsAsync(IEnumerable<string> topics, DeleteTopicsOptions? options = null)
    {
        if (DeleteTopicsHandler is not null)
        {
            return DeleteTopicsHandler(topics, options);
        }

        foreach (var topic in topics)
        {
            ExistingTopics.TryRemove(topic, out _);
        }

        return Task.CompletedTask;
    }

    public Task<List<DescribeConfigsResult>> DescribeConfigsAsync(IEnumerable<ConfigResource> resources, DescribeConfigsOptions? options = null)
    {
        if (DescribeConfigsHandler is not null)
        {
            return DescribeConfigsHandler(resources, options);
        }

        return Task.FromResult(new List<DescribeConfigsResult>());
    }

    public void Dispose() => Disposed = true;
}

internal sealed class FakeKafkaProducerPort : IKafkaProducerPort
{
    public Func<string, Message<byte[]?, byte[]>, CancellationToken, Task<DeliveryResult<byte[]?, byte[]>>>? ProduceHandler { get; set; }

    public ConcurrentQueue<(string Topic, Message<byte[]?, byte[]> Message)> Produced { get; } = new();
    public bool Disposed { get; private set; }
    private long _nextOffset;

    public Task<DeliveryResult<byte[]?, byte[]>> ProduceAsync(
        string topic,
        Message<byte[]?, byte[]> message,
        CancellationToken cancellationToken = default)
    {
        if (ProduceHandler is not null)
        {
            return ProduceHandler(topic, message, cancellationToken);
        }

        Produced.Enqueue((topic, message));
        var offset = Interlocked.Increment(ref _nextOffset) - 1;
        return Task.FromResult(new DeliveryResult<byte[]?, byte[]>
        {
            Topic = topic,
            Partition = new Partition(0),
            Offset = new Offset(offset),
            Status = PersistenceStatus.Persisted,
            Message = message,
        });
    }

    public int Flush(TimeSpan timeout) => 0;

    public void Dispose() => Disposed = true;
}

internal sealed class FakeKafkaConsumerPort : IKafkaConsumerPort
{
    private readonly Queue<ConsumeResult<byte[]?, byte[]>> _incoming = new();
    private readonly List<TopicPartition> _assignment = [];
    private readonly HashSet<TopicPartition> _paused = [];
    private readonly object _gate = new();
    private readonly ConcurrentQueue<TaskCompletionSource<TopicPartitionOffset>> _storedOffsetWaiters = new();
    private readonly ConcurrentQueue<TaskCompletionSource<TopicPartition>> _pausedWaiters = new();
    private bool _disposed;

    private Action<List<TopicPartition>>? _assignedHandler;
    private Action<List<TopicPartitionOffset>>? _revokedHandler;
    private Action<List<TopicPartitionOffset>>? _lostHandler;
    private Action<CommittedOffsets>? _committedHandler;

    public List<string> SubscribedTopics { get; } = [];
    public ConcurrentQueue<TopicPartitionOffset> StoredOffsets { get; } = new();
    public ConcurrentQueue<TopicPartitionOffset> CommittedOffsetsList { get; } = new();
    public ConcurrentQueue<TopicPartition> PausedPartitions { get; } = new();
    public ConcurrentQueue<TopicPartition> ResumedPartitions { get; } = new();
    public ConcurrentQueue<TopicPartitionOffset> SeekedOffsets { get; } = new();
    /// <summary>
    /// Mirrors librdkafka's <c>rd_kafka_seek</c> behavior by discarding buffered/prefetched records
    /// for the seeked <see cref="TopicPartition"/> when <see langword="true"/> (default).
    /// Set to <see langword="false"/> only if a test explicitly needs buffered records to survive <see cref="Seek"/>.
    /// </summary>
    public bool PurgeBufferedOnSeek { get; set; } = true;
    public Func<TopicPartition, TimeSpan, WatermarkOffsets>? WatermarkHandler { get; set; }
    public bool Closed { get; private set; }
    public bool Disposed { get; private set; }

    public IReadOnlyList<TopicPartition> Assignment
    {
        get
        {
            lock (_gate)
            {
                return _assignment.ToArray();
            }
        }
    }

    public IReadOnlyCollection<TopicPartition> CurrentlyPaused
    {
        get
        {
            lock (_gate)
            {
                return _paused.ToArray();
            }
        }
    }

    public void BindCallbacks(
        Action<List<TopicPartition>>? assignedHandler,
        Action<List<TopicPartitionOffset>>? revokedHandler,
        Action<List<TopicPartitionOffset>>? lostHandler,
        Action<CommittedOffsets>? committedHandler)
    {
        _assignedHandler = assignedHandler;
        _revokedHandler = revokedHandler;
        _lostHandler = lostHandler;
        _committedHandler = committedHandler;
    }

    public void Enqueue(ConsumeResult<byte[]?, byte[]> result)
    {
        lock (_gate)
        {
            if (_disposed)
            {
                return;
            }

            _incoming.Enqueue(result);
            Monitor.PulseAll(_gate);
        }
    }

    public void TriggerAssigned(params TopicPartition[] partitions)
    {
        lock (_gate)
        {
            foreach (var p in partitions)
            {
                if (!_assignment.Contains(p))
                {
                    _assignment.Add(p);
                }
            }
        }

        _assignedHandler?.Invoke(partitions.ToList());
    }

    public void TriggerRevoked(params TopicPartitionOffset[] partitions)
    {
        _revokedHandler?.Invoke(partitions.ToList());
        lock (_gate)
        {
            foreach (var p in partitions)
            {
                _assignment.Remove(p.TopicPartition);
            }
        }
    }

    public void TriggerLost(params TopicPartitionOffset[] partitions)
    {
        _lostHandler?.Invoke(partitions.ToList());
        lock (_gate)
        {
            foreach (var p in partitions)
            {
                _assignment.Remove(p.TopicPartition);
            }
        }
    }

    public void Subscribe(IEnumerable<string> topics)
    {
        SubscribedTopics.Clear();
        SubscribedTopics.AddRange(topics);
    }

    public void Assign(IEnumerable<TopicPartitionOffset> partitions)
    {
        lock (_gate)
        {
            _assignment.Clear();
            _assignment.AddRange(partitions.Select(p => p.TopicPartition));
        }
    }

    public void Assign(IEnumerable<TopicPartition> partitions)
    {
        lock (_gate)
        {
            _assignment.Clear();
            _assignment.AddRange(partitions);
        }
    }

    public ConsumeResult<byte[]?, byte[]>? Consume(CancellationToken cancellationToken)
    {
        using var reg = cancellationToken.Register(static state =>
        {
            var self = (FakeKafkaConsumerPort)state!;
            lock (self._gate)
            {
                Monitor.PulseAll(self._gate);
            }
        }, this);

        lock (_gate)
        {
            while (_incoming.Count == 0)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (_disposed)
                {
                    throw new InvalidOperationException("FakeKafkaConsumerPort has been disposed.");
                }

                Monitor.Wait(_gate);
            }

            return _incoming.Dequeue();
        }
    }

    public ConsumeResult<byte[]?, byte[]>? Consume(TimeSpan timeout)
    {
        lock (_gate)
        {
            return _incoming.TryDequeue(out var item) ? item : null;
        }
    }

    public Task<TopicPartitionOffset> WaitForStoredOffsetAsync(TimeSpan timeout)
    {
        if (StoredOffsets.TryPeek(out var existing))
        {
            return Task.FromResult(existing);
        }

        var tcs = new TaskCompletionSource<TopicPartitionOffset>(TaskCreationOptions.RunContinuationsAsynchronously);
        _storedOffsetWaiters.Enqueue(tcs);
        if (StoredOffsets.TryPeek(out existing))
        {
            tcs.TrySetResult(existing);
        }

        return tcs.Task.WaitAsync(timeout);
    }

    public void StoreOffset(TopicPartitionOffset offset)
    {
        StoredOffsets.Enqueue(offset);
        while (_storedOffsetWaiters.TryDequeue(out var waiter))
        {
            waiter.TrySetResult(offset);
        }
    }

    public List<TopicPartitionOffset> Commit()
    {
        var items = StoredOffsets.ToArray();
        var list = items.GroupBy(x => x.TopicPartition).Select(g => g.Last()).ToList();
        foreach (var item in list)
        {
            CommittedOffsetsList.Enqueue(item);
        }

        if (list.Count > 0)
        {
            _committedHandler?.Invoke(new CommittedOffsets(
                list.Select(x => new TopicPartitionOffsetError(x.TopicPartition, x.Offset, new Error(ErrorCode.NoError))).ToList(),
                new Error(ErrorCode.NoError)));
        }

        return list;
    }

    public void Commit(IEnumerable<TopicPartitionOffset> offsets)
    {
        foreach (var item in offsets)
        {
            CommittedOffsetsList.Enqueue(item);
        }
    }

    public Task<TopicPartition> WaitForPausedAsync(TopicPartition partition, TimeSpan timeout)
    {
        lock (_gate)
        {
            if (_paused.Contains(partition))
            {
                return Task.FromResult(partition);
            }
        }

        var tcs = new TaskCompletionSource<TopicPartition>(TaskCreationOptions.RunContinuationsAsynchronously);
        _pausedWaiters.Enqueue(tcs);
        lock (_gate)
        {
            if (_paused.Contains(partition))
            {
                tcs.TrySetResult(partition);
            }
        }

        return tcs.Task.WaitAsync(timeout);
    }

    public void Pause(IEnumerable<TopicPartition> partitions)
    {
        lock (_gate)
        {
            foreach (var p in partitions)
            {
                _paused.Add(p);
                PausedPartitions.Enqueue(p);
                while (_pausedWaiters.TryDequeue(out var waiter))
                {
                    waiter.TrySetResult(p);
                }
            }
        }
    }

    public void Resume(IEnumerable<TopicPartition> partitions)
    {
        lock (_gate)
        {
            foreach (var p in partitions)
            {
                _paused.Remove(p);
                ResumedPartitions.Enqueue(p);
            }
        }
    }

    public void Seek(TopicPartitionOffset tpo)
    {
        if (PurgeBufferedOnSeek)
        {
            lock (_gate)
            {
                var retained = _incoming.Count;
                for (var i = 0; i < retained; i++)
                {
                    var item = _incoming.Dequeue();
                    if (item.TopicPartition != tpo.TopicPartition)
                    {
                        _incoming.Enqueue(item);
                    }
                }
            }
        }

        SeekedOffsets.Enqueue(tpo);
    }

    public WatermarkOffsets QueryWatermarkOffsets(TopicPartition topicPartition, TimeSpan timeout)
    {
        return WatermarkHandler is not null
            ? WatermarkHandler(topicPartition, timeout)
            : new WatermarkOffsets(new Offset(0), new Offset(0));
    }

    public void Close() => Closed = true;

    public void Dispose()
    {
        lock (_gate)
        {
            Disposed = true;
            _disposed = true;
            Monitor.PulseAll(_gate);
        }
    }
}

internal sealed class CapturingLogger<T> : ILogger<T>, IExternalScopeProvider
{
    public sealed record Entry(LogLevel Level, EventId EventId, string Message, string? StateText, string[] Scopes, Exception? Exception);

    private readonly AsyncLocal<ScopeNode?> _currentScope = new();
    private readonly object _waiterGate = new();
    private readonly List<(Func<Entry, bool> Predicate, TaskCompletionSource<Entry> Tcs)> _waiters = [];
    public ConcurrentQueue<Entry> Entries { get; } = new();

    public Task<Entry> WaitForEntryAsync(Func<Entry, bool> predicate, TimeSpan timeout)
    {
        lock (_waiterGate)
        {
            foreach (var existing in Entries)
            {
                if (predicate(existing))
                {
                    return Task.FromResult(existing);
                }
            }

            var tcs = new TaskCompletionSource<Entry>(TaskCreationOptions.RunContinuationsAsynchronously);
            _waiters.Add((predicate, tcs));
            return tcs.Task.WaitAsync(timeout);
        }
    }

    public IDisposable Push(object? state) => BeginScope(state ?? string.Empty);

    public IDisposable BeginScope<TState>(TState state)
        where TState : notnull
    {
        var parent = _currentScope.Value;
        var next = new ScopeNode(state?.ToString() ?? string.Empty, parent);
        _currentScope.Value = next;
        return new ScopeHandle(this, parent);
    }

    public void ForEachScope<TState>(Action<object?, TState> callback, TState state)
    {
        var stack = new Stack<string>();
        for (var node = _currentScope.Value; node is not null; node = node.Parent)
        {
            stack.Push(node.Text);
        }

        while (stack.Count > 0)
        {
            callback(stack.Pop(), state);
        }
    }

    public bool IsEnabled(LogLevel logLevel) => true;

    public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
    {
        var scopes = new List<string>();
        ForEachScope(static (obj, list) =>
        {
            if (obj is string s)
            {
                list.Add(s);
            }
        }, scopes);

        var entry = new Entry(logLevel, eventId, formatter(state, exception), state?.ToString(), scopes.ToArray(), exception);
        Entries.Enqueue(entry);
        lock (_waiterGate)
        {
            for (var i = _waiters.Count - 1; i >= 0; i--)
            {
                if (_waiters[i].Predicate(entry))
                {
                    _waiters[i].Tcs.TrySetResult(entry);
                    _waiters.RemoveAt(i);
                }
            }
        }
    }

    private sealed class ScopeNode(string text, ScopeNode? parent)
    {
        public string Text { get; } = text;
        public ScopeNode? Parent { get; } = parent;
    }

    private sealed class ScopeHandle(CapturingLogger<T> owner, ScopeNode? previous) : IDisposable
    {
        public void Dispose() => owner._currentScope.Value = previous;
    }
}
