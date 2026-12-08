using System.Collections.Concurrent;
using Aster.Messaging;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.Kafka;
using Confluent.Kafka;
using Microsoft.Extensions.Time.Testing;

namespace Aster.Messaging.Transport.Kafka.Tests;

/// <summary>
/// Reproduces and verifies N1 fixes for w5-kafka-consumer-fix2:
/// (a) Blocked seek at k followed by retention jump to k+5 after resume,
/// (b) Seek throwing an exception records client error without stranding the partition,
/// (c) Compaction gaps (k, k+3, k+7 and compacted-away k -> k+3, k+7) after seek.
/// </summary>
public sealed class PartitionWorkerSeekFix2Tests
{
    private static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(5);
    private static readonly TopicPartition Tp0 = new("orders", 0);

    private static TaskCompletionSource NewTcs() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static ConsumeResult<byte[]?, byte[]> Record(long offset, string messageId)
    {
        var env = new MessageEnvelope(
            MessageId: messageId,
            MessageType: "orders.created",
            SchemaVersion: 1,
            ContentType: "application/json",
            CreatedAtUtc: new DateTimeOffset(2026, 12, 2, 12, 0, 0, TimeSpan.Zero),
            CorrelationId: null,
            CausationId: null,
            TraceParent: null,
            TenantId: null,
            PartitionKey: null,
            Headers: new Dictionary<string, string>(StringComparer.Ordinal),
            Body: "{\"v\":1}"u8.ToArray());

        return new ConsumeResult<byte[]?, byte[]>
        {
            Topic = Tp0.Topic,
            Partition = Tp0.Partition,
            Offset = new Offset(offset),
            Message = KafkaEnvelopeMapper.ToKafkaMessage(env),
        };
    }

    [Fact]
    public async Task BlockedWithSeekK_AfterResumeDeliversFromKPlus5_ProcessesAndStoresContiguousOffsetsFromKPlus5()
    {
        var fakeTime = new FakeTimeProvider();
        var timerObserver = new TimerObservingTimeProvider(fakeTime);
        var ports = new FakeKafkaPortFactory();
        var dlqAllowed = 0;

        ports.DefaultProducer.ProduceHandler = (topic, msg, _) =>
        {
            if (Volatile.Read(ref dlqAllowed) == 0)
            {
                return Task.FromException<DeliveryResult<byte[]?, byte[]>>(
                    new ProduceException<byte[]?, byte[]>(
                        new Error(ErrorCode.TopicAuthorizationFailed, "acl"),
                        new DeliveryResult<byte[]?, byte[]>()));
            }

            ports.DefaultProducer.Produced.Enqueue((topic, msg));
            return Task.FromResult(new DeliveryResult<byte[]?, byte[]>
            {
                Topic = topic,
                Partition = new Partition(0),
                Offset = new Offset(0),
                Status = PersistenceStatus.Persisted,
                Message = msg,
            });
        };

        var processed = new ConcurrentQueue<string>();
        var postResumeDone = NewTcs();

        await using var transport = new KafkaTransport().BootstrapServers("127.0.0.1:9092");
        transport.PortFactory = ports;
        transport.TimeProvider = timerObserver;
        transport.ConsumerGroupPrefix = "svc.";
        await transport.Start("kafka");

        var ep = new EndpointDefinition("orders", "kafka", [new MessageContractId("orders.created", 1)], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var consumer = transport.CreateConsumer(ep, (msg, _) =>
        {
            processed.Enqueue(msg.Envelope.MessageId);
            if (msg.Envelope.MessageId == "m-0")
            {
                throw new InvalidOperationException("trigger dlq");
            }

            if (msg.Envelope.MessageId == "m-12")
            {
                postResumeDone.TrySetResult();
            }

            return Task.CompletedTask;
        });
        await consumer.Start();
        var kafkaConsumer = (KafkaTransportConsumer)consumer;

        ports.DefaultConsumer.TriggerAssigned(Tp0);

        var dlqBackoffTimer = timerObserver.WaitForTimerAsync(TimeSpan.FromSeconds(1));
        ports.DefaultConsumer.Enqueue(Record(0, "m-0"));
        await WaitUntilAsync(() => kafkaConsumer.HasBlockedPartitions, SafetyTimeout);
        await dlqBackoffTimer;

        // Record at offset k=5 arrives while partition is Blocked -> triggers Seek(5).
        const long k = 5;
        ports.DefaultConsumer.Enqueue(Record(k, "m-5"));
        await WaitUntilAsync(() => ports.DefaultConsumer.SeekedOffsets.Any(s => s.Offset.Value == k), SafetyTimeout);

        // Unblock DLQ: m-0 dead-letters (stores offset 1) and partition resumes.
        Volatile.Write(ref dlqAllowed, 1);
        fakeTime.Advance(TimeSpan.FromSeconds(1));
        await WaitUntilAsync(() => !kafkaConsumer.HasBlockedPartitions && !ports.DefaultConsumer.CurrentlyPaused.Contains(Tp0), SafetyTimeout);

        // Simulate retention deleting segment containing k..k+4: broker delivers from k+5 (10, 11, 12).
        ports.DefaultConsumer.Enqueue(Record(k + 5, "m-10"));
        ports.DefaultConsumer.Enqueue(Record(k + 6, "m-11"));
        ports.DefaultConsumer.Enqueue(Record(k + 7, "m-12"));

        await postResumeDone.Task.WaitAsync(SafetyTimeout);
        await transport.Stop();

        Assert.Equal(["m-0", "m-10", "m-11", "m-12"], processed.ToArray());
        Assert.Equal([1L, k + 6, k + 7, k + 8], ports.DefaultConsumer.StoredOffsets.Select(o => o.Offset.Value).ToArray());
    }

    [Fact]
    public async Task SeekThrowsException_OnCrashSeek_RecordsClientErrorAndProcessesNextRecords()
    {
        var logger = new CapturingLogger<KafkaTransport>();
        var ports = new FakeKafkaPortFactory();
        var throwingPort = new ThrowOnSeekFakePort(
            () => new KafkaException(new Error(ErrorCode.Local_State, "sensitive-broker-secret-reason")),
            failuresBeforeSuccess: 2);

        ports.ConsumerFactory = (_, _, _, assigned, revoked, lost, committed) =>
        {
            throwingPort.BindCallbacks(assigned, revoked, lost, committed);
            return throwingPort;
        };

        var processed = new ConcurrentQueue<string>();
        var m0Attempts = 0;
        var done = NewTcs();

        await using var transport = new KafkaTransport(logger).BootstrapServers("127.0.0.1:9092");
        transport.PortFactory = ports;
        transport.ConsumerGroupPrefix = "svc.";
        await transport.Start("kafka");

        var ep = new EndpointDefinition("orders", "kafka", [new MessageContractId("orders.created", 1)], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var consumer = transport.CreateConsumer(ep, (msg, _) =>
        {
            if (msg.Envelope.MessageId == "m-0" && Interlocked.Increment(ref m0Attempts) == 1)
            {
                throw new SimulatedCrashException("crash-0");
            }

            processed.Enqueue(msg.Envelope.MessageId);
            if (msg.Envelope.MessageId == "m-2")
            {
                done.TrySetResult();
            }

            return Task.CompletedTask;
        });
        await consumer.Start();

        throwingPort.TriggerAssigned(Tp0);
        throwingPort.Enqueue(Record(0, "m-0"));
        await throwingPort.WaitForSeekAttemptAsync(SafetyTimeout);

        // While Seek(0) throws, m-1 and m-2 must NOT be accepted or stored past rewind target 0; m-1 fails seek #2, m-2 succeeds seek #3.
        throwingPort.Enqueue(Record(1, "m-1"));
        throwingPort.Enqueue(Record(2, "m-2"));
        await WaitUntilAsync(() => throwingPort.SeekAttemptCount >= 3 && !throwingPort.Inner.SeekedOffsets.IsEmpty, SafetyTimeout);
        Assert.Empty(throwingPort.Inner.StoredOffsets);

        // Once Seek(0) succeeds, broker delivers from 0 -> contiguous processing and StoredOffsets [1, 2, 3].
        throwingPort.Enqueue(Record(0, "m-0"));
        throwingPort.Enqueue(Record(1, "m-1"));
        throwingPort.Enqueue(Record(2, "m-2"));

        await done.Task.WaitAsync(SafetyTimeout);
        await transport.Stop();

        Assert.Equal(["m-0", "m-1", "m-2"], processed.ToArray());
        Assert.Equal([1L, 2L, 3L], throwingPort.Inner.StoredOffsets.Select(o => o.Offset.Value).ToArray());
        Assert.Contains(
            logger.Entries,
            e => e.EventId.Id == 2403
                && e.Message.Contains("Local_State", StringComparison.Ordinal)
                && !e.Message.Contains("sensitive-broker-secret-reason", StringComparison.Ordinal));
    }

    [Fact]
    public async Task SeekThrowsException_InBlockedBranch_RecordsClientErrorAndProcessesNextAfterResume()
    {
        var fakeTime = new FakeTimeProvider();
        var timerObserver = new TimerObservingTimeProvider(fakeTime);
        var logger = new CapturingLogger<KafkaTransport>();
        var ports = new FakeKafkaPortFactory();
        var dlqAllowed = 0;

        ports.DefaultProducer.ProduceHandler = (topic, msg, _) =>
        {
            if (Volatile.Read(ref dlqAllowed) == 0)
            {
                return Task.FromException<DeliveryResult<byte[]?, byte[]>>(
                    new ProduceException<byte[]?, byte[]>(
                        new Error(ErrorCode.TopicAuthorizationFailed, "acl"),
                        new DeliveryResult<byte[]?, byte[]>()));
            }

            ports.DefaultProducer.Produced.Enqueue((topic, msg));
            return Task.FromResult(new DeliveryResult<byte[]?, byte[]>
            {
                Topic = topic,
                Partition = new Partition(0),
                Offset = new Offset(0),
                Status = PersistenceStatus.Persisted,
                Message = msg,
            });
        };

        var throwingPort = new ThrowOnSeekFakePort(
            () => new KafkaException(new Error(ErrorCode.Local_State, "sensitive-blocked-seek-reason")),
            failuresBeforeSuccess: 1);
        ports.ConsumerFactory = (_, _, _, assigned, revoked, lost, committed) =>
        {
            throwingPort.BindCallbacks(assigned, revoked, lost, committed);
            return throwingPort;
        };

        var processed = new ConcurrentQueue<string>();
        var done = NewTcs();

        await using var transport = new KafkaTransport(logger).BootstrapServers("127.0.0.1:9092");
        transport.PortFactory = ports;
        transport.TimeProvider = timerObserver;
        transport.ConsumerGroupPrefix = "svc.";
        await transport.Start("kafka");

        var ep = new EndpointDefinition("orders", "kafka", [new MessageContractId("orders.created", 1)], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var consumer = transport.CreateConsumer(ep, (msg, _) =>
        {
            processed.Enqueue(msg.Envelope.MessageId);
            if (msg.Envelope.MessageId == "m-0")
            {
                throw new InvalidOperationException("dlq");
            }

            if (msg.Envelope.MessageId == "m-6")
            {
                done.TrySetResult();
            }

            return Task.CompletedTask;
        });
        await consumer.Start();
        var kafkaConsumer = (KafkaTransportConsumer)consumer;

        throwingPort.TriggerAssigned(Tp0);
        var dlqBackoffTimer = timerObserver.WaitForTimerAsync(TimeSpan.FromSeconds(1));
        throwingPort.Enqueue(Record(0, "m-0"));
        await WaitUntilAsync(() => kafkaConsumer.HasBlockedPartitions, SafetyTimeout);
        await dlqBackoffTimer;

        // Record(5) arrives while Blocked -> Seek(5) throws.
        throwingPort.Enqueue(Record(5, "m-5"));
        await throwingPort.WaitForSeekAttemptAsync(SafetyTimeout);

        // Unblock DLQ -> Resume -> Record(6) arrives before Seek(5) succeeded -> rejected and retries Seek(5) (attempt #2 succeeds!).
        Volatile.Write(ref dlqAllowed, 1);
        fakeTime.Advance(TimeSpan.FromSeconds(1));
        await WaitUntilAsync(() => !kafkaConsumer.HasBlockedPartitions && !throwingPort.Inner.CurrentlyPaused.Contains(Tp0), SafetyTimeout);

        throwingPort.Enqueue(Record(6, "m-6"));
        await WaitUntilAsync(() => throwingPort.SeekAttemptCount >= 2 && !throwingPort.Inner.SeekedOffsets.IsEmpty, SafetyTimeout);
        Assert.Equal([1L], throwingPort.Inner.StoredOffsets.Select(o => o.Offset.Value).ToArray());

        // After Seek(5) succeeds, broker delivers 5 and 6 -> contiguous StoredOffsets [1, 6, 7].
        throwingPort.Enqueue(Record(5, "m-5"));
        throwingPort.Enqueue(Record(6, "m-6"));
        await done.Task.WaitAsync(SafetyTimeout);
        await transport.Stop();

        Assert.Equal(["m-0", "m-5", "m-6"], processed.ToArray());
        Assert.Equal([1L, 6L, 7L], throwingPort.Inner.StoredOffsets.Select(o => o.Offset.Value).ToArray());
        Assert.Contains(
            logger.Entries,
            e => e.EventId.Id == 2403
                && e.Message.Contains("Local_State", StringComparison.Ordinal)
                && !e.Message.Contains("sensitive-blocked-seek-reason", StringComparison.Ordinal));
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task CompactionGapAfterSeek_OffsetsK_KPlus3_KPlus7_AllProcessed(bool includeKAfterSeek)
    {
        var ports = new FakeKafkaPortFactory();
        var processed = new ConcurrentQueue<string>();
        var kAttempts = 0;
        var done = NewTcs();

        await using var transport = new KafkaTransport().BootstrapServers("127.0.0.1:9092");
        transport.PortFactory = ports;
        transport.ConsumerGroupPrefix = "svc.";
        await transport.Start("kafka");

        var ep = new EndpointDefinition("orders", "kafka", [new MessageContractId("orders.created", 1)], null, 1, null);
        await transport.Provisioner.Provision(ep);

        const long k = 10;
        var consumer = transport.CreateConsumer(ep, (msg, _) =>
        {
            if (msg.Envelope.MessageId == "m-10" && Interlocked.Increment(ref kAttempts) == 1)
            {
                throw new SimulatedCrashException("crash-k");
            }

            processed.Enqueue(msg.Envelope.MessageId);
            if (msg.Envelope.MessageId == "m-17")
            {
                done.TrySetResult();
            }

            return Task.CompletedTask;
        });
        await consumer.Start();

        ports.DefaultConsumer.TriggerAssigned(Tp0);
        ports.DefaultConsumer.Enqueue(Record(k, "m-10"));
        await WaitUntilAsync(() => ports.DefaultConsumer.SeekedOffsets.Any(s => s.Offset.Value == k), SafetyTimeout);

        if (includeKAfterSeek)
        {
            ports.DefaultConsumer.Enqueue(Record(k, "m-10"));
        }

        ports.DefaultConsumer.Enqueue(Record(k + 3, "m-13"));
        ports.DefaultConsumer.Enqueue(Record(k + 7, "m-17"));

        await done.Task.WaitAsync(SafetyTimeout);
        await transport.Stop();

        if (includeKAfterSeek)
        {
            Assert.Equal(["m-10", "m-13", "m-17"], processed.ToArray());
            Assert.Equal([k + 1, k + 4, k + 8], ports.DefaultConsumer.StoredOffsets.Select(o => o.Offset.Value).ToArray());
        }
        else
        {
            Assert.Equal(["m-13", "m-17"], processed.ToArray());
            Assert.Equal([k + 4, k + 8], ports.DefaultConsumer.StoredOffsets.Select(o => o.Offset.Value).ToArray());
        }
    }

    [Fact]
    public async Task OverflowWithSeekK_AfterDrainDeliversFromKPlus5_ProcessesAndStoresContiguousOffsets()
    {
        var ports = new FakeKafkaPortFactory();
        var m0Entered = NewTcs();
        var releaseM0 = NewTcs();
        var processed = new ConcurrentQueue<string>();
        var postDrainDone = NewTcs();

        await using var transport = new KafkaTransport().BootstrapServers("127.0.0.1:9092");
        transport.PortFactory = ports;
        transport.ConsumerGroupPrefix = "svc.";
        transport.PartitionQueueCapacity = 1;
        await transport.Start("kafka");

        var ep = new EndpointDefinition("orders", "kafka", [new MessageContractId("orders.created", 1)], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var consumer = transport.CreateConsumer(ep, async (msg, ct) =>
        {
            processed.Enqueue(msg.Envelope.MessageId);
            if (msg.Envelope.MessageId == "m-0")
            {
                m0Entered.TrySetResult();
                await releaseM0.Task.WaitAsync(ct);
            }
            else if (msg.Envelope.MessageId == "m-7")
            {
                postDrainDone.TrySetResult();
            }
        });
        await consumer.Start();

        ports.DefaultConsumer.TriggerAssigned(Tp0);
        ports.DefaultConsumer.Enqueue(Record(0, "m-0"));
        await m0Entered.Task.WaitAsync(SafetyTimeout);

        // Fill capacity=1 -> paused; then overflow record at k=2 -> Seek(2).
        ports.DefaultConsumer.Enqueue(Record(1, "m-1"));
        await ports.DefaultConsumer.WaitForPausedAsync(Tp0, SafetyTimeout);

        const long k = 2;
        ports.DefaultConsumer.Enqueue(Record(k, "m-2"));
        await WaitUntilAsync(() => ports.DefaultConsumer.SeekedOffsets.Any(s => s.Offset.Value == k), SafetyTimeout);

        // Drain m-0 and m-1 -> partition resumes; broker skips to k+5 (7).
        releaseM0.TrySetResult();
        await WaitUntilAsync(() => !ports.DefaultConsumer.CurrentlyPaused.Contains(Tp0), SafetyTimeout);

        ports.DefaultConsumer.Enqueue(Record(k + 5, "m-7"));
        await postDrainDone.Task.WaitAsync(SafetyTimeout);
        await transport.Stop();

        Assert.Equal(["m-0", "m-1", "m-7"], processed.ToArray());
        Assert.Equal([1L, 2L, k + 6], ports.DefaultConsumer.StoredOffsets.Select(o => o.Offset.Value).ToArray());
    }

    private static async Task WaitUntilAsync(Func<bool> predicate, TimeSpan timeout)
    {
        var deadline = DateTime.UtcNow + timeout;
        while (!predicate())
        {
            if (DateTime.UtcNow >= deadline)
            {
                throw new TimeoutException("Condition was not satisfied within timeout.");
            }

            await Task.Delay(10);
        }
    }

    private sealed class ThrowOnSeekFakePort(Func<Exception> exceptionFactory, int failuresBeforeSuccess = int.MaxValue) : IKafkaConsumerPort
    {
        private readonly FakeKafkaConsumerPort _inner = new();
        private readonly ConcurrentQueue<TaskCompletionSource> _seekAttemptWaiters = new();
        private int _seekAttempted;

        public FakeKafkaConsumerPort Inner => _inner;
        public int SeekAttemptCount => Volatile.Read(ref _seekAttempted);

        public void BindCallbacks(
            Action<List<TopicPartition>>? assignedHandler,
            Action<List<TopicPartitionOffset>>? revokedHandler,
            Action<List<TopicPartitionOffset>>? lostHandler,
            Action<CommittedOffsets>? committedHandler) =>
            _inner.BindCallbacks(assignedHandler, revokedHandler, lostHandler, committedHandler);

        public IReadOnlyList<TopicPartition> Assignment => _inner.Assignment;
        public void TriggerAssigned(params TopicPartition[] partitions) => _inner.TriggerAssigned(partitions);
        public void Enqueue(ConsumeResult<byte[]?, byte[]> result) => _inner.Enqueue(result);

        public Task WaitForSeekAttemptAsync(TimeSpan timeout)
        {
            if (Volatile.Read(ref _seekAttempted) >= 1)
            {
                return Task.CompletedTask;
            }

            var tcs = NewTcs();
            _seekAttemptWaiters.Enqueue(tcs);
            if (Volatile.Read(ref _seekAttempted) >= 1)
            {
                tcs.TrySetResult();
            }

            return tcs.Task.WaitAsync(timeout);
        }

        public void Subscribe(IEnumerable<string> topics) => _inner.Subscribe(topics);
        public void Assign(IEnumerable<TopicPartitionOffset> partitions) => _inner.Assign(partitions);
        public void Assign(IEnumerable<TopicPartition> partitions) => _inner.Assign(partitions);
        public ConsumeResult<byte[]?, byte[]>? Consume(CancellationToken cancellationToken) => _inner.Consume(cancellationToken);
        public ConsumeResult<byte[]?, byte[]>? Consume(TimeSpan timeout) => _inner.Consume(timeout);
        public void StoreOffset(TopicPartitionOffset offset) => _inner.StoreOffset(offset);
        public List<TopicPartitionOffset> Commit() => _inner.Commit();
        public void Commit(IEnumerable<TopicPartitionOffset> offsets) => _inner.Commit(offsets);
        public void Pause(IEnumerable<TopicPartition> partitions) => _inner.Pause(partitions);
        public void Resume(IEnumerable<TopicPartition> partitions) => _inner.Resume(partitions);

        public void Seek(TopicPartitionOffset tpo)
        {
            var attempt = Interlocked.Increment(ref _seekAttempted);
            while (_seekAttemptWaiters.TryDequeue(out var waiter))
            {
                waiter.TrySetResult();
            }

            if (attempt <= failuresBeforeSuccess)
            {
                throw exceptionFactory();
            }

            _inner.Seek(tpo);
        }

        public WatermarkOffsets QueryWatermarkOffsets(TopicPartition topicPartition, TimeSpan timeout) =>
            _inner.QueryWatermarkOffsets(topicPartition, timeout);

        public void Close() => _inner.Close();
        public void Dispose() => _inner.Dispose();
    }

    private sealed class TimerObservingTimeProvider(FakeTimeProvider inner) : TimeProvider
    {
        private readonly ConcurrentQueue<(TimeSpan TargetDueTime, TaskCompletionSource<TimeSpan> Tcs)> _waiters = new();

        public override DateTimeOffset GetUtcNow() => inner.GetUtcNow();

        public override long GetTimestamp() => inner.GetTimestamp();

        public override long TimestampFrequency => inner.TimestampFrequency;

        public Task<TimeSpan> WaitForTimerAsync(TimeSpan targetDueTime)
        {
            var tcs = new TaskCompletionSource<TimeSpan>(TaskCreationOptions.RunContinuationsAsynchronously);
            _waiters.Enqueue((targetDueTime, tcs));
            return tcs.Task.WaitAsync(SafetyTimeout);
        }

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = inner.CreateTimer(callback, state, dueTime, period);
            if (dueTime != Timeout.InfiniteTimeSpan)
            {
                var remaining = new List<(TimeSpan, TaskCompletionSource<TimeSpan>)>();
                while (_waiters.TryDequeue(out var waiter))
                {
                    if (waiter.TargetDueTime == dueTime)
                    {
                        waiter.Tcs.TrySetResult(dueTime);
                    }
                    else
                    {
                        remaining.Add(waiter);
                    }
                }

                foreach (var r in remaining)
                {
                    _waiters.Enqueue(r);
                }
            }

            return timer;
        }
    }
}
