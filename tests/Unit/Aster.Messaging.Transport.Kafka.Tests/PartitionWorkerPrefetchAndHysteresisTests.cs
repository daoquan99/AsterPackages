using System.Collections.Concurrent;
using Aster.Messaging;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.Kafka;
using Confluent.Kafka;
using Microsoft.Extensions.Time.Testing;

namespace Aster.Messaging.Transport.Kafka.Tests;

/// <summary>
/// Verifies bounded per-partition prefetch queuing, high-water/low-water hysteresis,
/// zero-seek steady-state dispatch, immediate off-poll-thread Pause/Resume, strict FIFO ordering,
/// contiguous offset storage, and epoch/revoke/DLQ safety.
/// </summary>
public sealed class PartitionWorkerPrefetchAndHysteresisTests
{
    private static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(10);
    private static readonly TopicPartition Tp0 = new("orders", 0);
    private static readonly TopicPartition Tp1 = new("orders", 1);

    private static TaskCompletionSource NewTcs() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static async Task WaitUntilAsync(Func<bool> predicate, TimeSpan timeout)
    {
        var deadline = DateTime.UtcNow + timeout;
        while (!predicate())
        {
            if (DateTime.UtcNow >= deadline)
            {
                throw new TimeoutException("Condition was not satisfied within timeout.");
            }

            await Task.Delay(10).ConfigureAwait(false);
        }
    }

    private static ConsumeResult<byte[]?, byte[]> Record(TopicPartition tp, long offset, string messageId)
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
            Topic = tp.Topic,
            Partition = tp.Partition,
            Offset = new Offset(offset),
            Message = KafkaEnvelopeMapper.ToKafkaMessage(env),
        };
    }

    private static ConsumeResult<byte[]?, byte[]> Record(long offset, string messageId) =>
        Record(Tp0, offset, messageId);

    private static PartitionWorker CreateWorker(
        FakeKafkaConsumerPort consumer,
        FakeKafkaProducerPort producer,
        TransportMessageHandler handler,
        SemaphoreSlim? concurrencyGate = null,
        TimeProvider? timeProvider = null,
        int queueCapacity = 256,
        CancellationToken stopToken = default) =>
        new(
            Tp0,
            "kafka",
            "orders",
            handler,
            () => producer,
            new FakeKafkaAdminPort(),
            concurrencyGate ?? new SemaphoreSlim(1, 1),
            createTopics: true,
            timeProvider ?? TimeProvider.System,
            new CapturingLogger<KafkaTransport>(),
            p => consumer.Pause([p]),
            p => consumer.Resume([p]),
            tpo => consumer.Seek(tpo),
            (_, tpo) => consumer.StoreOffset(tpo),
            _ => { },
            queueCapacity: queueCapacity,
            transportStopToken: stopToken);

    [Fact]
    public async Task TryAccept_UnderDefaultCapacity_AcceptsBatchWithoutSeekOrPause_AndStoresContiguousOffsets()
    {
        var consumer = new FakeKafkaConsumerPort();
        var producer = new FakeKafkaProducerPort();
        var firstEntered = NewTcs();
        var releaseFirst = NewTcs();
        var processed = new ConcurrentQueue<(string Id, long Offset)>();
        var allDone = NewTcs();
        const int total = 64;

        var worker = CreateWorker(
            consumer,
            producer,
            async (msg, ct) =>
            {
                if (msg.Envelope.MessageId == "m-0")
                {
                    firstEntered.TrySetResult();
                    await releaseFirst.Task.WaitAsync(ct);
                }

                processed.Enqueue((msg.Envelope.MessageId, processed.Count));
                if (processed.Count == total)
                {
                    allDone.TrySetResult();
                }
            });

        worker.OnAssigned();

        Assert.True(worker.TryAccept(Record(0, "m-0")));
        await firstEntered.Task.WaitAsync(SafetyTimeout);

        for (var i = 1; i < total; i++)
        {
            Assert.True(worker.TryAccept(Record(i, $"m-{i}")));
        }

        // Below default high-water (256): zero seeks and zero pauses.
        Assert.Empty(consumer.SeekedOffsets);
        Assert.Empty(consumer.PausedPartitions);
        Assert.Empty(consumer.CurrentlyPaused);

        releaseFirst.TrySetResult();
        await allDone.Task.WaitAsync(SafetyTimeout);
        await worker.WaitForInFlightAsync(SafetyTimeout);

        Assert.Equal(Enumerable.Range(0, total).Select(i => $"m-{i}"), processed.Select(x => x.Id));
        Assert.Equal(Enumerable.Range(1, total).Select(i => (long)i), consumer.StoredOffsets.Select(o => o.Offset.Value));
        Assert.Empty(consumer.SeekedOffsets);
    }

    [Fact]
    public async Task Resume_FromWorkerThread_ExecutesImmediatelyWithoutWaitingForConsumeTimeout()
    {
        var ports = new FakeKafkaPortFactory();
        var consumeEntered = NewTcs();
        var allowConsumeReturn = new ManualResetEventSlim(false);
        var resumeCalledWhileConsumeBlocked = 0;

        var blockingConsumer = new BlockingConsumeFakePort(
            onConsumeWait: () => consumeEntered.TrySetResult(),
            consumeGate: allowConsumeReturn,
            onResume: () =>
            {
                if (!allowConsumeReturn.IsSet)
                {
                    Interlocked.Exchange(ref resumeCalledWhileConsumeBlocked, 1);
                }
            });

        ports.ConsumerFactory = (_, _, _, assigned, revoked, lost, committed) =>
        {
            blockingConsumer.BindCallbacks(assigned, revoked, lost, committed);
            return blockingConsumer;
        };

        await using var transport = new KafkaTransport().BootstrapServers("127.0.0.1:9092");
        transport.PortFactory = ports;
        transport.ConsumerGroupPrefix = "svc.";
        await transport.Start("kafka");

        var ep = new EndpointDefinition("orders", "kafka", [new MessageContractId("orders.created", 1)], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var m0Entered = NewTcs();
        var releaseM0 = NewTcs();
        var consumer = transport.CreateConsumer(ep, async (msg, ct) =>
        {
            if (msg.Envelope.MessageId == "m-0")
            {
                m0Entered.TrySetResult();
                await releaseM0.Task.WaitAsync(ct);
            }
        });
        await consumer.Start();

        blockingConsumer.TriggerAssigned(Tp0);
        // Enqueue 257 messages (1 in-flight + 256 queued -> triggers pause at high-water 256).
        for (var i = 0; i <= 256; i++)
        {
            blockingConsumer.Enqueue(Record(i, $"m-{i}"));
        }

        await m0Entered.Task.WaitAsync(SafetyTimeout);
        await blockingConsumer.WaitForPausedAsync(Tp0, SafetyTimeout);

        try
        {
            // Now block the poll loop inside Consume(PollTimeout) before releasing m0..m128.
            blockingConsumer.BlockNextEmptyConsume = true;
            await consumeEntered.Task.WaitAsync(SafetyTimeout);

            // Release m-0 so worker drains down to low-water (128) and resumes while Consume(PollTimeout) is still blocked.
            releaseM0.TrySetResult();

            var resumeObserved = await blockingConsumer.WaitForResumedAsync(Tp0, SafetyTimeout);
            Assert.Equal(Tp0, resumeObserved);
            Assert.Equal(1, Volatile.Read(ref resumeCalledWhileConsumeBlocked));
        }
        finally
        {
            allowConsumeReturn.Set();
        }

        await transport.Stop();
    }

    [Fact]
    public async Task RevokeMidQueue_DrainsQueueAndIgnoresLateOldEpochCompletion()
    {
        var consumer = new FakeKafkaConsumerPort();
        var producer = new FakeKafkaProducerPort();
        var staleEntered = NewTcs();
        var releaseStale = NewTcs();
        var freshDone = NewTcs();
        var executed = new ConcurrentQueue<string>();

        var worker = CreateWorker(
            consumer,
            producer,
            async (msg, _) =>
            {
                executed.Enqueue(msg.Envelope.MessageId);
                if (msg.Envelope.MessageId == "stale-0")
                {
                    staleEntered.TrySetResult();
                    await releaseStale.Task;
                }
                else if (msg.Envelope.MessageId == "fresh-0")
                {
                    freshDone.TrySetResult();
                }
            },
            concurrencyGate: new SemaphoreSlim(2, 2));

        worker.OnAssigned();
        Assert.True(worker.TryAccept(Record(0, "stale-0")));
        await staleEntered.Task.WaitAsync(SafetyTimeout);

        for (var i = 1; i <= 10; i++)
        {
            Assert.True(worker.TryAccept(Record(i, $"stale-{i}")));
        }

        Assert.False(await worker.OnRevokedAsync(TimeSpan.FromMilliseconds(5)));

        // Re-assigned: stale queued items 1..10 must have been cleared and never executed.
        worker.OnAssigned();
        Assert.True(worker.TryAccept(Record(100, "fresh-0")));
        await freshDone.Task.WaitAsync(SafetyTimeout);
        await worker.WaitForInFlightAsync(SafetyTimeout);

        releaseStale.TrySetResult();
        await Task.Delay(50);

        Assert.Equal(["stale-0", "fresh-0"], executed.ToArray());
        Assert.Equal([101L], consumer.StoredOffsets.Select(o => o.Offset.Value).ToArray());
    }

    [Fact]
    public async Task DlqTransientPause_WithQueuedRecords_DoesNotStartQueuedOrStoreOffsetUntilDlqPersists()
    {
        var fakeTime = new FakeTimeProvider();
        var timerObserver = new TimerObservingTimeProvider(fakeTime);
        var consumer = new FakeKafkaConsumerPort();
        var producer = new FakeKafkaProducerPort();
        var attempt = 0;
        var dlqFailedOnce = NewTcs();
        var handled = new ConcurrentQueue<string>();
        var allDone = NewTcs();

        producer.ProduceHandler = (topic, msg, _) =>
        {
            if (Interlocked.Increment(ref attempt) == 1)
            {
                dlqFailedOnce.TrySetResult();
                return Task.FromException<DeliveryResult<byte[]?, byte[]>>(
                    new ProduceException<byte[]?, byte[]>(new Error(ErrorCode.Local_Transport, "temp"), new DeliveryResult<byte[]?, byte[]>()));
            }

            producer.Produced.Enqueue((topic, msg));
            return Task.FromResult(new DeliveryResult<byte[]?, byte[]>
            {
                Topic = topic,
                Partition = new Partition(0),
                Offset = new Offset(0),
                Status = PersistenceStatus.Persisted,
                Message = msg,
            });
        };

        var m0Entered = NewTcs();
        var releaseM0 = NewTcs();
        var worker = CreateWorker(
            consumer,
            producer,
            async (msg, _) =>
            {
                handled.Enqueue(msg.Envelope.MessageId);
                if (msg.Envelope.MessageId == "m-0")
                {
                    m0Entered.TrySetResult();
                    await releaseM0.Task;
                    throw new InvalidOperationException("dlq-me");
                }

                if (msg.Envelope.MessageId == "m-4")
                {
                    allDone.TrySetResult();
                }
            },
            timeProvider: timerObserver);

        worker.OnAssigned();
        Assert.True(worker.TryAccept(Record(0, "m-0")));
        await m0Entered.Task.WaitAsync(SafetyTimeout);

        for (var i = 1; i <= 4; i++)
        {
            Assert.True(worker.TryAccept(Record(i, $"m-{i}")));
        }

        var backoffTimer = timerObserver.WaitForNextTimerAsync();
        releaseM0.TrySetResult();
        await dlqFailedOnce.Task.WaitAsync(SafetyTimeout);
        await consumer.WaitForPausedAsync(Tp0, SafetyTimeout);

        Assert.Equal(["m-0"], handled.ToArray());
        Assert.Empty(consumer.StoredOffsets);

        // Wait deterministically until Task.Delay arms on FakeTimeProvider, then advance 1 s for DLQ retry.
        await backoffTimer;
        fakeTime.Advance(TimeSpan.FromSeconds(1));

        await allDone.Task.WaitAsync(SafetyTimeout);
        await worker.WaitForInFlightAsync(SafetyTimeout);

        Assert.Equal(["m-0", "m-1", "m-2", "m-3", "m-4"], handled.ToArray());
        Assert.Equal([1L, 2L, 3L, 4L, 5L], consumer.StoredOffsets.Select(o => o.Offset.Value).ToArray());
        Assert.DoesNotContain(Tp0, consumer.CurrentlyPaused);
        Assert.Empty(consumer.SeekedOffsets);
    }

    [Fact]
    public async Task ConcurrencyLimit1_MultiplePartitionsUnderHighWater_DoesNotPausePerMessage()
    {
        var ports = new FakeKafkaPortFactory();
        await using var transport = new KafkaTransport().BootstrapServers("127.0.0.1:9092");
        transport.PortFactory = ports;
        transport.ConsumerGroupPrefix = "svc.";
        await transport.Start("kafka");

        var ep = new EndpointDefinition("orders", "kafka", [new MessageContractId("orders.created", 1)], null, ConcurrentMessageLimit: 1, null);
        await transport.Provisioner.Provision(ep);

        var p0Entered = NewTcs();
        var releaseP0 = NewTcs();
        var processed = 0;
        var allDone = NewTcs();

        var consumer = transport.CreateConsumer(ep, async (msg, ct) =>
        {
            if (msg.Envelope.MessageId == "p0-0")
            {
                p0Entered.TrySetResult();
                await releaseP0.Task.WaitAsync(ct);
            }

            if (Interlocked.Increment(ref processed) == 10)
            {
                allDone.TrySetResult();
            }
        });
        await consumer.Start();

        ports.DefaultConsumer.TriggerAssigned(Tp0, Tp1);
        ports.DefaultConsumer.Enqueue(Record(Tp0, 0, "p0-0"));
        await p0Entered.Task.WaitAsync(SafetyTimeout);

        for (var i = 1; i < 5; i++)
        {
            ports.DefaultConsumer.Enqueue(Record(Tp0, i, $"p0-{i}"));
        }

        for (var i = 0; i < 5; i++)
        {
            ports.DefaultConsumer.Enqueue(Record(Tp1, i, $"p1-{i}"));
        }

        releaseP0.TrySetResult();
        await allDone.Task.WaitAsync(SafetyTimeout);

        Assert.Empty(ports.DefaultConsumer.PausedPartitions);
        Assert.Empty(ports.DefaultConsumer.SeekedOffsets);
        await transport.Stop();
    }

    [Fact]
    public async Task Hysteresis_PausesAtHighWater_AndResumesAtLowWater_WithoutSeeking()
    {
        var consumer = new FakeKafkaConsumerPort();
        var producer = new FakeKafkaProducerPort();
        var itemGates = Enumerable.Range(0, 9).Select(_ => NewTcs()).ToArray();
        var itemEntered = Enumerable.Range(0, 9).Select(_ => NewTcs()).ToArray();
        var processed = new ConcurrentQueue<string>();

        var worker = CreateWorker(
            consumer,
            producer,
            async (msg, ct) =>
            {
                var idx = int.Parse(msg.Envelope.MessageId.AsSpan(2), System.Globalization.CultureInfo.InvariantCulture);
                itemEntered[idx].TrySetResult();
                await itemGates[idx].Task.WaitAsync(ct);
                processed.Enqueue(msg.Envelope.MessageId);
            },
            queueCapacity: 8); // highWater=8, lowWater=4

        worker.OnAssigned();

        // Item 0 -> in-flight.
        Assert.True(worker.TryAccept(Record(0, "m-0")));
        await itemEntered[0].Task.WaitAsync(SafetyTimeout);
        Assert.Equal(PartitionWorkerState.Processing, worker.State);

        // Items 1..7 -> queued below highWater (8): not paused, zero seeks.
        for (var i = 1; i <= 7; i++)
        {
            Assert.True(worker.TryAccept(Record(i, $"m-{i}")));
            Assert.Equal(PartitionWorkerState.Processing, worker.State);
            Assert.Empty(consumer.PausedPartitions);
        }

        // Item 8 -> queued count hits highWater (8): paused, still accepted without seeking!
        Assert.True(worker.TryAccept(Record(8, "m-8")));
        Assert.Equal(PartitionWorkerState.Paused, worker.State);
        Assert.Single(consumer.PausedPartitions);
        Assert.Contains(Tp0, consumer.CurrentlyPaused);
        Assert.Empty(consumer.SeekedOffsets);

        // Release items 0..2 -> queue drops 8 -> 7 -> 6 -> 5 (> lowWater 4): remains paused!
        for (var i = 0; i <= 2; i++)
        {
            itemGates[i].TrySetResult();
            await itemEntered[i + 1].Task.WaitAsync(SafetyTimeout);
            Assert.Contains(Tp0, consumer.CurrentlyPaused);
            Assert.Empty(consumer.ResumedPartitions);
            Assert.Equal(PartitionWorkerState.Paused, worker.State);
        }

        // Release item 3 -> dequeues item 4 into in-flight, queue count becomes 4 (== lowWater): resumes!
        itemGates[3].TrySetResult();
        await itemEntered[4].Task.WaitAsync(SafetyTimeout);
        Assert.DoesNotContain(Tp0, consumer.CurrentlyPaused);
        Assert.Single(consumer.ResumedPartitions);
        Assert.Equal(PartitionWorkerState.Processing, worker.State);

        for (var i = 4; i <= 8; i++)
        {
            itemGates[i].TrySetResult();
        }

        await worker.WaitForInFlightAsync(SafetyTimeout);
        Assert.Equal(PartitionWorkerState.Idle, worker.State);
        Assert.Equal(Enumerable.Range(0, 9).Select(i => $"m-{i}"), processed.ToArray());
        Assert.Equal(Enumerable.Range(1, 9).Select(i => (long)i), consumer.StoredOffsets.Select(o => o.Offset.Value).ToArray());
        Assert.Empty(consumer.SeekedOffsets);
    }

    [Fact]
    public async Task PartitionQueueCapacity_ValidationAndTransportWiring_Works()
    {
        await using var defaultTransport = new KafkaTransport();
        Assert.Equal(256, defaultTransport.PartitionQueueCapacity);

        Assert.Throws<ArgumentOutOfRangeException>(() => defaultTransport.PartitionQueueCapacity = 0);
        Assert.Throws<ArgumentOutOfRangeException>(() => defaultTransport.PartitionQueueCapacity = -1);
        Assert.Throws<ArgumentOutOfRangeException>(() => defaultTransport.PartitionQueueCapacity = 65_537);

        defaultTransport.PartitionQueueCapacity = 1;
        Assert.Equal(1, defaultTransport.PartitionQueueCapacity);
        defaultTransport.PartitionQueueCapacity = 65_536;
        Assert.Equal(65_536, defaultTransport.PartitionQueueCapacity);

        var ports = new FakeKafkaPortFactory();
        await using var transport = new KafkaTransport().BootstrapServers("127.0.0.1:9092");
        transport.PortFactory = ports;
        transport.ConsumerGroupPrefix = "svc.";
        transport.PartitionQueueCapacity = 4; // highWater=4, lowWater=2
        await transport.Start("kafka");

        var ep = new EndpointDefinition("orders", "kafka", [new MessageContractId("orders.created", 1)], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var gates = Enumerable.Range(0, 5).Select(_ => NewTcs()).ToArray();
        var entered = Enumerable.Range(0, 5).Select(_ => NewTcs()).ToArray();
        var consumer = transport.CreateConsumer(ep, async (msg, ct) =>
        {
            var idx = int.Parse(msg.Envelope.MessageId.AsSpan(2), System.Globalization.CultureInfo.InvariantCulture);
            entered[idx].TrySetResult();
            await gates[idx].Task.WaitAsync(ct);
        });
        await consumer.Start();

        ports.DefaultConsumer.TriggerAssigned(Tp0);
        // Send 5 records: #0 in-flight, #1..#4 fill PartitionQueueCapacity=4 -> pause on #4.
        for (var i = 0; i < 5; i++)
        {
            ports.DefaultConsumer.Enqueue(Record(i, $"m-{i}"));
        }

        try
        {
            await entered[0].Task.WaitAsync(SafetyTimeout);
            await ports.DefaultConsumer.WaitForPausedAsync(Tp0, SafetyTimeout);
            Assert.Empty(ports.DefaultConsumer.SeekedOffsets);
            ports.DefaultConsumer.ResumedPartitions.Clear();

            // Release #0 and #1 -> queue drops from 4 -> 3 -> 2 (lowWater) -> resumes.
            gates[0].TrySetResult();
            await entered[1].Task.WaitAsync(SafetyTimeout);
            Assert.Empty(ports.DefaultConsumer.ResumedPartitions);

            gates[1].TrySetResult();
            await entered[2].Task.WaitAsync(SafetyTimeout);
            // Wait for ExecutePollThreadPause's finally block to converge _appliedPaused/ReconcilePause if the poll thread paused right after Pause().
            await WaitUntilAsync(() => !ports.DefaultConsumer.ResumedPartitions.IsEmpty, SafetyTimeout);
            Assert.Single(ports.DefaultConsumer.ResumedPartitions);
        }
        finally
        {
            for (var i = 0; i < gates.Length; i++)
            {
                gates[i].TrySetResult();
            }
        }

        await transport.Stop();
    }

    private sealed class BlockingConsumeFakePort(
        Action onConsumeWait,
        ManualResetEventSlim consumeGate,
        Action onResume) : IKafkaConsumerPort
    {
        private readonly FakeKafkaConsumerPort _inner = new();
        private readonly ConcurrentQueue<TaskCompletionSource<TopicPartition>> _resumedWaiters = new();
        private volatile bool _blockNextEmptyConsume;
        private int _resumeCalls;
        private int _resumeCallsAtPause;

        public bool BlockNextEmptyConsume
        {
            get => _blockNextEmptyConsume;
            set => _blockNextEmptyConsume = value;
        }

        public void BindCallbacks(
            Action<List<TopicPartition>>? assignedHandler,
            Action<List<TopicPartitionOffset>>? revokedHandler,
            Action<List<TopicPartitionOffset>>? lostHandler,
            Action<CommittedOffsets>? committedHandler) =>
            _inner.BindCallbacks(assignedHandler, revokedHandler, lostHandler, committedHandler);

        public IReadOnlyList<TopicPartition> Assignment => _inner.Assignment;

        public void TriggerAssigned(params TopicPartition[] partitions) => _inner.TriggerAssigned(partitions);

        public void Enqueue(ConsumeResult<byte[]?, byte[]> result) => _inner.Enqueue(result);

        public Task<TopicPartition> WaitForPausedAsync(TopicPartition tp, TimeSpan timeout) =>
            _inner.WaitForPausedAsync(tp, timeout);

        public Task<TopicPartition> WaitForResumedAsync(TopicPartition tp, TimeSpan timeout)
        {
            if (Volatile.Read(ref _resumeCalls) > Volatile.Read(ref _resumeCallsAtPause)
                && !_inner.CurrentlyPaused.Contains(tp))
            {
                return Task.FromResult(tp);
            }

            var tcs = NewTcs<TopicPartition>();
            _resumedWaiters.Enqueue(tcs);
            if (Volatile.Read(ref _resumeCalls) > Volatile.Read(ref _resumeCallsAtPause)
                && !_inner.CurrentlyPaused.Contains(tp))
            {
                tcs.TrySetResult(tp);
            }

            return tcs.Task.WaitAsync(timeout);
        }

        public void Subscribe(IEnumerable<string> topics) => _inner.Subscribe(topics);
        public void Assign(IEnumerable<TopicPartitionOffset> partitions) => _inner.Assign(partitions);
        public void Assign(IEnumerable<TopicPartition> partitions) => _inner.Assign(partitions);
        public ConsumeResult<byte[]?, byte[]>? Consume(CancellationToken cancellationToken) => _inner.Consume(cancellationToken);

        public ConsumeResult<byte[]?, byte[]>? Consume(TimeSpan timeout)
        {
            var item = _inner.Consume(timeout);
            if (item is not null)
            {
                return item;
            }

            if (BlockNextEmptyConsume && !consumeGate.IsSet)
            {
                onConsumeWait();
                consumeGate.Wait(TimeSpan.FromSeconds(10));
            }

            return null;
        }

        public void StoreOffset(TopicPartitionOffset offset) => _inner.StoreOffset(offset);
        public List<TopicPartitionOffset> Commit() => _inner.Commit();
        public void Commit(IEnumerable<TopicPartitionOffset> offsets) => _inner.Commit(offsets);

        public void Pause(IEnumerable<TopicPartition> partitions)
        {
            Volatile.Write(ref _resumeCallsAtPause, Volatile.Read(ref _resumeCalls));
            _inner.Pause(partitions);
        }

        public void Resume(IEnumerable<TopicPartition> partitions)
        {
            _inner.Resume(partitions);
            Interlocked.Increment(ref _resumeCalls);
            onResume();
            foreach (var p in partitions)
            {
                while (_resumedWaiters.TryDequeue(out var waiter))
                {
                    waiter.TrySetResult(p);
                }
            }
        }

        public void Seek(TopicPartitionOffset tpo) => _inner.Seek(tpo);
        public WatermarkOffsets QueryWatermarkOffsets(TopicPartition topicPartition, TimeSpan timeout) => _inner.QueryWatermarkOffsets(topicPartition, timeout);
        public void Close() => _inner.Close();
        public void Dispose() => _inner.Dispose();
    }

    private static TaskCompletionSource<T> NewTcs<T>() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private sealed class TimerObservingTimeProvider(FakeTimeProvider inner) : TimeProvider
    {
        private readonly ConcurrentQueue<TaskCompletionSource<TimeSpan>> _waiters = new();

        public override DateTimeOffset GetUtcNow() => inner.GetUtcNow();

        public override long GetTimestamp() => inner.GetTimestamp();

        public override long TimestampFrequency => inner.TimestampFrequency;

        public Task<TimeSpan> WaitForNextTimerAsync()
        {
            var tcs = NewTcs<TimeSpan>();
            _waiters.Enqueue(tcs);
            return tcs.Task.WaitAsync(SafetyTimeout);
        }

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            var timer = inner.CreateTimer(callback, state, dueTime, period);
            if (dueTime != Timeout.InfiniteTimeSpan)
            {
                while (_waiters.TryDequeue(out var waiter))
                {
                    waiter.TrySetResult(dueTime);
                }
            }

            return timer;
        }
    }
}
