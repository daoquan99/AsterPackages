using System.Collections.Concurrent;
using Aster.Messaging;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.Kafka;
using Confluent.Kafka;
using Microsoft.Extensions.Time.Testing;

namespace Aster.Messaging.Transport.Kafka.Tests;

/// <summary>
/// At-least-once and §R2 N2 edge cases of <see cref="PartitionWorker"/>: records fetched while the partition is blocked
/// must be rewound (never skipped), a cleared block must not strand the read-ahead record, a transient failure of the
/// reduced copy keeps retrying it (no block), and a stop during dead-letter produce abandons without a reduced copy.
/// </summary>
public sealed class PartitionWorkerAtLeastOnceTests
{
    private static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(10);
    private static readonly TopicPartition Tp = new("orders", 0);

    private static TaskCompletionSource NewTcs() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static ConsumeResult<byte[]?, byte[]> Record(long offset, string messageId, byte[]? body = null)
    {
        var env = new MessageEnvelope(
            MessageId: messageId,
            MessageType: "orders.created",
            SchemaVersion: 1,
            ContentType: "application/json",
            CreatedAtUtc: new DateTimeOffset(2026, 11, 30, 12, 0, 0, TimeSpan.Zero),
            CorrelationId: null,
            CausationId: null,
            TraceParent: null,
            TenantId: null,
            PartitionKey: null,
            Headers: new Dictionary<string, string>(StringComparer.Ordinal),
            Body: body ?? "{\"v\":1}"u8.ToArray());

        return new ConsumeResult<byte[]?, byte[]>
        {
            Topic = Tp.Topic,
            Partition = Tp.Partition,
            Offset = new Offset(offset),
            Message = KafkaEnvelopeMapper.ToKafkaMessage(env),
        };
    }

    private static Task<DeliveryResult<byte[]?, byte[]>> Fail(ErrorCode code) =>
        Task.FromException<DeliveryResult<byte[]?, byte[]>>(
            new ProduceException<byte[]?, byte[]>(new Error(code, "x"), new DeliveryResult<byte[]?, byte[]>()));

    private static Task<DeliveryResult<byte[]?, byte[]>> Persisted(string topic, Message<byte[]?, byte[]> msg) =>
        Task.FromResult(new DeliveryResult<byte[]?, byte[]>
        {
            Topic = topic,
            Partition = new Partition(0),
            Offset = new Offset(0),
            Status = PersistenceStatus.Persisted,
            Message = msg,
        });

    private sealed class TimerObservingTimeProvider(FakeTimeProvider inner) : TimeProvider
    {
        private readonly ConcurrentQueue<TaskCompletionSource<TimeSpan>> _waiters = new();

        public override DateTimeOffset GetUtcNow() => inner.GetUtcNow();

        public override long GetTimestamp() => inner.GetTimestamp();

        public override long TimestampFrequency => inner.TimestampFrequency;

        public Task<TimeSpan> WaitForNextTimerAsync()
        {
            var tcs = new TaskCompletionSource<TimeSpan>(TaskCreationOptions.RunContinuationsAsynchronously);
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

    private sealed class Harness
    {
        public FakeKafkaProducerPort Producer { get; } = new();
        public FakeKafkaConsumerPort Consumer { get; } = new();
        public ConcurrentQueue<bool> BlockedChanges { get; } = new();
        public TaskCompletionSource Blocked { get; } = NewTcs();

        public PartitionWorker Create(
            TransportMessageHandler handler,
            TimeProvider time,
            CancellationToken stopToken = default) =>
            new(
                Tp,
                "kafka",
                "orders",
                handler,
                () => Producer,
                new FakeKafkaAdminPort(),
                new SemaphoreSlim(1, 1),
                createTopics: true,
                time,
                new CapturingLogger<KafkaTransport>(),
                p => Consumer.Pause([p]),
                p => Consumer.Resume([p]),
                tpo => Consumer.Seek(tpo),
                (_, tpo) => Consumer.StoreOffset(tpo),
                b =>
                {
                    BlockedChanges.Enqueue(b);
                    if (b)
                    {
                        Blocked.TrySetResult();
                    }
                },
                transportStopToken: stopToken);
    }

    [Fact]
    public async Task PartitionWorker_StateMachine_RecordFetchedWhileBlocked_SeekedBack_NotSkipped()
    {
        var fakeTime = new FakeTimeProvider();
        var time = new TimerObservingTimeProvider(fakeTime);
        var h = new Harness();
        var dlqAllowed = 0;
        h.Producer.ProduceHandler = (topic, msg, _) =>
            Volatile.Read(ref dlqAllowed) == 0 ? Fail(ErrorCode.TopicAuthorizationFailed) : Persisted(topic, msg);

        var handled = new ConcurrentQueue<string>();
        var worker = h.Create(
            (m, _) =>
            {
                handled.Enqueue(m.Envelope.MessageId);
                throw new InvalidOperationException("boom");
            },
            time);
        worker.OnAssigned();

        var firstBackoff = time.WaitForNextTimerAsync();
        Assert.True(worker.TryAccept(Record(0, "m0")));
        await h.Blocked.Task.WaitAsync(SafetyTimeout);
        await firstBackoff;
        Assert.Equal(PartitionWorkerState.Blocked, worker.State);

        // A record that librdkafka handed out before the pause took effect: must be rewound, not dropped.
        Assert.False(worker.TryAccept(Record(1, "m1")));
        Assert.Contains(h.Consumer.SeekedOffsets, s => s.TopicPartition == Tp && s.Offset.Value == 1);
        Assert.Contains(Tp, h.Consumer.CurrentlyPaused);
        Assert.Empty(h.Consumer.StoredOffsets);

        // Block clears once the DLQ produce succeeds; only offset 0 (+1) is stored, never past the rewound record.
        Volatile.Write(ref dlqAllowed, 1);
        fakeTime.Advance(TimeSpan.FromSeconds(1));
        await h.Consumer.WaitForStoredOffsetAsync(SafetyTimeout);
        await worker.WaitForInFlightAsync(SafetyTimeout);

        Assert.Equal([1L], h.Consumer.StoredOffsets.Select(o => o.Offset.Value).ToArray());
        Assert.Equal(["m0"], handled.ToArray());
        Assert.Equal(PartitionWorkerState.Idle, worker.State);
        Assert.False(worker.IsBlocked);
        Assert.DoesNotContain(Tp, h.Consumer.CurrentlyPaused);
        Assert.Equal([true, false], h.BlockedChanges.ToArray());
    }

    [Fact]
    public async Task PartitionWorker_StateMachine_BlockClears_QueuedRecordStillProcessed()
    {
        var fakeTime = new FakeTimeProvider();
        var time = new TimerObservingTimeProvider(fakeTime);
        var h = new Harness();
        var dlqAllowed = 0;
        h.Producer.ProduceHandler = (topic, msg, _) =>
            Volatile.Read(ref dlqAllowed) == 0 ? Fail(ErrorCode.TopicAuthorizationFailed) : Persisted(topic, msg);

        var m0Entered = NewTcs();
        var releaseM0 = NewTcs();
        var m1Done = NewTcs();
        var worker = h.Create(
            async (m, ct) =>
            {
                if (m.Envelope.MessageId == "m0")
                {
                    m0Entered.TrySetResult();
                    await releaseM0.Task.WaitAsync(ct);
                    throw new InvalidOperationException("boom");
                }

                m1Done.TrySetResult();
            },
            time);
        worker.OnAssigned();

        Assert.True(worker.TryAccept(Record(0, "m0")));
        await m0Entered.Task.WaitAsync(SafetyTimeout);
        Assert.True(worker.TryAccept(Record(1, "m1"))); // read-ahead slot, partition paused for queue

        var backoff = time.WaitForNextTimerAsync();
        releaseM0.TrySetResult();
        await h.Blocked.Task.WaitAsync(SafetyTimeout);
        await backoff;
        Assert.Equal(PartitionWorkerState.Blocked, worker.State);

        Volatile.Write(ref dlqAllowed, 1);
        fakeTime.Advance(TimeSpan.FromSeconds(1));
        await m1Done.Task.WaitAsync(SafetyTimeout);
        await worker.WaitForInFlightAsync(SafetyTimeout);

        Assert.Equal([1L, 2L], h.Consumer.StoredOffsets.Select(o => o.Offset.Value).ToArray());
        Assert.Equal(PartitionWorkerState.Idle, worker.State);
        Assert.DoesNotContain(Tp, h.Consumer.CurrentlyPaused);
    }

    [Fact]
    public async Task DeadLetter_ReducedCopyTransientError_RetriesReducedCopy_NotBlocked()
    {
        var fakeTime = new FakeTimeProvider();
        var time = new TimerObservingTimeProvider(fakeTime);
        var h = new Harness();
        var reducedAttempts = 0;
        var produced = new ConcurrentQueue<Message<byte[]?, byte[]>>();
        h.Producer.ProduceHandler = (topic, msg, _) =>
        {
            if (msg.Value.Length > 0)
            {
                return Fail(ErrorCode.MsgSizeTooLarge);
            }

            if (Interlocked.Increment(ref reducedAttempts) == 1)
            {
                return Fail(ErrorCode.Local_Transport);
            }

            produced.Enqueue(msg);
            return Persisted(topic, msg);
        };

        var worker = h.Create((_, _) => throw new InvalidOperationException("boom"), time);
        worker.OnAssigned();

        var backoff = time.WaitForNextTimerAsync();
        Assert.True(worker.TryAccept(Record(3, "big", new byte[2048])));
        Assert.Equal(TimeSpan.FromSeconds(1), await backoff);
        Assert.Equal(PartitionWorkerState.Paused, worker.State);
        Assert.Empty(h.Consumer.StoredOffsets);

        fakeTime.Advance(TimeSpan.FromSeconds(1));
        await worker.WaitForInFlightAsync(SafetyTimeout);

        Assert.Equal(2, reducedAttempts);
        var reduced = Assert.Single(produced);
        Assert.Empty(reduced.Value);
        Assert.True(reduced.Headers.TryGetLastBytes(AsterHeaders.DeadLetterBodyDropped, out _));
        Assert.Equal([4L], h.Consumer.StoredOffsets.Select(o => o.Offset.Value).ToArray());
        Assert.Empty(h.BlockedChanges);
    }

    [Fact]
    public async Task DeadLetterProduce_FailsAfterStop_AllowListedCode_Abandoned_NoReducedCopy()
    {
        var h = new Harness();
        var produceEntered = NewTcs();
        var releaseProduce = new TaskCompletionSource<ErrorCode>(TaskCreationOptions.RunContinuationsAsynchronously);
        var produceCalls = 0;
        h.Producer.ProduceHandler = async (_, _, _) =>
        {
            Interlocked.Increment(ref produceCalls);
            produceEntered.TrySetResult();
            var code = await releaseProduce.Task;
            throw new ProduceException<byte[]?, byte[]>(new Error(code, "x"), new DeliveryResult<byte[]?, byte[]>());
        };

        var worker = h.Create((_, _) => throw new InvalidOperationException("boom"), TimeProvider.System);
        worker.OnAssigned();
        Assert.True(worker.TryAccept(Record(9, "stopping")));
        await produceEntered.Task.WaitAsync(SafetyTimeout);

        worker.BeginStopping();
        releaseProduce.TrySetResult(ErrorCode.MsgSizeTooLarge); // would be ReducedCopy if not stopping
        await worker.WaitForInFlightAsync(SafetyTimeout);

        Assert.Equal(1, produceCalls);
        Assert.Empty(h.Consumer.StoredOffsets);
        Assert.Empty(h.BlockedChanges);
    }

    [Fact]
    public async Task TransportDispose_CancelsInFlightHandler_WaitsForAsyncCleanup_NoOffsetStored()
    {
        var ports = new FakeKafkaPortFactory();
        var transport = new KafkaTransport().BootstrapServers("127.0.0.1:9092");
        transport.PortFactory = ports;
        transport.ConsumerGroupPrefix = "svc.";
        await transport.Start("kafka");

        var ep = new EndpointDefinition("orders", "kafka", [new MessageContractId("orders.created", 1)], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var entered = NewTcs();
        var cleanupStarted = NewTcs();
        var cleanupCanFinish = NewTcs();
        var cleanupCompleted = 0;
        var consumer = transport.CreateConsumer(ep, async (_, ct) =>
        {
            entered.TrySetResult();
            try
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, ct);
            }
            finally
            {
                cleanupStarted.TrySetResult();
                await cleanupCanFinish.Task;
                Volatile.Write(ref cleanupCompleted, 1);
            }
        });
        await consumer.Start();

        ports.DefaultConsumer.TriggerAssigned(Tp);
        ports.DefaultConsumer.Enqueue(Record(0, "in-flight"));
        await entered.Task.WaitAsync(SafetyTimeout);

        var disposeTask = transport.DisposeAsync().AsTask();
        await cleanupStarted.Task.WaitAsync(SafetyTimeout);
        Assert.False(disposeTask.IsCompleted);

        cleanupCanFinish.TrySetResult();
        await disposeTask.WaitAsync(SafetyTimeout);

        Assert.Equal(1, Volatile.Read(ref cleanupCompleted));
        Assert.Empty(ports.DefaultConsumer.StoredOffsets);
        Assert.Empty(ports.DefaultProducer.Produced); // abandoned, not dead-lettered
    }

    [Fact]
    public async Task OnAssigned_AfterRevokeDrainTimeout_StaleHandlerDoesNotClearNewEpochQueue()
    {
        var h = new Harness();
        var staleEntered = NewTcs();
        var releaseStale = NewTcs();
        var freshEntered = NewTcs();
        var releaseFresh = NewTcs();
        var nextDone = NewTcs();
        var worker = new PartitionWorker(
            Tp,
            "kafka",
            "orders",
            async (m, _) =>
            {
                switch (m.Envelope.MessageId)
                {
                    case "stale":
                        staleEntered.TrySetResult();
                        await releaseStale.Task;
                        break;
                    case "fresh":
                        freshEntered.TrySetResult();
                        await releaseFresh.Task;
                        break;
                    default:
                        nextDone.TrySetResult();
                        break;
                }
            },
            () => h.Producer,
            new FakeKafkaAdminPort(),
            new SemaphoreSlim(2, 2),
            createTopics: true,
            TimeProvider.System,
            new CapturingLogger<KafkaTransport>(),
            p => h.Consumer.Pause([p]),
            p => h.Consumer.Resume([p]),
            tpo => h.Consumer.Seek(tpo),
            (_, tpo) => h.Consumer.StoreOffset(tpo),
            _ => { });

        worker.OnAssigned();
        Assert.True(worker.TryAccept(Record(0, "stale")));
        await staleEntered.Task.WaitAsync(SafetyTimeout);
        Assert.False(await worker.OnRevokedAsync(TimeSpan.FromMilliseconds(1)));

        // Same partition re-assigned to this consumer (cooperative-sticky) while the abandoned handler still runs.
        worker.OnAssigned();
        Assert.True(worker.TryAccept(Record(0, "fresh")));
        await freshEntered.Task.WaitAsync(SafetyTimeout);
        Assert.True(worker.TryAccept(Record(1, "next")));

        releaseStale.TrySetResult(); // stale loop finishes: must neither store offset nor drop the queued "next"
        releaseFresh.TrySetResult();
        await nextDone.Task.WaitAsync(SafetyTimeout);
        await worker.WaitForInFlightAsync(SafetyTimeout);

        Assert.Equal([1L, 2L], h.Consumer.StoredOffsets.Select(o => o.Offset.Value).ToArray());
    }

    [Theory]
    [InlineData(ErrorCode.Local_PurgeQueue)]
    [InlineData(ErrorCode.Local_PurgeInflight)]
    [InlineData(ErrorCode.Local_Destroy)]
    [InlineData(ErrorCode.Local_DestroyBroker)]
    public async Task DeadLetterProduce_PurgeWithoutStop_TransientRetry_FullCopy_StoresOffset(ErrorCode purgeCode)
    {
        var fakeTime = new FakeTimeProvider();
        var time = new TimerObservingTimeProvider(fakeTime);
        var h = new Harness();
        var attempts = 0;
        var produced = new ConcurrentQueue<Message<byte[]?, byte[]>>();

        h.Producer.ProduceHandler = (topic, msg, _) =>
        {
            if (Interlocked.Increment(ref attempts) == 1)
            {
                return Fail(purgeCode);
            }

            produced.Enqueue(msg);
            return Persisted(topic, msg);
        };

        var worker = h.Create((_, _) => throw new InvalidOperationException("boom"), time, stopToken: CancellationToken.None);
        worker.OnAssigned();

        var firstBackoff = time.WaitForNextTimerAsync();
        var payload = "{\"keep\":\"full\"}"u8.ToArray();
        Assert.True(worker.TryAccept(Record(5, "purge-not-stop", payload)));

        Assert.Equal(TimeSpan.FromSeconds(1), await firstBackoff);
        Assert.Empty(h.Consumer.StoredOffsets);
        Assert.Empty(h.Consumer.SeekedOffsets);
        Assert.Contains(Tp, h.Consumer.CurrentlyPaused);
        Assert.Empty(h.BlockedChanges);

        fakeTime.Advance(TimeSpan.FromSeconds(1));
        await worker.WaitForInFlightAsync(SafetyTimeout);

        Assert.Equal(2, attempts);
        var dlq = Assert.Single(produced);
        Assert.Equal(payload, dlq.Value);
        Assert.False(dlq.Headers.TryGetLastBytes(AsterHeaders.DeadLetterBodyDropped, out _));
        Assert.Equal([6L], h.Consumer.StoredOffsets.Select(o => o.Offset.Value).ToArray());
        Assert.Equal(PartitionWorkerState.Idle, worker.State);
    }

    [Fact]
    public async Task DeadLetterProduce_AbandonOnStop_SeeksInFlightAndQueued_ClearsPausedForDlq_NeverStoresHigherOffset()
    {
        var fakeTime = new FakeTimeProvider();
        var time = new TimerObservingTimeProvider(fakeTime);
        var h = new Harness();
        var m0Entered = NewTcs();
        var releaseM0 = NewTcs();
        var produceAttempt2Entered = NewTcs();
        var releaseAttempt2 = NewTcs();
        var produceAttempt = 0;

        h.Producer.ProduceHandler = async (_, _, _) =>
        {
            if (Interlocked.Increment(ref produceAttempt) == 1)
            {
                throw new ProduceException<byte[]?, byte[]>(new Error(ErrorCode.Local_Transport, "temp"), new DeliveryResult<byte[]?, byte[]>());
            }

            produceAttempt2Entered.TrySetResult();
            await releaseAttempt2.Task;
            throw new ProduceException<byte[]?, byte[]>(new Error(ErrorCode.Local_PurgeQueue, "purged-on-stop"), new DeliveryResult<byte[]?, byte[]>());
        };

        using var stopCts = new CancellationTokenSource();
        var worker = h.Create(
            async (m, _) =>
            {
                if (m.Envelope.MessageId == "ok-9")
                {
                    return;
                }

                if (m.Envelope.MessageId == "fail-10")
                {
                    m0Entered.TrySetResult();
                    await releaseM0.Task;
                    throw new InvalidOperationException("boom");
                }
            },
            time,
            stopToken: stopCts.Token);
        worker.OnAssigned();

        // Offset 9 succeeds and stores 10.
        Assert.True(worker.TryAccept(Record(9, "ok-9")));
        await worker.WaitForInFlightAsync(SafetyTimeout);
        Assert.Equal([10L], h.Consumer.StoredOffsets.Select(o => o.Offset.Value).ToArray());

        // Offset 10 enters handler; offset 11 is buffered as queued read-ahead.
        Assert.True(worker.TryAccept(Record(10, "fail-10")));
        await m0Entered.Task.WaitAsync(SafetyTimeout);
        Assert.True(worker.TryAccept(Record(11, "queued-11")));

        // Release offset 10 -> fails -> attempt 1 DLQ transient pause (_pausedForDlq = true) -> arms 1s backoff.
        var backoff = time.WaitForNextTimerAsync();
        releaseM0.TrySetResult();
        await backoff;

        // Advance to attempt 2; hold inside ProduceAsync, then stop and fail with Local_PurgeQueue.
        fakeTime.Advance(TimeSpan.FromSeconds(1));
        await produceAttempt2Entered.Task.WaitAsync(SafetyTimeout);

        worker.BeginStopping();
        stopCts.Cancel();
        releaseAttempt2.TrySetResult();
        await worker.WaitForInFlightAsync(SafetyTimeout);

        // Must never store any offset > 10 (neither 11 nor 12).
        Assert.Equal([10L], h.Consumer.StoredOffsets.Select(o => o.Offset.Value).ToArray());
        // Both queued (11) and in-flight (10) were seeked, with in-flight (10) last so position rewinds to 10.
        var seeks = h.Consumer.SeekedOffsets.Select(s => s.Offset.Value).ToArray();
        Assert.Contains(10L, seeks);
        Assert.Contains(11L, seeks);
        Assert.Equal(10L, seeks[^1]);
        Assert.False(worker.IsPausedForDlq);
        Assert.Equal(PartitionWorkerState.Idle, worker.State);
    }

    [Fact]
    public async Task OnRevokedAsync_TimeoutWhileBlocked_ClearsIsBlockedAndSetsIdle()
    {
        var fakeTime = new FakeTimeProvider();
        var time = new TimerObservingTimeProvider(fakeTime);
        var h = new Harness();
        var attempt = 0;
        var secondAttemptHeld = NewTcs();
        var releaseSecondAttempt = NewTcs();

        h.Producer.ProduceHandler = async (_, _, _) =>
        {
            if (Interlocked.Increment(ref attempt) == 1)
            {
                throw new ProduceException<byte[]?, byte[]>(new Error(ErrorCode.TopicAuthorizationFailed, "acl"), new DeliveryResult<byte[]?, byte[]>());
            }

            secondAttemptHeld.TrySetResult();
            await releaseSecondAttempt.Task;
            throw new ProduceException<byte[]?, byte[]>(new Error(ErrorCode.TopicAuthorizationFailed, "acl"), new DeliveryResult<byte[]?, byte[]>());
        };

        var worker = h.Create((_, _) => throw new InvalidOperationException("boom"), time);
        worker.OnAssigned();

        var firstBackoff = time.WaitForNextTimerAsync();
        Assert.True(worker.TryAccept(Record(0, "blocked-msg")));
        await h.Blocked.Task.WaitAsync(SafetyTimeout);
        await firstBackoff;
        Assert.True(worker.IsBlocked);
        Assert.Equal(PartitionWorkerState.Blocked, worker.State);

        fakeTime.Advance(TimeSpan.FromSeconds(1));
        await secondAttemptHeld.Task.WaitAsync(SafetyTimeout);

        var revokeTimer = time.WaitForNextTimerAsync();
        var revokeTask = worker.OnRevokedAsync(TimeSpan.FromSeconds(30));
        await revokeTimer; // revoke drain timeout timer
        fakeTime.Advance(TimeSpan.FromSeconds(30));
        var drained = await revokeTask.WaitAsync(SafetyTimeout);

        Assert.False(drained);
        Assert.False(worker.IsBlocked);
        Assert.Equal(PartitionWorkerState.Idle, worker.State);
        Assert.Equal([true, false], h.BlockedChanges.ToArray());

        releaseSecondAttempt.TrySetResult();
        await worker.WaitForInFlightAsync(SafetyTimeout);
        Assert.False(worker.IsBlocked);
        Assert.Empty(h.Consumer.StoredOffsets);
    }

    [Fact]
    public async Task DeadLetter_ProducerRecoveryDuringDlqRetry_UsesNewProducer_StoresOffsetAfterAck()
    {
        var fakeTime = new FakeTimeProvider();
        var time = new TimerObservingTimeProvider(fakeTime);
        var ports = new FakeKafkaPortFactory();
        var producer1 = new FakeKafkaProducerPort();
        var producer2 = new FakeKafkaProducerPort();
        var producerCreations = 0;

        var produce1Entered = NewTcs();
        var releaseProduce1 = NewTcs();
        producer1.ProduceHandler = async (_, _, _) =>
        {
            produce1Entered.TrySetResult();
            await releaseProduce1.Task;
            throw new ProduceException<byte[]?, byte[]>(new Error(ErrorCode.Local_Transport, "faulted producer"), new DeliveryResult<byte[]?, byte[]>());
        };

        var producer2Acked = NewTcs();
        producer2.ProduceHandler = (topic, msg, _) =>
        {
            producer2.Produced.Enqueue((topic, msg));
            producer2Acked.TrySetResult();
            return Persisted(topic, msg);
        };

        ports.ProducerFactory = (_, _, _) =>
        {
            var idx = Interlocked.Increment(ref producerCreations);
            return idx == 1 ? producer1 : producer2;
        };

        await using var transport = new KafkaTransport().BootstrapServers("127.0.0.1:9092");
        transport.PortFactory = ports;
        transport.TimeProvider = time;
        transport.ConsumerGroupPrefix = "svc.";
        await transport.Start("kafka");

        var ep = new EndpointDefinition("orders", "kafka", [new MessageContractId("orders.created", 1)], null, 1, null);
        await transport.Provisioner.Provision(ep);

        await using var consumer = transport.CreateConsumer(ep, (_, _) => throw new InvalidOperationException("trigger dlq"));
        await consumer.Start();

        ports.DefaultConsumer.TriggerAssigned(Tp);
        ports.DefaultConsumer.Enqueue(Record(0, "dlq-recover-1"));

        try
        {
            // 1. DLQ attempt 1 is in flight on producer1.
            await produce1Entered.Task.WaitAsync(SafetyTimeout);

            // 2. Fatal error triggers producer recovery -> arms 1s recovery timer.
            var recoveryTimer = time.WaitForNextTimerAsync();
            ports.LastProducerErrorHandler!(new Error(ErrorCode.Local_Fatal, "fatal", isFatal: true));
            Assert.Equal(TimeSpan.FromSeconds(1), await recoveryTimer);

            // 3. Recovery runs, creates producer2, swaps transport producer, and MUST wait for producer1's in-flight produce before disposing producer1.
            fakeTime.Advance(TimeSpan.FromSeconds(1));
            await KafkaIntegrationWaitHelper.WaitUntilAsync(() => ports.ProducerConfigs.Count >= 2, SafetyTimeout);
            Assert.False(producer1.Disposed);
            Assert.Empty(ports.DefaultConsumer.StoredOffsets);

            // 4. In-flight produce1 finishes with transient error -> producer1 gets disposed, DLQ arms 1s backoff timer.
            var dlqRetryTimer = time.WaitForNextTimerAsync();
            releaseProduce1.TrySetResult();
            await KafkaIntegrationWaitHelper.WaitUntilAsync(() => producer1.Disposed, SafetyTimeout);
            Assert.Equal(TimeSpan.FromSeconds(1), await dlqRetryTimer);
            Assert.Empty(ports.DefaultConsumer.StoredOffsets);

            // 5. Advance DLQ backoff -> attempt 2 must acquire producer2 (not disposed producer1), write to DLQ, then store offset 1.
            fakeTime.Advance(TimeSpan.FromSeconds(1));
            await producer2Acked.Task.WaitAsync(SafetyTimeout);
            await ports.DefaultConsumer.WaitForStoredOffsetAsync(SafetyTimeout);

            Assert.Empty(producer1.Produced);
            var dlqItem = Assert.Single(producer2.Produced);
            Assert.Equal("orders.dead-letter", dlqItem.Topic);
            Assert.Equal([1L], ports.DefaultConsumer.StoredOffsets.Select(o => o.Offset.Value).ToArray());
            Assert.False(producer2.Disposed);
            Assert.Equal(TransportHealthStatus.Healthy, transport.GetHealth().Status);
        }
        finally
        {
            releaseProduce1.TrySetResult();
        }

        await transport.Stop();
    }

    [Fact]
    public async Task Stop_WhileQueuedRecordPending_InFlightCompletes_QueuedRecordSeekedBack()
    {
        var h = new Harness();
        var m0Entered = NewTcs();
        var releaseM0 = NewTcs();
        var handled = new ConcurrentQueue<string>();

        var worker = h.Create(
            async (m, _) =>
            {
                handled.Enqueue(m.Envelope.MessageId);
                if (m.Envelope.MessageId == "m0")
                {
                    m0Entered.TrySetResult();
                    await releaseM0.Task;
                }
            },
            TimeProvider.System);
        worker.OnAssigned();

        Assert.True(worker.TryAccept(Record(0, "m0")));
        await m0Entered.Task.WaitAsync(SafetyTimeout);
        Assert.True(worker.TryAccept(Record(1, "m1"))); // queued read-ahead

        worker.BeginStopping();
        releaseM0.TrySetResult();
        await worker.WaitForInFlightAsync(SafetyTimeout);

        Assert.Equal(["m0"], handled.ToArray());
        Assert.Equal([1L], h.Consumer.StoredOffsets.Select(o => o.Offset.Value).ToArray());
        Assert.Contains(h.Consumer.SeekedOffsets, s => s.TopicPartition == Tp && s.Offset.Value == 1);
    }

    private static class KafkaIntegrationWaitHelper
    {
        public static async Task WaitUntilAsync(Func<bool> predicate, TimeSpan timeout)
        {
            var deadline = DateTime.UtcNow + timeout;
            while (!predicate())
            {
                if (DateTime.UtcNow >= deadline)
                {
                    throw new TimeoutException("Condition was not satisfied within timeout.");
                }

                await Task.Yield();
            }
        }
    }
}
