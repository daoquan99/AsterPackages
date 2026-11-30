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
                Producer,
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
            h.Producer,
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
}
