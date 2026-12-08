using System.Collections.Concurrent;
using System.Reflection;
using Aster.Messaging;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.Kafka;
using Confluent.Kafka;
using Microsoft.Extensions.Time.Testing;

namespace Aster.Messaging.Transport.Kafka.Tests;

/// <summary>
/// Reproduces and verifies concurrency fixes for w5-kafka-consumer-fix1:
/// P1-1 Pause/Resume reconcile under arbitrary interleavings,
/// P2-1 per-epoch _nextExpectedOffset guard on seek-back/overflow,
/// P2-2 loopId guard on _inFlightTask cleanup,
/// P2-3 defensive Resume on partition assign,
/// P2-5 DLQ Blocked with capacity &gt; 1 and queue overflow handling.
/// </summary>
public sealed class PartitionWorkerConcurrencyFixTests
{
    private static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(10);
    private static readonly TopicPartition Tp0 = new("orders", 0);

    private static TaskCompletionSource NewTcs() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static TaskCompletionSource<T> NewTcs<T>() => new(TaskCreationOptions.RunContinuationsAsynchronously);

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

    private static PartitionWorker CreateWorker(
        FakeKafkaConsumerPort consumer,
        FakeKafkaProducerPort producer,
        TransportMessageHandler handler,
        TimeProvider? timeProvider = null,
        int queueCapacity = 256,
        Action<TopicPartition>? onPause = null,
        Action<TopicPartition>? onResume = null,
        Action<TopicPartitionOffset>? onSeek = null,
        CancellationToken stopToken = default) =>
        new(
            Tp0,
            "kafka",
            "orders",
            handler,
            () => producer,
            new FakeKafkaAdminPort(),
            new SemaphoreSlim(4, 4),
            createTopics: true,
            timeProvider ?? TimeProvider.System,
            new CapturingLogger<KafkaTransport>(),
            onPause ?? (p => consumer.Pause([p])),
            onResume ?? (p => consumer.Resume([p])),
            onSeek ?? (tpo => consumer.Seek(tpo)),
            (_, tpo) => consumer.StoreOffset(tpo),
            _ => { },
            queueCapacity: queueCapacity,
            transportStopToken: stopToken);

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task PauseBlockedOnGate_WorkerDrainsQueue_PartitionNotLeftPaused(int capacity)
    {
        var consumer = new FakeKafkaConsumerPort();
        var producer = new FakeKafkaProducerPort();
        var pauseEntered = NewTcs();
        var pauseGate = new ManualResetEventSlim(false);

        var m0Entered = NewTcs();
        var releaseM0 = NewTcs();
        var total = capacity + 1;
        var processedCount = 0;
        var allProcessed = NewTcs();

        var worker = CreateWorker(
            consumer,
            producer,
            async (msg, ct) =>
            {
                if (msg.Envelope.MessageId == "m-0")
                {
                    m0Entered.TrySetResult();
                    await releaseM0.Task.WaitAsync(ct);
                }

                if (Interlocked.Increment(ref processedCount) == total)
                {
                    allProcessed.TrySetResult();
                }
            },
            queueCapacity: capacity,
            onPause: p =>
            {
                pauseEntered.TrySetResult();
                Assert.True(pauseGate.Wait(SafetyTimeout), "Timed out waiting for pauseGate.");
                consumer.Pause([p]);
            });

        worker.OnAssigned();

        Assert.True(worker.TryAccept(Record(0, "m-0")));
        await m0Entered.Task.WaitAsync(SafetyTimeout);

        // Fill queue up to highWater (capacity). The final TryAccept triggers Pause and blocks on pauseGate.
        Task<bool>? pauseAcceptTask = null;
        for (var i = 1; i <= capacity; i++)
        {
            var offset = i;
            if (i < capacity)
            {
                Assert.True(worker.TryAccept(Record(offset, $"m-{offset}")));
            }
            else
            {
                pauseAcceptTask = Task.Run(() => worker.TryAccept(Record(offset, $"m-{offset}")));
            }
        }

        await pauseEntered.Task.WaitAsync(SafetyTimeout);

        // While Pause is still blocked on pauseGate, worker drains the entire queue and becomes Idle.
        releaseM0.TrySetResult();
        await allProcessed.Task.WaitAsync(SafetyTimeout);
        await worker.WaitForInFlightAsync(SafetyTimeout);
        Assert.Equal(PartitionWorkerState.Idle, worker.State);

        // Release Pause gate; reconciler must converge to resumed (not left paused on empty queue).
        pauseGate.Set();
        Assert.True(await pauseAcceptTask!.WaitAsync(SafetyTimeout));

        Assert.Equal(PartitionWorkerState.Idle, worker.State);
        Assert.DoesNotContain(Tp0, consumer.CurrentlyPaused);
        Assert.Equal(
            Enumerable.Range(1, total).Select(i => (long)i).ToArray(),
            consumer.StoredOffsets.Select(o => o.Offset.Value).ToArray());
    }

    [Fact]
    public async Task DlqClear_WithCapacity3_RacingWithHighWaterPause_StaysPausedAfterFirstDequeue()
    {
        var fakeTime = new FakeTimeProvider();
        var timerObserver = new TimerObservingTimeProvider(fakeTime);
        var consumer = new FakeKafkaConsumerPort();
        var producer = new FakeKafkaProducerPort();
        var attempt = 0;
        var dlqFailedOnce = NewTcs();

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

        var resumeEntered = NewTcs();
        var resumeGate = new ManualResetEventSlim(false);
        var blockNextResume = 0;
        var m1Entered = NewTcs();
        var releaseM1 = NewTcs();

        var worker = CreateWorker(
            consumer,
            producer,
            async (msg, ct) =>
            {
                if (msg.Envelope.MessageId == "m-0")
                {
                    throw new InvalidOperationException("dlq");
                }

                if (msg.Envelope.MessageId == "m-1")
                {
                    m1Entered.TrySetResult();
                    await releaseM1.Task.WaitAsync(ct);
                }
            },
            timeProvider: timerObserver,
            queueCapacity: 3, // highWater=3, lowWater=1
            onResume: p =>
            {
                if (Interlocked.CompareExchange(ref blockNextResume, 0, 1) == 1)
                {
                    resumeEntered.TrySetResult();
                    Assert.True(resumeGate.Wait(SafetyTimeout), "Timed out waiting for resumeGate.");
                }

                consumer.Resume([p]);
            });

        worker.OnAssigned();
        var backoffTimer = timerObserver.WaitForNextTimerAsync();
        Assert.True(worker.TryAccept(Record(0, "m-0")));
        await dlqFailedOnce.Task.WaitAsync(SafetyTimeout);
        await consumer.WaitForPausedAsync(Tp0, SafetyTimeout);
        await backoffTimer;

        Volatile.Write(ref blockNextResume, 1);
        var advanceTask = Task.Run(() => fakeTime.Advance(TimeSpan.FromSeconds(1)));
        await resumeEntered.Task.WaitAsync(SafetyTimeout);

        // m1, m2, m3 fill queue to highWater = 3 while ClearDlqPauseAndBlocked is blocked inside Resume.
        Assert.True(worker.TryAccept(Record(1, "m-1")));
        Assert.True(worker.TryAccept(Record(2, "m-2")));
        Assert.True(worker.TryAccept(Record(3, "m-3")));
        Assert.Equal(PartitionWorkerState.Paused, worker.State);

        // Release Resume: reconciler must keep/restore Pause because queue count (2 after m1 dequeued) > lowWater (1)!
        resumeGate.Set();
        await advanceTask.WaitAsync(SafetyTimeout);
        await m1Entered.Task.WaitAsync(SafetyTimeout);

        Assert.Contains(Tp0, consumer.CurrentlyPaused);
        Assert.Equal(PartitionWorkerState.Paused, worker.State);

        releaseM1.TrySetResult();
        await worker.WaitForInFlightAsync(SafetyTimeout);
        Assert.Equal(PartitionWorkerState.Idle, worker.State);
        Assert.DoesNotContain(Tp0, consumer.CurrentlyPaused);
        Assert.Equal([1L, 2L, 3L, 4L], consumer.StoredOffsets.Select(o => o.Offset.Value).ToArray());
    }

    [Fact]
    public async Task DlqPauseBlockedOnGate_WhileDlqClearsAndQueueDrains_PartitionNotLeftPaused()
    {
        var fakeTime = new FakeTimeProvider();
        var timerObserver = new TimerObservingTimeProvider(fakeTime);
        var consumer = new FakeKafkaConsumerPort();
        var producer = new FakeKafkaProducerPort();
        var attempt = 0;

        producer.ProduceHandler = (topic, msg, _) =>
        {
            if (Interlocked.Increment(ref attempt) == 1)
            {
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

        var pauseEntered = NewTcs();
        var pauseGate = new ManualResetEventSlim(false);
        var m0Entered = NewTcs();
        var releaseM0 = NewTcs();

        var worker = CreateWorker(
            consumer,
            producer,
            async (msg, ct) =>
            {
                if (msg.Envelope.MessageId == "m-0")
                {
                    m0Entered.TrySetResult();
                    await releaseM0.Task.WaitAsync(ct);
                    throw new InvalidOperationException("dlq");
                }
            },
            timeProvider: timerObserver,
            queueCapacity: 2,
            onPause: p =>
            {
                pauseEntered.TrySetResult();
                Assert.True(pauseGate.Wait(SafetyTimeout), "Timed out waiting for pauseGate.");
                consumer.Pause([p]);
            });

        worker.OnAssigned();
        Assert.True(worker.TryAccept(Record(0, "m-0")));
        await m0Entered.Task.WaitAsync(SafetyTimeout);

        // Queue m-1 (below highWater=2) and trigger highWater Pause via m-2 on background thread.
        Assert.True(worker.TryAccept(Record(1, "m-1")));
        var pauseAcceptTask = Task.Run(() => worker.TryAccept(Record(2, "m-2")));
        await pauseEntered.Task.WaitAsync(SafetyTimeout);

        // While Pause is still blocked on pauseGate, m-0 enters DLQ retry, clears DLQ, and worker drains m-1 and m-2.
        var backoffTimer = timerObserver.WaitForNextTimerAsync();
        releaseM0.TrySetResult();
        await backoffTimer;
        fakeTime.Advance(TimeSpan.FromSeconds(1));
        await worker.WaitForInFlightAsync(SafetyTimeout);
        Assert.Equal(PartitionWorkerState.Idle, worker.State);

        // Release Pause gate -> reconciler must converge to resumed (empty CurrentlyPaused).
        pauseGate.Set();
        Assert.True(await pauseAcceptTask.WaitAsync(SafetyTimeout));
        Assert.DoesNotContain(Tp0, consumer.CurrentlyPaused);
        Assert.Equal([1L, 2L, 3L], consumer.StoredOffsets.Select(o => o.Offset.Value).ToArray());
    }

    [Fact]
    public async Task CrashSeek_WhenPartitionNotPaused_IgnoresPreSeekRecordsAndDoesNotStorePastCrashOffset()
    {
        var ports = new FakeKafkaPortFactory();
        var m0Attempts = 0;
        var step2Entered = NewTcs();
        var m0CrashedOnce = NewTcs();
        var preSeek2Delivered = NewTcs();
        var allProcessed = NewTcs();
        var processed = new ConcurrentQueue<string>();

        var seekDelayPort = new PreSeekDeliveryFakePort(
            onConsumeAfterQueued: step =>
            {
                if (step == 2)
                {
                    step2Entered.TrySetResult();
                    // Wait until m0 has crashed and Seek(0) has been enqueued into _pollCommands,
                    // then return Record(2) BEFORE PollLoopEntry loops back to DrainPollCommands!
                    Assert.True(m0CrashedOnce.Task.Wait(SafetyTimeout), "Timed out waiting for m-0 crash seek enqueue.");
                    preSeek2Delivered.TrySetResult();
                }
            });

        ports.ConsumerFactory = (_, _, _, assigned, revoked, lost, committed) =>
        {
            seekDelayPort.BindCallbacks(assigned, revoked, lost, committed);
            return seekDelayPort;
        };

        await using var transport = new KafkaTransport().BootstrapServers("127.0.0.1:9092");
        transport.PortFactory = ports;
        transport.ConsumerGroupPrefix = "svc.";
        transport.PartitionQueueCapacity = 16; // Not paused!
        await transport.Start("kafka");

        var ep = new EndpointDefinition("orders", "kafka", [new MessageContractId("orders.created", 1)], null, 4, null);
        await transport.Provisioner.Provision(ep);

        var consumer = transport.CreateConsumer(ep, async (msg, ct) =>
        {
            if (msg.Envelope.MessageId == "m-0" && Interlocked.Increment(ref m0Attempts) == 1)
            {
                await step2Entered.Task.WaitAsync(ct);
                throw new SimulatedCrashException("crash-at-0");
            }

            processed.Enqueue(msg.Envelope.MessageId);
            if (processed.Count == 3)
            {
                allProcessed.TrySetResult();
            }
        });
        await consumer.Start();

        try
        {
            seekDelayPort.TriggerAssigned(Tp0);
            seekDelayPort.Enqueue(Record(0, "m-0"));
            seekDelayPort.Enqueue(Record(1, "m-1"));
            seekDelayPort.Enqueue(Record(2, "m-2"));

            // Ensure R1 is already queued and R2 has entered Consume before m0 crashes and runs SeekBackIfActive.
            await step2Entered.Task.WaitAsync(SafetyTimeout);
            var worker = GetPartitionWorker((KafkaTransportConsumer)consumer, Tp0);
            await worker.WaitForInFlightAsync(SafetyTimeout);
            var pollCountBeforeRelease = seekDelayPort.PollCount;
            m0CrashedOnce.TrySetResult();

            await preSeek2Delivered.Task.WaitAsync(SafetyTimeout);
            await seekDelayPort.WaitForSeekAndPollAsync(minSeekCount: 3, minPollCountExclusive: pollCountBeforeRelease, SafetyTimeout);

            // Broker re-delivers 0, 1, 2 after Seek(0) executes on poll thread.
            seekDelayPort.Enqueue(Record(0, "m-0"));
            seekDelayPort.Enqueue(Record(1, "m-1"));
            seekDelayPort.Enqueue(Record(2, "m-2"));

            await allProcessed.Task.WaitAsync(SafetyTimeout);
            await transport.Stop();

            Assert.Equal(["m-0", "m-1", "m-2"], processed.ToArray());
            Assert.Equal([1L, 2L, 3L], seekDelayPort.Inner.StoredOffsets.Select(o => o.Offset.Value).ToArray());
        }
        finally
        {
            m0CrashedOnce.TrySetResult();
        }
    }

    [Fact]
    public async Task WorkerLoopExit_DoesNotClearNewLoopInFlightTask()
    {
        var consumer = new FakeKafkaConsumerPort();
        var producer = new FakeKafkaProducerPort();

        var firstSeekEntered = NewTcs();
        var seekGate = new ManualResetEventSlim(false);
        var seekCount = 0;

        var firstResumeEntered = NewTcs();
        var resumeGate = new ManualResetEventSlim(false);
        var resumeCount = 0;

        var m0Entered = NewTcs();
        var releaseM0 = NewTcs();
        var m2Entered = NewTcs();
        var releaseM2 = NewTcs();

        var worker = CreateWorker(
            consumer,
            producer,
            async (msg, ct) =>
            {
                if (msg.Envelope.MessageId == "m-0")
                {
                    m0Entered.TrySetResult();
                    await releaseM0.Task.WaitAsync(ct);
                    throw new SimulatedCrashException("crash-0");
                }

                if (msg.Envelope.MessageId == "m-2")
                {
                    m2Entered.TrySetResult();
                    await releaseM2.Task.WaitAsync(ct);
                }
            },
            queueCapacity: 1,
            onSeek: tpo =>
            {
                consumer.Seek(tpo);
                if (Interlocked.Increment(ref seekCount) == 1)
                {
                    firstSeekEntered.TrySetResult();
                    Assert.True(seekGate.Wait(SafetyTimeout), "Timed out waiting for seekGate.");
                }
            },
            onResume: p =>
            {
                if (Interlocked.Increment(ref resumeCount) == 1)
                {
                    firstResumeEntered.TrySetResult();
                    Assert.True(resumeGate.Wait(SafetyTimeout), "Timed out waiting for resumeGate.");
                }

                consumer.Resume([p]);
            });

        worker.OnAssigned();

        // Start m-0 in loop 1.
        Assert.True(worker.TryAccept(Record(0, "m-0")));
        await m0Entered.Task.WaitAsync(SafetyTimeout);

        // Trigger crash on m-0 -> SeekBackIfActive enters Seek(0) and blocks on seekGate while _inFlightItem is still m-0.
        releaseM0.TrySetResult();
        await firstSeekEntered.Task.WaitAsync(SafetyTimeout);

        // Queue offset 0 (matching _nextExpectedOffset) with capacity=1 -> sets _pausedForQueue = true while loop 1 hasn't cleared _inFlightItem yet.
        Assert.True(worker.TryAccept(Record(0, "m-1")));

        // Release seekGate -> loop 1 clears _queue, sets _inFlightItem = null, _state = Idle, calls Resume -> blocks on resumeGate before finally!
        seekGate.Set();
        await firstResumeEntered.Task.WaitAsync(SafetyTimeout);

        // Start loop 2 with m-2 while loop 1 is blocked right before its finally block.
        Assert.True(worker.TryAccept(Record(0, "m-2")));
        await m2Entered.Task.WaitAsync(SafetyTimeout);

        // Release resumeGate so loop 1 enters finally. It must NOT clear loop 2's _inFlightTask!
        resumeGate.Set();
        await Task.Delay(50);

        var waitTask = worker.WaitForInFlightAsync(SafetyTimeout);
        Assert.False(waitTask.IsCompleted);

        releaseM2.TrySetResult();
        await waitTask.WaitAsync(SafetyTimeout);
    }

    [Fact]
    public async Task Rebalance_RevokeAndReassignWhilePaused_ResumesPartitionOnAssign()
    {
        var ports = new FakeKafkaPortFactory();
        await using var transport = new KafkaTransport().BootstrapServers("127.0.0.1:9092");
        transport.PortFactory = ports;
        transport.ConsumerGroupPrefix = "svc.";
        transport.PartitionQueueCapacity = 1;
        await transport.Start("kafka");

        var ep = new EndpointDefinition("orders", "kafka", [new MessageContractId("orders.created", 1)], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var m0Entered = NewTcs();
        var releaseM0 = NewTcs();
        var postAssignDone = NewTcs();

        var consumer = transport.CreateConsumer(ep, async (msg, ct) =>
        {
            if (msg.Envelope.MessageId == "m-0")
            {
                m0Entered.TrySetResult();
                await releaseM0.Task.WaitAsync(ct);
            }
            else if (msg.Envelope.MessageId == "m-after")
            {
                postAssignDone.TrySetResult();
            }
        });
        await consumer.Start();

        ports.DefaultConsumer.TriggerAssigned(Tp0);
        ports.DefaultConsumer.Enqueue(Record(0, "m-0"));
        await m0Entered.Task.WaitAsync(SafetyTimeout);

        ports.DefaultConsumer.Enqueue(Record(1, "m-1"));
        await ports.DefaultConsumer.WaitForPausedAsync(Tp0, SafetyTimeout);

        // Revoke while paused (e.g., cooperative-sticky revoke while handler completes or drains), leaving port paused if not resumed on assign.
        // Force port paused state before revoke completes so we test defensive Resume on assign even if worker cleared pause during drain.
        releaseM0.TrySetResult();
        ports.DefaultConsumer.TriggerRevoked(new TopicPartitionOffset(Tp0, 1));
        ports.DefaultConsumer.Pause([Tp0]);
        Assert.Contains(Tp0, ports.DefaultConsumer.CurrentlyPaused);

        // Re-assign: OnPartitionsAssigned must defensively Resume(Tp0) and reset _appliedPaused=false.
        ports.DefaultConsumer.TriggerAssigned(Tp0);
        Assert.DoesNotContain(Tp0, ports.DefaultConsumer.CurrentlyPaused);

        ports.DefaultConsumer.Enqueue(Record(2, "m-after"));
        await postAssignDone.Task.WaitAsync(SafetyTimeout);
        await transport.Stop();
    }

    [Fact]
    public async Task DlqBlocked_WithCapacityGreaterThanOne_StaysPausedOnClearUntilLowWater_ThenProcessesQueued()
    {
        var fakeTime = new FakeTimeProvider();
        var timerObserver = new TimerObservingTimeProvider(fakeTime);
        var consumer = new FakeKafkaConsumerPort();
        var producer = new FakeKafkaProducerPort();
        var dlqAllowed = 0;
        var blocked = NewTcs();

        producer.ProduceHandler = (topic, msg, _) =>
        {
            if (Volatile.Read(ref dlqAllowed) == 0)
            {
                return Task.FromException<DeliveryResult<byte[]?, byte[]>>(
                    new ProduceException<byte[]?, byte[]>(new Error(ErrorCode.TopicAuthorizationFailed, "acl"), new DeliveryResult<byte[]?, byte[]>()));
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
        var m1Entered = NewTcs();
        var releaseM1 = NewTcs();
        var m2Entered = NewTcs();
        var releaseM2 = NewTcs();
        var handled = new ConcurrentQueue<string>();

        var worker = new PartitionWorker(
            Tp0,
            "kafka",
            "orders",
            async (msg, ct) =>
            {
                handled.Enqueue(msg.Envelope.MessageId);
                if (msg.Envelope.MessageId == "m-0")
                {
                    m0Entered.TrySetResult();
                    await releaseM0.Task.WaitAsync(ct);
                    throw new InvalidOperationException("dlq");
                }

                if (msg.Envelope.MessageId == "m-1")
                {
                    m1Entered.TrySetResult();
                    await releaseM1.Task.WaitAsync(ct);
                }
                else if (msg.Envelope.MessageId == "m-2")
                {
                    m2Entered.TrySetResult();
                    await releaseM2.Task.WaitAsync(ct);
                }
            },
            () => producer,
            new FakeKafkaAdminPort(),
            new SemaphoreSlim(4, 4),
            createTopics: true,
            timerObserver,
            new CapturingLogger<KafkaTransport>(),
            p => consumer.Pause([p]),
            p => consumer.Resume([p]),
            tpo => consumer.Seek(tpo),
            (_, tpo) => consumer.StoreOffset(tpo),
            b => { if (b) blocked.TrySetResult(); },
            queueCapacity: 4); // highWater=4, lowWater=2

        worker.OnAssigned();
        Assert.True(worker.TryAccept(Record(0, "m-0")));
        await m0Entered.Task.WaitAsync(SafetyTimeout);

        // Fill queue to highWater = 4 (m-1..m-4), triggering queue pause.
        Assert.True(worker.TryAccept(Record(1, "m-1")));
        Assert.True(worker.TryAccept(Record(2, "m-2")));
        Assert.True(worker.TryAccept(Record(3, "m-3")));
        Assert.True(worker.TryAccept(Record(4, "m-4")));
        Assert.Contains(Tp0, consumer.CurrentlyPaused);

        // Fault m-0 into Blocked while queue is full.
        var backoffTimer = timerObserver.WaitForNextTimerAsync();
        releaseM0.TrySetResult();
        await blocked.Task.WaitAsync(SafetyTimeout);
        await backoffTimer;
        Assert.Equal(PartitionWorkerState.Blocked, worker.State);

        // Extra records arrive while Blocked: both m-5 and m-6 are rejected and seek back to smallest unaccepted offset (5).
        Assert.False(worker.TryAccept(Record(5, "m-5")));
        Assert.False(worker.TryAccept(Record(6, "m-6")));
        Assert.Equal([5L, 5L], consumer.SeekedOffsets.Select(s => s.Offset.Value).ToArray());

        // Unblock DLQ: m-0 dead-letters and stores offset 1; queue drops 4 -> 3 (> lowWater 2) so MUST stay paused!
        Volatile.Write(ref dlqAllowed, 1);
        fakeTime.Advance(TimeSpan.FromSeconds(1));
        await m1Entered.Task.WaitAsync(SafetyTimeout);

        Assert.Equal([1L], consumer.StoredOffsets.Select(o => o.Offset.Value).ToArray());
        Assert.Contains(Tp0, consumer.CurrentlyPaused);
        Assert.Empty(consumer.ResumedPartitions);
        Assert.Equal(PartitionWorkerState.Paused, worker.State);

        // Release m-1 -> m-2 dequeues, queue drops 3 -> 2 == lowWater -> Resumed!
        releaseM1.TrySetResult();
        await m2Entered.Task.WaitAsync(SafetyTimeout);
        Assert.DoesNotContain(Tp0, consumer.CurrentlyPaused);
        Assert.Single(consumer.ResumedPartitions);
        Assert.Equal(PartitionWorkerState.Processing, worker.State);

        releaseM2.TrySetResult();
        await worker.WaitForInFlightAsync(SafetyTimeout);

        // Re-deliver seeked records m-5 and m-6 after resume.
        Assert.True(worker.TryAccept(Record(5, "m-5")));
        Assert.True(worker.TryAccept(Record(6, "m-6")));
        await worker.WaitForInFlightAsync(SafetyTimeout);

        Assert.Equal(["m-0", "m-1", "m-2", "m-3", "m-4", "m-5", "m-6"], handled.ToArray());
        Assert.Equal([1L, 2L, 3L, 4L, 5L, 6L, 7L], consumer.StoredOffsets.Select(o => o.Offset.Value).ToArray());
    }

    [Fact]
    public async Task QueueOverflow_RecordsArrivingAfterPause_SeekedBackAndNotStoredPastOverflow()
    {
        var consumer = new FakeKafkaConsumerPort();
        var producer = new FakeKafkaProducerPort();
        var m0Entered = NewTcs();
        var releaseM0 = NewTcs();
        var handled = new ConcurrentQueue<string>();

        var worker = CreateWorker(
            consumer,
            producer,
            async (msg, ct) =>
            {
                handled.Enqueue(msg.Envelope.MessageId);
                if (msg.Envelope.MessageId == "m-0")
                {
                    m0Entered.TrySetResult();
                    await releaseM0.Task.WaitAsync(ct);
                }
            },
            queueCapacity: 2); // highWater=2, lowWater=1

        worker.OnAssigned();
        Assert.True(worker.TryAccept(Record(0, "m-0")));
        await m0Entered.Task.WaitAsync(SafetyTimeout);

        Assert.True(worker.TryAccept(Record(1, "m-1")));
        Assert.True(worker.TryAccept(Record(2, "m-2"))); // hits highWater -> Paused
        Assert.Contains(Tp0, consumer.CurrentlyPaused);

        // Overflow records 3 and 4 arrive after Pause: both are rejected and seek back to smallest unaccepted offset (3).
        Assert.False(worker.TryAccept(Record(3, "m-3")));
        Assert.False(worker.TryAccept(Record(4, "m-4")));
        Assert.Equal([3L, 3L], consumer.SeekedOffsets.Select(s => s.Offset.Value).ToArray());

        releaseM0.TrySetResult();
        await worker.WaitForInFlightAsync(SafetyTimeout);

        // Only offsets 1..3 stored; never stored past overflow offset 3.
        Assert.Equal([1L, 2L, 3L], consumer.StoredOffsets.Select(o => o.Offset.Value).ToArray());
        Assert.DoesNotContain(Tp0, consumer.CurrentlyPaused);

        // After resume, 3 and 4 arrive and process in order.
        Assert.True(worker.TryAccept(Record(3, "m-3")));
        Assert.True(worker.TryAccept(Record(4, "m-4")));
        await worker.WaitForInFlightAsync(SafetyTimeout);

        Assert.Equal(["m-0", "m-1", "m-2", "m-3", "m-4"], handled.ToArray());
        Assert.Equal([1L, 2L, 3L, 4L, 5L], consumer.StoredOffsets.Select(o => o.Offset.Value).ToArray());
    }

    [Fact]
    public void FakeKafkaConsumerPort_Seek_PurgesBufferedRecordsForSeekedPartitionOnly()
    {
        var tp1 = new TopicPartition("orders", 1);
        using var port = new FakeKafkaConsumerPort();
        Assert.True(port.PurgeBufferedOnSeek);

        port.Enqueue(Record(0, "p0-0"));
        port.Enqueue(new ConsumeResult<byte[]?, byte[]>
        {
            Topic = tp1.Topic,
            Partition = tp1.Partition,
            Offset = new Offset(0),
            Message = Record(0, "p1-0").Message,
        });
        port.Enqueue(Record(1, "p0-1"));

        port.Seek(new TopicPartitionOffset(Tp0, 0));

        var remaining = port.Consume(TimeSpan.Zero);
        Assert.NotNull(remaining);
        Assert.Equal(tp1, remaining.TopicPartition);
        Assert.Null(port.Consume(TimeSpan.Zero));

        port.PurgeBufferedOnSeek = false;
        port.Enqueue(Record(2, "p0-2"));
        port.Seek(new TopicPartitionOffset(Tp0, 2));
        var kept = port.Consume(TimeSpan.Zero);
        Assert.NotNull(kept);
        Assert.Equal(2L, kept.Offset.Value);
    }

    private static PartitionWorker GetPartitionWorker(KafkaTransportConsumer consumer, TopicPartition tp)
    {
        var field = typeof(KafkaTransportConsumer).GetField("_workers", BindingFlags.Instance | BindingFlags.NonPublic)!;
        var workers = Assert.IsType<ConcurrentDictionary<TopicPartition, PartitionWorker>>(field.GetValue(consumer));
        return workers[tp];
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

            await Task.Yield();
        }
    }

    private sealed class PreSeekDeliveryFakePort(Action<int> onConsumeAfterQueued) : IKafkaConsumerPort
    {
        private readonly FakeKafkaConsumerPort _inner = new();
        private int _consumeCount;
        private int _seekCount;
        private long _pollCount;

        public FakeKafkaConsumerPort Inner => _inner;
        public long PollCount => Volatile.Read(ref _pollCount);

        public void BindCallbacks(
            Action<List<TopicPartition>>? assignedHandler,
            Action<List<TopicPartitionOffset>>? revokedHandler,
            Action<List<TopicPartitionOffset>>? lostHandler,
            Action<CommittedOffsets>? committedHandler) =>
            _inner.BindCallbacks(assignedHandler, revokedHandler, lostHandler, committedHandler);

        public IReadOnlyList<TopicPartition> Assignment => _inner.Assignment;
        public void TriggerAssigned(params TopicPartition[] partitions) => _inner.TriggerAssigned(partitions);
        public void Enqueue(ConsumeResult<byte[]?, byte[]> result) => _inner.Enqueue(result);

        public Task WaitForSeekAndPollAsync(int minSeekCount, long minPollCountExclusive, TimeSpan timeout) =>
            WaitUntilAsync(
                () => Volatile.Read(ref _seekCount) >= minSeekCount && Volatile.Read(ref _pollCount) > minPollCountExclusive,
                timeout);

        public void Subscribe(IEnumerable<string> topics) => _inner.Subscribe(topics);
        public void Assign(IEnumerable<TopicPartitionOffset> partitions) => _inner.Assign(partitions);
        public void Assign(IEnumerable<TopicPartition> partitions) => _inner.Assign(partitions);
        public ConsumeResult<byte[]?, byte[]>? Consume(CancellationToken cancellationToken) => _inner.Consume(cancellationToken);

        public ConsumeResult<byte[]?, byte[]>? Consume(TimeSpan timeout)
        {
            Interlocked.Increment(ref _pollCount);
            var res = _inner.Consume(timeout);
            if (res is not null)
            {
                var step = Interlocked.Increment(ref _consumeCount) - 1;
                onConsumeAfterQueued(step);
            }

            return res;
        }

        public void StoreOffset(TopicPartitionOffset offset) => _inner.StoreOffset(offset);
        public List<TopicPartitionOffset> Commit() => _inner.Commit();
        public void Commit(IEnumerable<TopicPartitionOffset> offsets) => _inner.Commit(offsets);
        public void Pause(IEnumerable<TopicPartition> partitions) => _inner.Pause(partitions);
        public void Resume(IEnumerable<TopicPartition> partitions) => _inner.Resume(partitions);

        public void Seek(TopicPartitionOffset tpo)
        {
            _inner.Seek(tpo);
            Interlocked.Increment(ref _seekCount);
        }

        public WatermarkOffsets QueryWatermarkOffsets(TopicPartition topicPartition, TimeSpan timeout) =>
            _inner.QueryWatermarkOffsets(topicPartition, timeout);
        public void Close() => _inner.Close();
        public void Dispose() => _inner.Dispose();
    }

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
