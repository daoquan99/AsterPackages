using System.Collections.Concurrent;
using Aster.Messaging;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.Kafka;
using Confluent.Kafka;
using Microsoft.Extensions.Time.Testing;

namespace Aster.Messaging.Transport.Kafka.Tests;

/// <summary>
/// Reproduces N2 ("seek-once" flags and non-synchronous Pause under single-flight reconcile causing skipped offsets)
/// and verifies fix3 absolute offset safety invariants:
/// (1) Delayed Pause / active ReconcilePause single-flight + redelivered records re-seek to smallest unaccepted target on every rejection,
/// (2) Repeated Seek failures never allow storing offsets past _rewindTarget and recover cleanly once Seek succeeds,
/// (3) 1,000-iteration fixed-seed randomized interleaving stress test guarantees contiguous StoredOffsets and zero stuck partitions.
/// </summary>
public sealed class PartitionWorkerSeekFix3Tests
{
    private static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(10);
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

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task PauseDelayed_ReconcileInFlight_ConsumeRedeliversSeekedRecord_Overflow_ReSeeksEveryRejectedRecordAndStoresContiguousOffsets(int capacity)
    {
        const int total = 10;
        var ports = new FakeKafkaPortFactory();
        var cursorPort = new CursorSimulationConsumerPort(total);
        ports.ConsumerFactory = (_, _, _, assigned, revoked, lost, committed) =>
        {
            cursorPort.BindCallbacks(assigned, revoked, lost, committed);
            return cursorPort;
        };

        await using var transport = new KafkaTransport().BootstrapServers("127.0.0.1:9092");
        transport.PortFactory = ports;
        transport.ConsumerGroupPrefix = "svc.";
        transport.PartitionQueueCapacity = capacity;
        await transport.Start("kafka");

        var ep = new EndpointDefinition("orders", "kafka", [new MessageContractId("orders.created", 1)], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var m0Entered = NewTcs();
        var releaseM0 = NewTcs();
        var resumeEntered = NewTcs();
        var releaseResume = new ManualResetEventSlim(false);
        var resumeHoldArmed = 0;
        var allDone = NewTcs();
        var processedOffsets = new ConcurrentQueue<long>();
        string? resumeCallbackFailure = null;
        KafkaTransportConsumer? kafkaConsumer = null;

        // First cycle fills capacity so Pause runs, then draining triggers Resume which holds single-flight on releaseResume.
        cursorPort.OnAfterResume = () =>
        {
            if (Interlocked.CompareExchange(ref resumeHoldArmed, 0, 1) == 1)
            {
                if (kafkaConsumer is not null && Environment.CurrentManagedThreadId == kafkaConsumer.PollThreadIdForTest)
                {
                    var msg = $"OnAfterResume unexpectedly ran on the poll thread ({Environment.CurrentManagedThreadId}), which would deadlock the poll loop.";
                    Volatile.Write(ref resumeCallbackFailure, msg);
                    resumeEntered.TrySetException(new InvalidOperationException(msg));
                    return;
                }

                resumeEntered.TrySetResult();
                if (!releaseResume.Wait(SafetyTimeout))
                {
                    var msg = "Timed out waiting for releaseResume inside OnAfterResume.";
                    Volatile.Write(ref resumeCallbackFailure, msg);
                    Assert.Fail(msg);
                }
            }
        };

        var consumer = transport.CreateConsumer(ep, async (msg, ct) =>
        {
            var offset = long.Parse(msg.Envelope.MessageId.AsSpan(2), System.Globalization.CultureInfo.InvariantCulture);
            if (offset == 0)
            {
                m0Entered.TrySetResult();
                await releaseM0.Task.WaitAsync(ct);
            }

            processedOffsets.Enqueue(offset);
            if (offset == total - 1)
            {
                allDone.TrySetResult();
            }
        });
        kafkaConsumer = (KafkaTransportConsumer)consumer;

        await consumer.Start();
        cursorPort.TriggerAssigned(Tp0);

        try
        {
            // Phase 1: hold m-0 so queue reaches capacity (triggers high-water Pause).
            cursorPort.ProduceUpTo(capacity + 1);
            await m0Entered.Task.WaitAsync(SafetyTimeout);
            await cursorPort.WaitForPausedCountAsync(1, SafetyTimeout);

            // Wait for at least one Consume poll after Pause so ExecutePollThreadPause's finally has completely exited
            // before releasing m-0; otherwise ReconcilePause could run Resume on the poll thread and deadlock it.
            var consumeCallsAtPause = cursorPort.ConsumeCallCount;
            await cursorPort.WaitForConsumeCallCountAsync(consumeCallsAtPause + 1, SafetyTimeout);

            // Arm Resume gate, then drain m-0 -> m-1 dequeues into in-flight (queue drops to lowWater) and worker holds ReconcilePause inside Resume!
            Volatile.Write(ref resumeHoldArmed, 1);
            releaseM0.TrySetResult();
            await resumeEntered.Task.WaitAsync(SafetyTimeout);

            // While worker holds ReconcilePause single-flight AND m-1 is in-flight (remaining queue = capacity - 1):
            // Simulate Pause delay so Consume keeps delivering after overflow (delivering k twice / k+1).
            cursorPort.DelayPauseForPolls(3);
            var seeksObservedDuringOverflow = 0;
            cursorPort.OnSeek = _ => Interlocked.Increment(ref seeksObservedDuringOverflow);

            // Record (capacity + 1) refills queue to capacity; record k = capacity + 2 overflows!
            var expectedOverflowOffset = (long)(capacity + 2);
            cursorPort.ProduceUpTo((int)expectedOverflowOffset + 4);

            // Wait until at least 2 overflow records have been consumed and rejected/seeked while ReconcilePause is busy.
            await WaitUntilAsync(() => Volatile.Read(ref seeksObservedDuringOverflow) >= 2 || cursorPort.Cursor > expectedOverflowOffset + 1, SafetyTimeout);

            // Release Resume -> worker converges Pause/Resume, drains queued items, and processes from k cleanly without skipping k!
            releaseResume.Set();
            Assert.Null(Volatile.Read(ref resumeCallbackFailure));

            Assert.True(
                seeksObservedDuringOverflow >= 2,
                $"Expected every rejected overflow record to re-seek to {expectedOverflowOffset}, but only saw {seeksObservedDuringOverflow} seek(s).");

            cursorPort.ProduceUpTo(total);
            await allDone.Task.WaitAsync(SafetyTimeout);
            await transport.Stop();

            Assert.Null(Volatile.Read(ref resumeCallbackFailure));
            Assert.All(cursorPort.SeekedOffsets, s => Assert.Equal(expectedOverflowOffset, s.Offset.Value));
            Assert.Equal(Enumerable.Range(1, total).Select(i => (long)i).ToArray(), cursorPort.StoredOffsets.Select(o => o.Offset.Value).ToArray());
            Assert.Equal(Enumerable.Range(0, total).Select(i => (long)i).ToArray(), processedOffsets.ToArray());
        }
        finally
        {
            releaseM0.TrySetResult();
            releaseResume.Set();
        }
    }

    [Theory]
    [InlineData(1)]
    [InlineData(2)]
    public async Task PauseDelayed_ReconcileInFlight_ConsumeRedeliversSeekedRecord_Blocked_ReSeeksEveryRejectedRecordAndStoresContiguousOffsets(int capacity)
    {
        const int total = 6;
        var fakeTime = new FakeTimeProvider();
        var timerObserver = new TimerObservingTimeProvider(fakeTime);
        var ports = new FakeKafkaPortFactory();
        var cursorPort = new CursorSimulationConsumerPort(total);
        ports.ConsumerFactory = (_, _, _, assigned, revoked, lost, committed) =>
        {
            cursorPort.BindCallbacks(assigned, revoked, lost, committed);
            return cursorPort;
        };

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

        await using var transport = new KafkaTransport().BootstrapServers("127.0.0.1:9092");
        transport.PortFactory = ports;
        transport.TimeProvider = timerObserver;
        transport.ConsumerGroupPrefix = "svc.";
        transport.PartitionQueueCapacity = capacity;
        await transport.Start("kafka");

        var ep = new EndpointDefinition("orders", "kafka", [new MessageContractId("orders.created", 1)], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var processedOffsets = new ConcurrentQueue<long>();
        var allDone = NewTcs();

        var consumer = transport.CreateConsumer(ep, (msg, _) =>
        {
            var offset = long.Parse(msg.Envelope.MessageId.AsSpan(2), System.Globalization.CultureInfo.InvariantCulture);
            if (offset == 0 && Volatile.Read(ref dlqAllowed) == 0)
            {
                throw new InvalidOperationException("trigger dlq");
            }

            processedOffsets.Enqueue(offset);
            if (offset == total - 1)
            {
                allDone.TrySetResult();
            }

            return Task.CompletedTask;
        });

        await consumer.Start();
        var kafkaConsumer = (KafkaTransportConsumer)consumer;

        // First Pause (from EnterDlqBlocked on worker thread) holds ReconcilePause single-flight without pausing the cursor yet!
        var pauseEntered = NewTcs();
        var releaseFirstPause = new ManualResetEventSlim(false);
        var pauseCallCount = 0;
        string? pauseCallbackFailure = null;
        cursorPort.OnPause = () =>
        {
            if (Interlocked.Increment(ref pauseCallCount) == 1)
            {
                if (Environment.CurrentManagedThreadId == kafkaConsumer.PollThreadIdForTest)
                {
                    var msg = $"OnPause(1) unexpectedly ran on the poll thread ({Environment.CurrentManagedThreadId}), which would deadlock the poll loop.";
                    Volatile.Write(ref pauseCallbackFailure, msg);
                    pauseEntered.TrySetException(new InvalidOperationException(msg));
                    return;
                }

                pauseEntered.TrySetResult();
                if (!releaseFirstPause.Wait(SafetyTimeout))
                {
                    var msg = "Timed out waiting for releaseFirstPause inside OnPause.";
                    Volatile.Write(ref pauseCallbackFailure, msg);
                    Assert.Fail(msg);
                }
            }
        };

        cursorPort.TriggerAssigned(Tp0);

        // Deliver only m-0 first -> faults DLQ -> enters Blocked -> worker holds ReconcilePause inside OnPause (before cursor is paused!).
        var backoffTimer = timerObserver.WaitForTimerAsync(TimeSpan.FromSeconds(1));
        cursorPort.ProduceUpTo(1);
        await pauseEntered.Task.WaitAsync(SafetyTimeout);

        try
        {
            // Now delay native pause on poll thread for 2 polls while worker is STILL holding ReconcilePause single-flight.
            cursorPort.DelayPauseForPolls(2);
            var seeksObserved = 0;
            cursorPort.OnSeek = _ => Interlocked.Increment(ref seeksObserved);

            // Deliver offset 1..4 while Blocked and Pause is delayed -> 1 must be seeked multiple times, never skipped!
            cursorPort.ProduceUpTo(5);
            await WaitUntilAsync(() => Volatile.Read(ref seeksObserved) >= 2 || cursorPort.Cursor > 2, SafetyTimeout);

            // Release first Pause, wait for backoff timer, then unblock DLQ.
            releaseFirstPause.Set();
            Assert.Null(Volatile.Read(ref pauseCallbackFailure));
            await backoffTimer;
            await WaitUntilAsync(() => kafkaConsumer.HasBlockedPartitions, SafetyTimeout);

            Assert.True(seeksObserved >= 2, $"Expected at least 2 Seek(1) calls while Blocked, saw {seeksObserved}.");

            Volatile.Write(ref dlqAllowed, 1);
            fakeTime.Advance(TimeSpan.FromSeconds(1));
            cursorPort.ProduceUpTo(total);

            await allDone.Task.WaitAsync(SafetyTimeout);
            await transport.Stop();

            Assert.Null(Volatile.Read(ref pauseCallbackFailure));
            Assert.All(cursorPort.SeekedOffsets, s => Assert.Equal(1L, s.Offset.Value));
            Assert.Equal(Enumerable.Range(1, total).Select(i => (long)i).ToArray(), cursorPort.StoredOffsets.Select(o => o.Offset.Value).ToArray());
            Assert.Equal(Enumerable.Range(1, total - 1).Select(i => (long)i).ToArray(), processedOffsets.ToArray());
        }
        finally
        {
            releaseFirstPause.Set();
        }
    }

    [Fact]
    public async Task SeekThrowsRepeatedly_InOverflowAndBlockedAndCrash_NeverStoresPastTarget_ThenRecoversWhenSeekSucceeds()
    {
        // Part A: Overflow + repeated Seek failures (first 3 seeks throw, 4th succeeds).
        {
            var logger = new CapturingLogger<KafkaTransport>();
            var ports = new FakeKafkaPortFactory();
            var cursorPort = new CursorSimulationConsumerPort(totalMessages: 6)
            {
                SeekFailuresRemaining = 3,
                SeekExceptionFactory = () => new KafkaException(new Error(ErrorCode.Local_State, "secret-overflow-seek")),
            };
            ports.ConsumerFactory = (_, _, _, assigned, revoked, lost, committed) =>
            {
                cursorPort.BindCallbacks(assigned, revoked, lost, committed);
                return cursorPort;
            };

            await using var transport = new KafkaTransport(logger).BootstrapServers("127.0.0.1:9092");
            transport.PortFactory = ports;
            transport.ConsumerGroupPrefix = "svc.";
            transport.PartitionQueueCapacity = 1;
            await transport.Start("kafka");

            var ep = new EndpointDefinition("orders", "kafka", [new MessageContractId("orders.created", 1)], null, 1, null);
            await transport.Provisioner.Provision(ep);

            var m0Entered = NewTcs();
            var releaseM0 = NewTcs();
            var done = NewTcs();
            var processed = new ConcurrentQueue<long>();

            var consumer = transport.CreateConsumer(ep, async (msg, ct) =>
            {
                var offset = long.Parse(msg.Envelope.MessageId.AsSpan(2), System.Globalization.CultureInfo.InvariantCulture);
                if (offset == 0)
                {
                    m0Entered.TrySetResult();
                    await releaseM0.Task.WaitAsync(ct);
                }

                processed.Enqueue(offset);
                if (offset == 5)
                {
                    done.TrySetResult();
                }
            });
            await consumer.Start();
            cursorPort.TriggerAssigned(Tp0);

            cursorPort.ProduceUpTo(2);
            await m0Entered.Task.WaitAsync(SafetyTimeout);
            await cursorPort.WaitForPausedCountAsync(1, SafetyTimeout);

            // Delay pause so Consume delivers 2, 3, 4, 5 while Seek(2) throws 3 times, then succeeds on 4th.
            cursorPort.DelayPauseForPolls(5);
            cursorPort.ProduceUpTo(6);

            await WaitUntilAsync(() => cursorPort.SeekAttempts >= 4, SafetyTimeout);
            Assert.Empty(cursorPort.StoredOffsets);

            releaseM0.TrySetResult();
            await done.Task.WaitAsync(SafetyTimeout);
            await transport.Stop();

            Assert.Equal([1L, 2L, 3L, 4L, 5L, 6L], cursorPort.StoredOffsets.Select(o => o.Offset.Value).ToArray());
            Assert.Equal([0L, 1L, 2L, 3L, 4L, 5L], processed.ToArray());
            Assert.Contains(
                logger.Entries,
                e => e.EventId.Id == 2403
                    && e.Message.Contains("Local_State", StringComparison.Ordinal)
                    && !e.Message.Contains("secret-overflow-seek", StringComparison.Ordinal));
        }

        // Part B: Crash (SeekBackIfActive) + repeated Seek failures (first 2 seeks throw, 3rd succeeds).
        {
            var logger = new CapturingLogger<KafkaTransport>();
            var ports = new FakeKafkaPortFactory();
            var cursorPort = new CursorSimulationConsumerPort(totalMessages: 5)
            {
                SeekFailuresRemaining = 2,
                SeekExceptionFactory = () => new KafkaException(new Error(ErrorCode.Local_State, "secret-crash-seek")),
            };
            ports.ConsumerFactory = (_, _, _, assigned, revoked, lost, committed) =>
            {
                cursorPort.BindCallbacks(assigned, revoked, lost, committed);
                return cursorPort;
            };

            await using var transport = new KafkaTransport(logger).BootstrapServers("127.0.0.1:9092");
            transport.PortFactory = ports;
            transport.ConsumerGroupPrefix = "svc.";
            await transport.Start("kafka");

            var ep = new EndpointDefinition("orders", "kafka", [new MessageContractId("orders.created", 1)], null, 1, null);
            await transport.Provisioner.Provision(ep);

            var crashAttempts = 0;
            var done = NewTcs();
            var processed = new ConcurrentQueue<long>();

            var consumer = transport.CreateConsumer(ep, (msg, _) =>
            {
                var offset = long.Parse(msg.Envelope.MessageId.AsSpan(2), System.Globalization.CultureInfo.InvariantCulture);
                if (offset == 1 && Interlocked.Increment(ref crashAttempts) == 1)
                {
                    throw new SimulatedCrashException("crash-1");
                }

                processed.Enqueue(offset);
                if (offset == 4)
                {
                    done.TrySetResult();
                }

                return Task.CompletedTask;
            });
            await consumer.Start();
            cursorPort.TriggerAssigned(Tp0);

            cursorPort.ProduceUpTo(2);
            await WaitUntilAsync(() => cursorPort.SeekAttempts >= 1, SafetyTimeout);

            // Feed records 2, 3, 4 while Seek(1) fails twice -> MUST NOT store past 1!
            cursorPort.ProduceUpTo(5);
            await WaitUntilAsync(() => cursorPort.SeekAttempts >= 3, SafetyTimeout);

            await done.Task.WaitAsync(SafetyTimeout);
            await transport.Stop();

            Assert.Equal([1L, 2L, 3L, 4L, 5L], cursorPort.StoredOffsets.Select(o => o.Offset.Value).ToArray());
            Assert.Equal([0L, 1L, 2L, 3L, 4L], processed.ToArray());
            Assert.Contains(
                logger.Entries,
                e => e.EventId.Id == 2403
                    && e.Message.Contains("Local_State", StringComparison.Ordinal)
                    && !e.Message.Contains("secret-crash-seek", StringComparison.Ordinal));
        }

        // Part C: Blocked branch + Seek fails initially even after DLQ clears -> rejects > target until Seek succeeds.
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

            var cursorPort = new CursorSimulationConsumerPort(totalMessages: 4)
            {
                SeekFailuresRemaining = 2,
                SeekExceptionFactory = () => new KafkaException(new Error(ErrorCode.Local_State, "secret-blocked-seek")),
            };
            ports.ConsumerFactory = (_, _, _, assigned, revoked, lost, committed) =>
            {
                cursorPort.BindCallbacks(assigned, revoked, lost, committed);
                return cursorPort;
            };

            var processed = new ConcurrentQueue<long>();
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
                var offset = long.Parse(msg.Envelope.MessageId.AsSpan(2), System.Globalization.CultureInfo.InvariantCulture);
                if (offset == 0 && Volatile.Read(ref dlqAllowed) == 0)
                {
                    throw new InvalidOperationException("dlq");
                }

                processed.Enqueue(offset);
                if (offset == 3)
                {
                    done.TrySetResult();
                }

                return Task.CompletedTask;
            });
            await consumer.Start();
            var kafkaConsumer = (KafkaTransportConsumer)consumer;

            cursorPort.TriggerAssigned(Tp0);
            var backoff = timerObserver.WaitForTimerAsync(TimeSpan.FromSeconds(1));
            cursorPort.ProduceUpTo(1);
            await WaitUntilAsync(() => kafkaConsumer.HasBlockedPartitions, SafetyTimeout);
            await backoff;

            // Offset 1 arrives while Blocked -> Seek(1) fails (attempt 1), leaving cursor at 2!
            cursorPort.DelayPauseForPolls(1);
            cursorPort.ProduceUpTo(2);
            await WaitUntilAsync(() => cursorPort.SeekAttempts >= 1, SafetyTimeout);

            // Unblock DLQ -> Resume -> offset 2 arrives BEFORE Seek(1) succeeded -> MUST be rejected and retry Seek(1) (succeeds on attempt 3)!
            Volatile.Write(ref dlqAllowed, 1);
            fakeTime.Advance(TimeSpan.FromSeconds(1));
            cursorPort.ProduceUpTo(4);

            await done.Task.WaitAsync(SafetyTimeout);
            await transport.Stop();

            Assert.Equal([1L, 2L, 3L, 4L], cursorPort.StoredOffsets.Select(o => o.Offset.Value).ToArray());
            Assert.Equal([1L, 2L, 3L], processed.ToArray());
        }
    }

    [Fact]
    public async Task RandomizedInterleavingStress_1000Iterations_ContiguousStoredOffsets_AllProcessed_NeverStuck()
    {
        var rng = new Random(20261202);
        const int iterations = 1000;

        for (var iter = 0; iter < iterations; iter++)
        {
            var capacity = rng.Next(1, 5); // 1..4
            var totalMessages = rng.Next(6, 13);
            var crashOffset = rng.Next(0, totalMessages);
            var dlqOffset = rng.Next(0, totalMessages);
            if (dlqOffset == crashOffset)
            {
                dlqOffset = (dlqOffset + 1) % totalMessages;
            }

            var crashedOnce = 0;
            var dlqTriggered = 0;
            var dlqAllowed = 0;
            var fakeTime = new FakeTimeProvider();
            var producer = new FakeKafkaProducerPort();
            producer.ProduceHandler = (topic, msg, _) =>
            {
                if (Volatile.Read(ref dlqAllowed) == 0)
                {
                    return Task.FromException<DeliveryResult<byte[]?, byte[]>>(
                        new ProduceException<byte[]?, byte[]>(
                            new Error(ErrorCode.TopicAuthorizationFailed, "acl"),
                            new DeliveryResult<byte[]?, byte[]>()));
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

            var storedOffsets = new ConcurrentQueue<long>();
            var storedDistinct = new ConcurrentDictionary<long, byte>();
            var traceEvents = new ConcurrentQueue<string>();
            var processedSet = new ConcurrentDictionary<long, int>();
            var gate = new object();
            long cursor = 0;
            var paused = false;
            var delayedPauses = 0;
            var pendingSeekFailures = rng.Next(0, 3);
            var blocked = 0;
            var logger = new CapturingLogger<KafkaTransport>();
            var seedForIter = rng.Next();
            var handlerRng = new Random(seedForIter);
            var pollRng = new Random(seedForIter ^ 0x5A5A);

            PartitionWorker? worker = null;
            var useQueuedSeekCompletion = (iter % 2) == 0;
            var pollThreadId = -1;
            var pendingPollSeeks = new ConcurrentQueue<Action>();

            void ApplyPause(TopicPartition _)
            {
                bool shouldYield;
                lock (gate)
                {
                    shouldYield = pollRng.Next(3) == 0;
                }

                if (shouldYield)
                {
                    Thread.Yield();
                }

                lock (gate)
                {
                    paused = true;
                    if (pollRng.Next(3) == 0)
                    {
                        delayedPauses = pollRng.Next(1, 3);
                    }
                }
            }

            void ApplyResume(TopicPartition _)
            {
                bool shouldYield;
                lock (gate)
                {
                    shouldYield = pollRng.Next(3) == 0;
                }

                if (shouldYield)
                {
                    Thread.Yield();
                }

                lock (gate)
                {
                    paused = false;
                    delayedPauses = 0;
                }
            }

            bool TryRunSeek(TopicPartitionOffset tpo)
            {
                lock (gate)
                {
                    if (pendingSeekFailures > 0 && cursor < totalMessages && pollRng.Next(2) == 0)
                    {
                        pendingSeekFailures--;
                        traceEvents.Enqueue($"SeekFail({tpo.Offset.Value})");
                        throw new KafkaException(new Error(ErrorCode.Local_State, "transient-seek-error"));
                    }

                    traceEvents.Enqueue($"SeekOk({tpo.Offset.Value},old={cursor})");
                    cursor = tpo.Offset.Value;
                }

                return true;
            }

            Action<TopicPartitionOffset, Action<bool>?>? seekWithCompletion = useQueuedSeekCompletion
                ? (tpo, onExecuted) =>
                {
                    if (Environment.CurrentManagedThreadId == Volatile.Read(ref pollThreadId))
                    {
                        var ok = false;
                        try
                        {
                            ok = TryRunSeek(tpo);
                        }
                        catch (Exception ex) when (ex is not OperationCanceledException)
                        {
                            _ = ex;
                        }
                        finally
                        {
                            onExecuted?.Invoke(ok);
                        }

                        return;
                    }

                    pendingPollSeeks.Enqueue(() =>
                    {
                        var ok = false;
                        try
                        {
                            ok = TryRunSeek(tpo);
                        }
                        catch (Exception ex) when (ex is not OperationCanceledException)
                        {
                            _ = ex;
                        }
                        finally
                        {
                            onExecuted?.Invoke(ok);
                        }
                    });
                }
                : null;

            worker = new PartitionWorker(
                Tp0,
                "kafka",
                "orders",
                async (msg, ct) =>
                {
                    var offset = long.Parse(msg.Envelope.MessageId.AsSpan(2), System.Globalization.CultureInfo.InvariantCulture);
                    if (handlerRng.Next(3) == 0)
                    {
                        await Task.Yield();
                    }

                    if (offset == crashOffset && Interlocked.CompareExchange(ref crashedOnce, 1, 0) == 0)
                    {
                        traceEvents.Enqueue($"Crash({offset})");
                        throw new SimulatedCrashException("crash");
                    }

                    if (offset == dlqOffset && Interlocked.CompareExchange(ref dlqTriggered, 1, 0) == 0)
                    {
                        traceEvents.Enqueue($"Dlq({offset})");
                        throw new InvalidOperationException("dlq");
                    }

                    traceEvents.Enqueue($"Handle({offset})");
                    processedSet.AddOrUpdate(offset, 1, static (_, c) => c + 1);
                    _ = ct;
                },
                () => producer,
                new FakeKafkaAdminPort(),
                new SemaphoreSlim(4, 4),
                createTopics: true,
                fakeTime,
                logger,
                ApplyPause,
                ApplyResume,
                tpo => _ = TryRunSeek(tpo),
                (_, tpo) =>
                {
                    traceEvents.Enqueue($"Store({tpo.Offset.Value})");
                    storedOffsets.Enqueue(tpo.Offset.Value);
                    storedDistinct.TryAdd(tpo.Offset.Value, 0);
                },
                b => Volatile.Write(ref blocked, b ? 1 : 0),
                queueCapacity: capacity,
                seekWithCompletion: seekWithCompletion);

            worker.OnAssigned();

            using var stopCts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            var pollTask = Task.Factory.StartNew(() =>
            {
                Volatile.Write(ref pollThreadId, Environment.CurrentManagedThreadId);
                while (!stopCts.IsCancellationRequested)
                {
                    while (pendingPollSeeks.TryDequeue(out var cmd))
                    {
                        cmd();
                    }

                    if (Volatile.Read(ref blocked) == 1)
                    {
                        Volatile.Write(ref dlqAllowed, 1);
                        fakeTime.Advance(TimeSpan.FromSeconds(1));
                    }

                    ConsumeResult<byte[]?, byte[]>? next = null;
                    lock (gate)
                    {
                        if (cursor < totalMessages)
                        {
                            if (!paused)
                            {
                                next = Record(cursor, $"m-{cursor}");
                                cursor++;
                            }
                            else if (delayedPauses > 0)
                            {
                                delayedPauses--;
                                next = Record(cursor, $"m-{cursor}");
                                cursor++;
                            }
                        }
                    }

                    if (next is not null)
                    {
                        var acc = worker.TryAccept(next);
                        traceEvents.Enqueue($"TryAccept({next.Offset.Value})={acc}");
                        bool shouldYield;
                        lock (gate)
                        {
                            shouldYield = pollRng.Next(3) == 0;
                        }

                        if (shouldYield)
                        {
                            Thread.Yield();
                        }
                    }
                    else
                    {
                        if (storedDistinct.Count >= totalMessages && worker.State == PartitionWorkerState.Idle && pendingPollSeeks.IsEmpty)
                        {
                            break;
                        }

                        Thread.Yield();
                    }
                }
            }, stopCts.Token, TaskCreationOptions.LongRunning, TaskScheduler.Default);

            await pollTask.WaitAsync(SafetyTimeout);
            await worker.WaitForInFlightAsync(SafetyTimeout);
            // An earlier worker loop may release _gate after setting _state = Idle just before a new task overwrites
            // _inFlightTask, leaving its trailing ReconcilePause/ApplyResume still unwinding on loaded CI.
            // Wait boundedly for paused to settle while still failing loudly with trace details if stuck past SafetyTimeout.
            try
            {
                await WaitUntilAsync(
                    () =>
                    {
                        lock (gate)
                        {
                            return !paused;
                        }
                    },
                    SafetyTimeout);
            }
            catch (TimeoutException)
            {
                // Fall through so Assert.False reports the exact iteration and trace details.
            }

            worker.Dispose();

            var stored = storedOffsets.ToArray();
            var context = $"Iteration {iter} (cap={capacity}, seed={seedForIter}, crash={crashOffset}, dlq={dlqOffset}, queuedSeek={useQueuedSeekCompletion})";
            if (useQueuedSeekCompletion)
            {
                Assert.True(
                    stored.SequenceEqual(Enumerable.Range(1, totalMessages).Select(i => (long)i)),
                    $"{context} stored non-contiguous offsets: [{string.Join(", ", stored)}]. Trace: {string.Join(" | ", traceEvents)}");
            }
            else
            {
                // Legacy worker-thread seek (seekWithCompletion == null; production KafkaTransportConsumer always uses queued seek):
                // a stale record at _rewindTarget held by the poll thread can be accepted once more after the worker-thread
                // seek completes, causing a benign consecutive at-least-once duplicate (e.g. [1, 1, 2, ...] or [..., 5, 5, 6]).
                if (FindLegacyStoredOffsetsViolation(stored, totalMessages) is { } violation)
                {
                    Assert.Fail(
                        $"{context} violated legacy stored-offset invariant ({violation}): [{string.Join(", ", stored)}]. Trace: {string.Join(" | ", traceEvents)}");
                }
            }

            for (long i = 0; i < totalMessages; i++)
            {
                if (i != dlqOffset)
                {
                    Assert.True(
                        processedSet.ContainsKey(i),
                        $"{context}: offset {i} was never processed. Trace: {string.Join(" | ", traceEvents)}");
                }
            }

            Assert.Equal(PartitionWorkerState.Idle, worker.State);
            bool finalPaused;
            lock (gate)
            {
                finalPaused = paused;
            }

            Assert.False(finalPaused, $"Iteration {iter}: partition left paused at Idle. Trace: {string.Join(" | ", traceEvents)}");
        }
    }

    public static TheoryData<long[], int, bool> LegacyStoredOffsetsInvariantCases => new()
    {
        { [], 6, false },
        { [1, 2, 3, 4, 5, 6], 6, true },
        { [1, 1, 2, 3, 4, 5, 6], 6, true },
        { [1, 2, 3, 4, 5, 5, 6], 6, true },
        { [1, 2, 3, 4, 5, 6, 6], 6, true },
        { [1, 1, 2, 2, 3, 4, 5, 5, 6], 6, true },
        { [1, 2, 1, 2, 3, 4, 5, 6], 6, false },
        { [1, 2, 3, 2, 4, 5, 6], 6, false },
        { [1, 2, 4, 5, 6], 6, false },
        { [1, 1, 2, 3, 4, 5], 6, false },
        { [0, 1, 2, 3, 4, 5, 6], 6, false },
        { [1, 2, 3, 4, 5, 6, 7], 6, false },
        { [1, 2, 3, 4, 5, 6, 5], 6, false },
    };

    [Theory]
    [MemberData(nameof(LegacyStoredOffsetsInvariantCases))]
    public void LegacyStoredOffsetsInvariant_AcceptsConsecutiveRepeatsAndRejectsViolations(
        long[] stored,
        int totalMessages,
        bool expectedValid)
    {
        var violation = FindLegacyStoredOffsetsViolation(stored, totalMessages);
        if (expectedValid)
        {
            Assert.Null(violation);
        }
        else
        {
            Assert.NotNull(violation);
        }
    }

    private static string? FindLegacyStoredOffsetsViolation(long[] stored, int totalMessages)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(totalMessages);

        if (stored.Length == 0)
        {
            return "no offsets were stored";
        }

        var collapsed = new List<long>(stored.Length) { stored[0] };
        for (var i = 1; i < stored.Length; i++)
        {
            if (stored[i] < stored[i - 1])
            {
                return $"offset regressed at index {i} ({stored[i - 1]} -> {stored[i]})";
            }

            if (stored[i] != stored[i - 1])
            {
                collapsed.Add(stored[i]);
            }
        }

        if (stored[^1] != totalMessages)
        {
            return $"last stored offset was {stored[^1]}, expected {totalMessages}";
        }

        var expected = Enumerable.Range(1, totalMessages).Select(static i => (long)i).ToArray();
        var distinct = stored.Distinct().ToArray();
        if (!distinct.SequenceEqual(expected))
        {
            return $"distinct stored offsets [{string.Join(", ", distinct)}] != expected [1..{totalMessages}]";
        }

        if (!collapsed.SequenceEqual(expected))
        {
            return $"consecutive-deduplicated stored offsets [{string.Join(", ", collapsed)}] != expected [1..{totalMessages}]";
        }

        return null;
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

    private sealed class CursorSimulationConsumerPort(int totalMessages) : IKafkaConsumerPort
    {
        private readonly object _gate = new();
        private readonly List<TopicPartition> _assignment = [];
        private readonly HashSet<TopicPartition> _paused = [];
        private readonly ConcurrentQueue<TaskCompletionSource<int>> _pausedCountWaiters = new();
        private readonly ConcurrentQueue<(long MinCount, TaskCompletionSource<long> Tcs)> _consumeCountWaiters = new();

        private Action<List<TopicPartition>>? _assignedHandler;
        private Action<List<TopicPartitionOffset>>? _revokedHandler;
        private Action<List<TopicPartitionOffset>>? _lostHandler;
        private Action<CommittedOffsets>? _committedHandler;

        private long _cursor;
        private int _availableUpTo;
        private int _delayedPausePolls;
        private int _pauseCallCount;
        private int _seekAttempts;
        private long _consumeCallCount;

        public ConcurrentQueue<TopicPartitionOffset> StoredOffsets { get; } = new();
        public ConcurrentQueue<TopicPartitionOffset> SeekedOffsets { get; } = new();
        public Action? OnPause { get; set; }
        public Action? OnAfterResume { get; set; }
        public Action<TopicPartitionOffset>? OnSeek { get; set; }
        public int SeekFailuresRemaining { get; set; }
        public Func<Exception>? SeekExceptionFactory { get; set; }

        public int SeekAttempts => Volatile.Read(ref _seekAttempts);
        public long ConsumeCallCount => Volatile.Read(ref _consumeCallCount);

        public long Cursor
        {
            get
            {
                lock (_gate)
                {
                    return _cursor;
                }
            }
        }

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

        public void ProduceUpTo(int exclusiveMax)
        {
            lock (_gate)
            {
                _availableUpTo = Math.Max(_availableUpTo, Math.Min(exclusiveMax, totalMessages));
            }
        }

        public void DelayPauseForPolls(int count)
        {
            lock (_gate)
            {
                _delayedPausePolls = count;
            }
        }

        public Task WaitForPausedCountAsync(int minCount, TimeSpan timeout)
        {
            if (Volatile.Read(ref _pauseCallCount) >= minCount)
            {
                return Task.CompletedTask;
            }

            var tcs = NewTcs<int>();
            _pausedCountWaiters.Enqueue(tcs);
            if (Volatile.Read(ref _pauseCallCount) >= minCount)
            {
                tcs.TrySetResult(Volatile.Read(ref _pauseCallCount));
            }

            return tcs.Task.WaitAsync(timeout);
        }

        public Task<long> WaitForConsumeCallCountAsync(long minCount, TimeSpan timeout)
        {
            var current = Volatile.Read(ref _consumeCallCount);
            if (current >= minCount)
            {
                return Task.FromResult(current);
            }

            var tcs = NewTcs<long>();
            _consumeCountWaiters.Enqueue((minCount, tcs));
            current = Volatile.Read(ref _consumeCallCount);
            if (current >= minCount)
            {
                tcs.TrySetResult(current);
            }

            return tcs.Task.WaitAsync(timeout);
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

        public void Subscribe(IEnumerable<string> topics)
        {
        }

        public void Assign(IEnumerable<TopicPartitionOffset> partitions)
        {
        }

        public void Assign(IEnumerable<TopicPartition> partitions)
        {
        }

        public ConsumeResult<byte[]?, byte[]>? Consume(CancellationToken cancellationToken) => Consume(TimeSpan.FromMilliseconds(10));

        public ConsumeResult<byte[]?, byte[]>? Consume(TimeSpan timeout)
        {
            var calls = Interlocked.Increment(ref _consumeCallCount);
            if (!_consumeCountWaiters.IsEmpty)
            {
                NotifyConsumeWaiters(calls);
            }

            lock (_gate)
            {
                if (_cursor < _availableUpTo)
                {
                    if (!_paused.Contains(Tp0))
                    {
                        var offset = _cursor++;
                        return Record(offset, $"m-{offset}");
                    }

                    if (_delayedPausePolls > 0)
                    {
                        _delayedPausePolls--;
                        var offset = _cursor++;
                        return Record(offset, $"m-{offset}");
                    }
                }
            }

            Thread.Sleep(1);
            return null;
        }

        public void StoreOffset(TopicPartitionOffset offset) => StoredOffsets.Enqueue(offset);

        public List<TopicPartitionOffset> Commit()
        {
            var list = StoredOffsets.GroupBy(x => x.TopicPartition).Select(g => g.Last()).ToList();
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
        }

        public void Pause(IEnumerable<TopicPartition> partitions)
        {
            OnPause?.Invoke();
            lock (_gate)
            {
                foreach (var p in partitions)
                {
                    _paused.Add(p);
                }
            }

            var calls = Interlocked.Increment(ref _pauseCallCount);
            while (_pausedCountWaiters.TryDequeue(out var w))
            {
                w.TrySetResult(calls);
            }
        }

        public void Resume(IEnumerable<TopicPartition> partitions)
        {
            lock (_gate)
            {
                foreach (var p in partitions)
                {
                    _paused.Remove(p);
                }
            }

            OnAfterResume?.Invoke();
        }

        public void Seek(TopicPartitionOffset tpo)
        {
            Interlocked.Increment(ref _seekAttempts);
            if (SeekFailuresRemaining > 0)
            {
                SeekFailuresRemaining--;
                throw (SeekExceptionFactory?.Invoke() ?? new KafkaException(new Error(ErrorCode.Local_State, "seek failed")));
            }

            lock (_gate)
            {
                _cursor = tpo.Offset.Value;
            }

            SeekedOffsets.Enqueue(tpo);
            OnSeek?.Invoke(tpo);
        }

        public WatermarkOffsets QueryWatermarkOffsets(TopicPartition topicPartition, TimeSpan timeout) =>
            new(new Offset(0), new Offset(totalMessages));

        public void Close()
        {
        }

        public void Dispose()
        {
        }

        private static TaskCompletionSource<T> NewTcs<T>() => new(TaskCreationOptions.RunContinuationsAsynchronously);

        private void NotifyConsumeWaiters(long calls)
        {
            var remaining = new List<(long MinCount, TaskCompletionSource<long> Tcs)>();
            while (_consumeCountWaiters.TryDequeue(out var waiter))
            {
                if (calls >= waiter.MinCount)
                {
                    waiter.Tcs.TrySetResult(calls);
                }
                else
                {
                    remaining.Add(waiter);
                }
            }

            foreach (var item in remaining)
            {
                _consumeCountWaiters.Enqueue(item);
            }
        }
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
