using System.Collections.Concurrent;
using System.Text;
using System.Threading.Channels;
using Aster.Messaging;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.Kafka;
using Confluent.Kafka;

namespace Aster.Messaging.Transport.Kafka.Tests;

/// <summary>
/// Reproduces and guards the Phase 10 P2 truncated-log edge case in <see cref="PartitionWorker"/>:
/// when a poll-thread seek to <c>_rewindTarget</c> has already succeeded (<c>_rewindSeekSucceeded == true</c>
/// and <c>_pendingSeekSequence is null</c>), a broker delivering <c>offset &lt; target</c> (unclean leader
/// election / truncated log offset reset) must clear the stale target and process (or re-target on Blocked/Overflow)
/// rather than spinning in an infinite seek loop. Conversely, when <c>Seek</c> fails, <c>offset &lt; target</c> must
/// still be rejected and re-sought until <c>Seek</c> succeeds.
/// </summary>
public sealed class PartitionWorkerTruncatedLogTests
{
    private static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(10);
    private static readonly TopicPartition Tp0 = new("orders", 0);

    private static TaskCompletionSource NewTcs() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static ConsumeResult<byte[]?, byte[]> Record(long offset, string messageId)
    {
        var envelope = new MessageEnvelope(
            MessageId: messageId,
            MessageType: "orders.created",
            SchemaVersion: 1,
            ContentType: "application/json",
            CreatedAtUtc: DateTimeOffset.UtcNow,
            CorrelationId: null,
            CausationId: null,
            TraceParent: null,
            TenantId: null,
            PartitionKey: "k-0",
            Headers: new Dictionary<string, string>(StringComparer.Ordinal),
            Body: Encoding.UTF8.GetBytes("{}"));

        var msg = KafkaEnvelopeMapper.ToKafkaMessage(envelope);
        return new ConsumeResult<byte[]?, byte[]>
        {
            Topic = Tp0.Topic,
            Partition = Tp0.Partition,
            Offset = new Offset(offset),
            Message = msg,
            IsPartitionEOF = false,
        };
    }

    private static async Task WaitUntilAsync(Func<bool> predicate, TimeSpan timeout)
    {
        var deadline = DateTime.UtcNow + timeout;
        while (!predicate())
        {
            if (DateTime.UtcNow >= deadline)
            {
                throw new TimeoutException($"Timed out after {timeout.TotalSeconds:F1}s waiting for condition.");
            }

            await Task.Delay(10);
        }
    }

    [Theory]
    [InlineData(1)]
    [InlineData(4)]
    public async Task SeekSucceeded_Overflow_BrokerDeliversOffsetBelowTarget_ClearsTargetAndProcessesWithoutLoop(int capacity)
    {
        var ports = new FakeKafkaPortFactory();
        ports.DefaultAdmin.ExistingTopics["orders"] = FakeKafkaAdminPort.CreateHealthyDescription("orders", partitions: 1);

        var seekTriggered = NewTcs();
        var scriptPort = new ScriptedTruncatedLogConsumerPort();
        ports.ConsumerFactory = (_, _, _, assigned, _, _, _) =>
        {
            scriptPort.SetAssignedCallback(assigned);
            return scriptPort;
        };

        await using var transport = new KafkaTransport
        {
            ConsumerGroupPrefix = "truncated.",
            PartitionQueueCapacity = capacity,
            PortFactory = ports,
        }.BootstrapServers("localhost:9092");

        await transport.Start("kafka");

        var ep = new EndpointDefinition("orders", "kafka", [new MessageContractId("orders.created", 1)], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var releaseInFlight0 = NewTcs();
        var processed = new ConcurrentQueue<(long Offset, string Id)>();
        var firstEntered = NewTcs();
        var recoveredDone = NewTcs();

        long expectedTarget = 10 + capacity + 1;
        long truncatedStart = 5;

        scriptPort.OnSeekAction = tpo =>
        {
            if (tpo.Offset.Value == expectedTarget)
            {
                seekTriggered.TrySetResult();
                // Simulate unclean leader election truncating the log: after Seek(target) succeeds,
                // once resumed the broker delivers offsets 5, 6, 7 (< target).
                scriptPort.EnqueueNext(Record(truncatedStart, "trunc-5"));
                scriptPort.EnqueueNext(Record(truncatedStart + 1, "trunc-6"));
                scriptPort.EnqueueNext(Record(truncatedStart + 2, "trunc-7"));
            }
        };

        // Preload in-flight offset 10 + queue capacity records (11..10+capacity) + prefetched overflow record (10+capacity+1).
        // Deliveries up through overflow ignore Pause() to model records already buffered in librdkafka before Pause takes effect.
        scriptPort.EnqueueNext(Record(10, "msg-10"), ignorePause: true);
        for (var i = 1; i <= capacity + 1; i++)
        {
            scriptPort.EnqueueNext(Record(10 + i, $"msg-{10 + i}"), ignorePause: true);
        }

        await using var consumer = transport.CreateConsumer(ep, async (msg, _) =>
        {
            if (msg.Envelope.MessageId == "msg-10")
            {
                firstEntered.TrySetResult();
                await releaseInFlight0.Task;
            }

            processed.Enqueue((msg.Envelope.MessageId == "msg-10" ? 10 : -1, msg.Envelope.MessageId));
            if (msg.Envelope.MessageId == "trunc-7")
            {
                recoveredDone.TrySetResult();
            }
        });

        try
        {
            await consumer.Start();
            await firstEntered.Task.WaitAsync(SafetyTimeout);
            await seekTriggered.Task.WaitAsync(SafetyTimeout);

            // Allow in-flight 10 and queued records 11..10+capacity to finish so queue empties and Resume fires.
            releaseInFlight0.TrySetResult();
            await recoveredDone.Task.WaitAsync(SafetyTimeout);
        }
        finally
        {
            releaseInFlight0.TrySetResult();
        }

        // Only the original overflow seek to expectedTarget must have fired — no infinite re-seek loop on offsets 5, 6, 7.
        var seeks = scriptPort.SeekedOffsets.ToArray();
        Assert.Single(seeks);
        Assert.Equal(expectedTarget, seeks[0].Offset.Value);

        await WaitUntilAsync(
            () =>
            {
                var values = scriptPort.StoredOffsets.Select(o => o.Offset.Value).ToHashSet();
                return values.Contains(truncatedStart + 1)
                    && values.Contains(truncatedStart + 2)
                    && values.Contains(truncatedStart + 3);
            },
            SafetyTimeout);

        var stored = scriptPort.StoredOffsets.Select(o => o.Offset.Value).ToArray();
        Assert.Contains(truncatedStart + 1, stored);
        Assert.Contains(truncatedStart + 2, stored);
        Assert.Contains(truncatedStart + 3, stored);

        var processedIds = processed.Select(p => p.Id).ToHashSet(StringComparer.Ordinal);
        Assert.Contains("trunc-5", processedIds);
        Assert.Contains("trunc-6", processedIds);
        Assert.Contains("trunc-7", processedIds);

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task SeekSucceeded_BlockedForDlq_BrokerDeliversOffsetBelowTarget_UpdatesTargetAndRecoversAfterUnblock()
    {
        var ports = new FakeKafkaPortFactory();
        ports.DefaultAdmin.ExistingTopics["orders"] = FakeKafkaAdminPort.CreateHealthyDescription("orders", partitions: 1);
        ports.DefaultAdmin.ExistingTopics["orders.dlq"] = FakeKafkaAdminPort.CreateHealthyDescription("orders.dlq", partitions: 1);

        var fakeTime = new Microsoft.Extensions.Time.Testing.FakeTimeProvider(DateTimeOffset.UtcNow);
        var dlqFirstFail = NewTcs();
        var dlqGate = NewTcs();
        var allowDlq = false;
        ports.ProducerFactory = (_, _, _) => new DlqBlockingProducerPort(() =>
        {
            if (!Volatile.Read(ref allowDlq))
            {
                dlqFirstFail.TrySetResult();
                // Authorization/configuration error triggers PartitionWorkerState.Blocked on the first failure.
                throw new KafkaException(new Error(ErrorCode.TopicAuthorizationFailed, "dlq auth blocked"));
            }

            dlqGate.TrySetResult();
        });

        var scriptPort = new ScriptedTruncatedLogConsumerPort();
        ports.ConsumerFactory = (_, _, _, assigned, _, _, _) =>
        {
            scriptPort.SetAssignedCallback(assigned);
            return scriptPort;
        };

        await using var transport = new KafkaTransport
        {
            ConsumerGroupPrefix = "truncated-blk.",
            PartitionQueueCapacity = 1,
            PortFactory = ports,
            TimeProvider = fakeTime,
        }.BootstrapServers("localhost:9092");

        await transport.Start("kafka");

        var ep = new EndpointDefinition(
            "orders",
            "kafka",
            [new MessageContractId("orders.created", 1)],
            PrefetchCount: null,
            ConcurrentMessageLimit: 1,
            Durable: null);
        await transport.Provisioner.Provision(ep);

        var blockedSeekHit = NewTcs();
        var secondSeekHit = NewTcs();
        var deliveredTruncated = NewTcs();
        var failMsg10 = true;

        scriptPort.OnSeekAction = tpo =>
        {
            if (tpo.Offset.Value == 11)
            {
                blockedSeekHit.TrySetResult();
                // Deliver truncated offset 5 (< 11) while worker is still Blocked on DLQ retry.
                scriptPort.EnqueueNext(Record(5, "trunc-5"), ignorePause: true);
            }
            else if (tpo.Offset.Value == 5)
            {
                secondSeekHit.TrySetResult();
            }
        };

        scriptPort.EnqueueNext(Record(10, "msg-10-poison"), ignorePause: true);

        await using var consumer = transport.CreateConsumer(ep, (msg, _) =>
        {
            if (failMsg10 && msg.Envelope.MessageId == "msg-10-poison")
            {
                throw new InvalidOperationException("trigger dlq");
            }

            if (msg.Envelope.MessageId == "trunc-5")
            {
                deliveredTruncated.TrySetResult();
            }

            return Task.CompletedTask;
        });

        await consumer.Start();
        await dlqFirstFail.Task.WaitAsync(SafetyTimeout);
        await WaitUntilAsync(() => !scriptPort.PausedPartitions.IsEmpty, SafetyTimeout);
        scriptPort.EnqueueNext(Record(11, "msg-11-triggers-blocked-rewind"), ignorePause: true);
        await blockedSeekHit.Task.WaitAsync(SafetyTimeout);

        // Because Blocked saw offset 5 < target 11 after Seek(11) succeeded, it lowers _rewindTarget to 5 (NOT 11!).
        await secondSeekHit.Task.WaitAsync(SafetyTimeout);
        Assert.Equal([11L, 5L], scriptPort.SeekedOffsets.Select(s => s.Offset.Value).ToArray());

        // Unblock DLQ produce, advance fake timer past backoff, and enqueue offset 5 after unblock.
        failMsg10 = false;
        Volatile.Write(ref allowDlq, true);
        var dlqDeadline = DateTime.UtcNow.Add(SafetyTimeout);
        while (!dlqGate.Task.IsCompleted && DateTime.UtcNow < dlqDeadline)
        {
            fakeTime.Advance(TimeSpan.FromSeconds(5));
            await Task.Delay(15);
        }

        await dlqGate.Task.WaitAsync(SafetyTimeout);

        scriptPort.EnqueueNext(Record(5, "trunc-5"));
        await deliveredTruncated.Task.WaitAsync(SafetyTimeout);
        await WaitUntilAsync(() => scriptPort.StoredOffsets.Any(o => o.Offset.Value == 6L), SafetyTimeout);

        Assert.Contains(6L, scriptPort.StoredOffsets.Select(o => o.Offset.Value));

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task SeekFailed_BrokerDeliversOffsetBelowTarget_ContinuesRejectingUntilSeekSucceeds()
    {
        var ports = new FakeKafkaPortFactory();
        ports.DefaultAdmin.ExistingTopics["orders"] = FakeKafkaAdminPort.CreateHealthyDescription("orders", partitions: 1);

        var scriptPort = new ScriptedTruncatedLogConsumerPort
        {
            SeekFailuresRemaining = 2,
        };
        ports.ConsumerFactory = (_, _, _, assigned, _, _, _) =>
        {
            scriptPort.SetAssignedCallback(assigned);
            return scriptPort;
        };

        await using var transport = new KafkaTransport
        {
            ConsumerGroupPrefix = "truncated-neg.",
            PartitionQueueCapacity = 1,
            PortFactory = ports,
        }.BootstrapServers("localhost:9092");

        await transport.Start("kafka");

        var ep = new EndpointDefinition("orders", "kafka", [new MessageContractId("orders.created", 1)], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var firstEntered = NewTcs();
        var releaseFirst = NewTcs();
        var truncatedProcessed = NewTcs();
        var processedIds = new ConcurrentQueue<string>();

        var seekFailRequeueDone = 0;
        scriptPort.OnSeekFailedAction = tpo =>
        {
            // During failed seeks, broker delivers offset 5 (< target 12): it MUST be rejected while Seek failed!
            if (Interlocked.Increment(ref seekFailRequeueDone) <= 2)
            {
                scriptPort.EnqueueNext(Record(5, "premature-5"), ignorePause: true);
            }
        };

        scriptPort.OnSeekAction = tpo =>
        {
            if (tpo.Offset.Value == 12)
            {
                scriptPort.EnqueueNext(Record(5, "accepted-5"));
            }
        };

        scriptPort.EnqueueNext(Record(10, "msg-10"), ignorePause: true);
        scriptPort.EnqueueNext(Record(11, "msg-11"), ignorePause: true);
        scriptPort.EnqueueNext(Record(12, "msg-12-overflow"), ignorePause: true);

        await using var consumer = transport.CreateConsumer(ep, async (msg, _) =>
        {
            if (msg.Envelope.MessageId == "msg-10")
            {
                firstEntered.TrySetResult();
                await releaseFirst.Task;
            }

            processedIds.Enqueue(msg.Envelope.MessageId);
            if (msg.Envelope.MessageId == "accepted-5")
            {
                truncatedProcessed.TrySetResult();
            }
        });

        try
        {
            await consumer.Start();
            await firstEntered.Task.WaitAsync(SafetyTimeout);

            // Wait until both failing Seek(12) attempts and their rejected offset-5 retries occurred, then the 3rd Seek(12) succeeded.
            await WaitUntilAsync(() => scriptPort.SeekAttempts >= 3 && !scriptPort.SeekedOffsets.IsEmpty, SafetyTimeout);

            Assert.DoesNotContain("premature-5", processedIds);

            releaseFirst.TrySetResult();
            await truncatedProcessed.Task.WaitAsync(SafetyTimeout);
        }
        finally
        {
            releaseFirst.TrySetResult();
        }

        await WaitUntilAsync(() => scriptPort.StoredOffsets.Any(o => o.Offset.Value == 6L), SafetyTimeout);
        Assert.Contains("accepted-5", processedIds);
        Assert.Contains(6L, scriptPort.StoredOffsets.Select(o => o.Offset.Value));

        await consumer.Stop();
        await transport.Stop();
    }

    private sealed class DlqBlockingProducerPort(Action beforeProduce) : IKafkaProducerPort
    {
        public Task<DeliveryResult<byte[]?, byte[]>> ProduceAsync(
            string topic,
            Message<byte[]?, byte[]> message,
            CancellationToken cancellationToken = default)
        {
            beforeProduce();
            return Task.FromResult(new DeliveryResult<byte[]?, byte[]>
            {
                Topic = topic,
                Partition = new Partition(0),
                Offset = new Offset(0),
                Status = PersistenceStatus.Persisted,
                Message = message,
            });
        }

        public int Flush(TimeSpan timeout) => 0;

        public void Dispose()
        {
        }
    }

    private sealed class ScriptedTruncatedLogConsumerPort : IKafkaConsumerPort
    {
        private readonly Channel<(ConsumeResult<byte[]?, byte[]> Result, bool IgnorePause)> _queue =
            Channel.CreateUnbounded<(ConsumeResult<byte[]?, byte[]>, bool)>();
        private Action<List<TopicPartition>>? _assignedCallback;
        private int _assignedSent;
        private int _paused;
        private int _seekAttempts;

        public ConcurrentQueue<TopicPartitionOffset> StoredOffsets { get; } = new();
        public ConcurrentQueue<TopicPartitionOffset> SeekedOffsets { get; } = new();
        public ConcurrentQueue<TopicPartition> PausedPartitions { get; } = new();
        public int SeekFailuresRemaining { get; set; }
        public Action<TopicPartitionOffset>? OnSeekAction { get; set; }
        public Action<TopicPartitionOffset>? OnSeekFailedAction { get; set; }
        public int SeekAttempts => Volatile.Read(ref _seekAttempts);

        public IReadOnlyList<TopicPartition> Assignment { get; private set; } = [];

        public void SetAssignedCallback(Action<List<TopicPartition>>? callback) => _assignedCallback = callback;

        public void EnqueueNext(ConsumeResult<byte[]?, byte[]> result, bool ignorePause = false) =>
            _queue.Writer.TryWrite((result, ignorePause));

        public void Subscribe(IEnumerable<string> topics)
        {
        }

        public void Assign(IEnumerable<TopicPartitionOffset> partitions) =>
            Assignment = partitions.Select(p => p.TopicPartition).ToArray();

        public void Assign(IEnumerable<TopicPartition> partitions) =>
            Assignment = partitions.ToArray();

        public ConsumeResult<byte[]?, byte[]>? Consume(CancellationToken cancellationToken) =>
            ConsumeCore(TimeSpan.FromMilliseconds(20), cancellationToken);

        public ConsumeResult<byte[]?, byte[]>? Consume(TimeSpan timeout) =>
            ConsumeCore(timeout, CancellationToken.None);

        private ConsumeResult<byte[]?, byte[]>? ConsumeCore(TimeSpan timeout, CancellationToken cancellationToken)
        {
            if (Interlocked.Exchange(ref _assignedSent, 1) == 0)
            {
                Assignment = [Tp0];
                _assignedCallback?.Invoke([Tp0]);
            }

            if (_queue.Reader.TryPeek(out var peeked))
            {
                if (peeked.IgnorePause || Volatile.Read(ref _paused) == 0)
                {
                    if (_queue.Reader.TryRead(out var item))
                    {
                        return item.Result;
                    }
                }
            }

            var waitMs = Math.Clamp((int)timeout.TotalMilliseconds, 1, 15);
            Task.Delay(waitMs, cancellationToken).GetAwaiter().GetResult();
            return null;
        }

        public void StoreOffset(TopicPartitionOffset offset) => StoredOffsets.Enqueue(offset);

        public List<TopicPartitionOffset> Commit() => [];

        public void Commit(IEnumerable<TopicPartitionOffset> offsets)
        {
        }

        public void Pause(IEnumerable<TopicPartition> partitions)
        {
            foreach (var p in partitions)
            {
                PausedPartitions.Enqueue(p);
            }

            Volatile.Write(ref _paused, 1);
        }

        public void Resume(IEnumerable<TopicPartition> partitions) => Volatile.Write(ref _paused, 0);

        public void Seek(TopicPartitionOffset tpo)
        {
            Interlocked.Increment(ref _seekAttempts);
            if (SeekFailuresRemaining > 0)
            {
                SeekFailuresRemaining--;
                OnSeekFailedAction?.Invoke(tpo);
                throw new KafkaException(new Error(ErrorCode.Local_State, "injected seek failure"));
            }

            // Mirror librdkafka rd_kafka_seek by purging any buffered records for the seeked partition before post-seek delivery.
            var remaining = new List<(ConsumeResult<byte[]?, byte[]> Result, bool IgnorePause)>();
            while (_queue.Reader.TryRead(out var item))
            {
                if (item.Result.TopicPartition != tpo.TopicPartition)
                {
                    remaining.Add(item);
                }
            }

            foreach (var item in remaining)
            {
                _queue.Writer.TryWrite(item);
            }

            SeekedOffsets.Enqueue(tpo);
            OnSeekAction?.Invoke(tpo);
        }

        public WatermarkOffsets QueryWatermarkOffsets(TopicPartition topicPartition, TimeSpan timeout) =>
            new(Offset.Beginning, Offset.End);

        public void Close()
        {
        }

        public void Dispose() => _queue.Writer.TryComplete();
    }
}
