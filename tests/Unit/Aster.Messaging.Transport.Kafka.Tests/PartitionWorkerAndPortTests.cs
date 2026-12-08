using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using Aster.Messaging;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.Kafka;
using Confluent.Kafka;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;

namespace Aster.Messaging.Transport.Kafka.Tests;

public sealed class PartitionWorkerAndPortTests
{
    private const string Sentinel = "ASTER-SECRET-SENTINEL";
    private static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(10);

    private static TaskCompletionSource NewTcs() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static TaskCompletionSource<T> NewTcs<T>() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static ConsumeResult<byte[]?, byte[]> CreateConsumeResult(
        string topic = "orders",
        int partition = 0,
        long offset = 0,
        string messageId = "m-1",
        byte[]? body = null,
        string? tenantId = null,
        string? partitionKey = null,
        IReadOnlyDictionary<string, string>? headers = null)
    {
        var env = new MessageEnvelope(
            MessageId: messageId,
            MessageType: "orders.created",
            SchemaVersion: 1,
            ContentType: "application/json",
            CreatedAtUtc: new DateTimeOffset(2026, 11, 30, 12, 0, 0, TimeSpan.Zero),
            CorrelationId: "corr-1",
            CausationId: null,
            TraceParent: null,
            TenantId: tenantId,
            PartitionKey: partitionKey,
            Headers: headers ?? new Dictionary<string, string>(StringComparer.Ordinal),
            Body: body ?? "{\"v\":1}"u8.ToArray());

        return new ConsumeResult<byte[]?, byte[]>
        {
            Topic = topic,
            Partition = new Partition(partition),
            Offset = new Offset(offset),
            Message = KafkaEnvelopeMapper.ToKafkaMessage(env),
        };
    }

    private sealed class TimerObservingTimeProvider(TimeProvider inner) : TimeProvider
    {
        private readonly ConcurrentQueue<TaskCompletionSource<TimeSpan>> _waiters = new();
        public List<TimeSpan> ArmedDueTimes { get; } = [];

        public override DateTimeOffset GetUtcNow() => inner.GetUtcNow();

        public override long GetTimestamp() => inner.GetTimestamp();

        public override long TimestampFrequency => inner.TimestampFrequency;

        public override TimeZoneInfo LocalTimeZone => inner.LocalTimeZone;

        public Task<TimeSpan> WaitForNextTimerAsync()
        {
            var tcs = NewTcs<TimeSpan>();
            _waiters.Enqueue(tcs);
            return tcs.Task.WaitAsync(SafetyTimeout);
        }

        public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
        {
            ArmedDueTimes.Add(dueTime);
            var timer = inner.CreateTimer(callback, state, dueTime, period);
            while (_waiters.TryDequeue(out var waiter))
            {
                waiter.TrySetResult(dueTime);
            }

            return timer;
        }
    }

    [Fact]
    public async Task PartitionWorker_StateMachine_IdleProcessingPausedBlocked()
    {
        var tp = new TopicPartition("orders", 0);
        var producer = new FakeKafkaProducerPort();
        var admin = new FakeKafkaAdminPort();
        var consumer = new FakeKafkaConsumerPort();
        var gate = new SemaphoreSlim(1, 1);
        var logger = new CapturingLogger<KafkaTransport>();
        var blockedStates = new List<bool>();

        var firstEntered = NewTcs();
        var releaseFirst = NewTcs();
        var secondEntered = NewTcs();
        var releaseSecond = NewTcs();
        var thirdEntered = NewTcs();
        var blockedEntered = NewTcs();

        using var stopCts = new CancellationTokenSource();
        var worker = new PartitionWorker(
            tp,
            "kafka",
            "orders",
            async (msg, ct) =>
            {
                if (msg.Envelope.MessageId == "m1")
                {
                    firstEntered.TrySetResult();
                    await releaseFirst.Task.WaitAsync(ct);
                }
                else if (msg.Envelope.MessageId == "m2")
                {
                    secondEntered.TrySetResult();
                    await releaseSecond.Task.WaitAsync(ct);
                }
                else if (msg.Envelope.MessageId == "m3")
                {
                    thirdEntered.TrySetResult();
                    throw new InvalidOperationException("trigger dlq");
                }
            },
            () => producer,
            admin,
            gate,
            createTopics: true,
            TimeProvider.System,
            logger,
            p => consumer.Pause([p]),
            p => consumer.Resume([p]),
            tpo => consumer.Seek(tpo),
            (_, tpo) => consumer.StoreOffset(tpo),
            b =>
            {
                blockedStates.Add(b);
                if (b)
                {
                    blockedEntered.TrySetResult();
                }
            },
            queueCapacity: 1,
            transportStopToken: stopCts.Token);

        Assert.Equal(PartitionWorkerState.Idle, worker.State);
        worker.OnAssigned();
        Assert.Equal(PartitionWorkerState.Idle, worker.State);

        // 1. Accept m1 -> Processing
        Assert.True(worker.TryAccept(CreateConsumeResult(offset: 0, messageId: "m1")));
        await firstEntered.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(PartitionWorkerState.Processing, worker.State);

        // 2. Accept m2 while m1 in-flight -> buffered and Paused
        Assert.True(worker.TryAccept(CreateConsumeResult(offset: 1, messageId: "m2")));
        Assert.Equal(PartitionWorkerState.Paused, worker.State);
        Assert.Contains(tp, consumer.CurrentlyPaused);

        // 3. Release m1 -> m2 starts Processing and partition is Resumed
        releaseFirst.TrySetResult();
        await secondEntered.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(PartitionWorkerState.Processing, worker.State);
        Assert.DoesNotContain(tp, consumer.CurrentlyPaused);

        // 4. Release m2 -> Idle, offsets 1 and 2 stored
        releaseSecond.TrySetResult();
        await worker.WaitForInFlightAsync(SafetyTimeout);
        Assert.Equal(PartitionWorkerState.Idle, worker.State);
        Assert.Equal([1L, 2L], consumer.StoredOffsets.Select(o => o.Offset.Value).ToArray());

        // 5. Make DLQ produce fail with TopicAuthorizationFailed -> Blocked
        producer.ProduceHandler = (_, _, _) =>
            Task.FromException<DeliveryResult<byte[]?, byte[]>>(
                new ProduceException<byte[]?, byte[]>(new Error(ErrorCode.TopicAuthorizationFailed, "denied"), new DeliveryResult<byte[]?, byte[]>()));

        Assert.True(worker.TryAccept(CreateConsumeResult(offset: 2, messageId: "m3")));
        await thirdEntered.Task.WaitAsync(SafetyTimeout);
        await blockedEntered.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(PartitionWorkerState.Blocked, worker.State);
        Assert.Contains(tp, consumer.CurrentlyPaused);
        Assert.Equal([1L, 2L], consumer.StoredOffsets.Select(o => o.Offset.Value).ToArray());

        stopCts.Cancel();
        await worker.WaitForInFlightAsync(SafetyTimeout);
    }

    [Fact]
    public async Task StoreOffset_IgnoredAfterRevoke_Epoch()
    {
        var tp = new TopicPartition("orders", 0);
        var producer = new FakeKafkaProducerPort();
        var admin = new FakeKafkaAdminPort();
        var consumer = new FakeKafkaConsumerPort();
        var gate = new SemaphoreSlim(1, 1);
        var logger = new CapturingLogger<KafkaTransport>();

        var entered = NewTcs();
        var release = NewTcs();

        var worker = new PartitionWorker(
            tp,
            "kafka",
            "orders",
            async (_, _) =>
            {
                entered.TrySetResult();
                await release.Task;
            },
            () => producer,
            admin,
            gate,
            createTopics: true,
            TimeProvider.System,
            logger,
            p => consumer.Pause([p]),
            p => consumer.Resume([p]),
            tpo => consumer.Seek(tpo),
            (_, tpo) => consumer.StoreOffset(tpo),
            _ => { });

        worker.OnAssigned();
        var epochBeforeRevoke = worker.Epoch;
        Assert.True(worker.TryAccept(CreateConsumeResult(offset: 5, messageId: "late")));
        await entered.Task.WaitAsync(SafetyTimeout);

        // Revoke with tiny drain timeout so worker epoch advances before handler finishes.
        await worker.OnRevokedAsync(TimeSpan.FromMilliseconds(1));
        Assert.True(worker.Epoch > epochBeforeRevoke);

        // Now let the orphaned handler complete normally: StoreOffset MUST be ignored due to stale epoch!
        release.TrySetResult();
        await worker.WaitForInFlightAsync(SafetyTimeout);
        Assert.Empty(consumer.StoredOffsets);
    }

    [Fact]
    public async Task DeadLetter_TransientProduceError_BackoffThenFullCopy()
    {
        var fakeTime = new FakeTimeProvider();
        var timerObserver = new TimerObservingTimeProvider(fakeTime);
        var tp = new TopicPartition("orders", 0);
        var producer = new FakeKafkaProducerPort();
        var admin = new FakeKafkaAdminPort();
        var consumer = new FakeKafkaConsumerPort();
        var gate = new SemaphoreSlim(1, 1);
        var logger = new CapturingLogger<KafkaTransport>();

        var attempts = 0;
        var producedMessages = new List<(string Topic, Message<byte[]?, byte[]> Msg)>();
        producer.ProduceHandler = (topic, msg, _) =>
        {
            var call = Interlocked.Increment(ref attempts);
            if (call == 1)
            {
                return Task.FromException<DeliveryResult<byte[]?, byte[]>>(
                    new ProduceException<byte[]?, byte[]>(new Error(ErrorCode.Local_Transport, "temp"), new DeliveryResult<byte[]?, byte[]>()));
            }

            producedMessages.Add((topic, msg));
            return Task.FromResult(new DeliveryResult<byte[]?, byte[]>
            {
                Topic = topic,
                Partition = new Partition(0),
                Offset = new Offset(0),
                Status = PersistenceStatus.Persisted,
                Message = msg,
            });
        };

        var timerArmedTask = timerObserver.WaitForNextTimerAsync();
        var worker = new PartitionWorker(
            tp,
            "kafka",
            "orders",
            (_, _) => throw new InvalidOperationException("boom"),
            () => producer,
            admin,
            gate,
            createTopics: true,
            timerObserver,
            logger,
            p => consumer.Pause([p]),
            p => consumer.Resume([p]),
            tpo => consumer.Seek(tpo),
            (_, tpo) => consumer.StoreOffset(tpo),
            _ => { });

        worker.OnAssigned();
        var bodyBytes = "{\"order\":99}"u8.ToArray();
        Assert.True(worker.TryAccept(CreateConsumeResult(offset: 7, messageId: "dlq-retry", body: bodyBytes)));

        var backoff = await timerArmedTask;
        Assert.Equal(TimeSpan.FromSeconds(1), backoff);
        Assert.Empty(consumer.StoredOffsets);
        Assert.Contains(tp, consumer.CurrentlyPaused);

        fakeTime.Advance(backoff);
        await worker.WaitForInFlightAsync(SafetyTimeout);

        Assert.Equal(2, attempts);
        var dlq = Assert.Single(producedMessages);
        Assert.Equal("orders.dead-letter", dlq.Topic);
        Assert.Equal(bodyBytes, dlq.Msg.Value); // Full copy!
        Assert.False(dlq.Msg.Headers.TryGetLastBytes(AsterHeaders.DeadLetterBodyDropped, out _));
        var stored = Assert.Single(consumer.StoredOffsets);
        Assert.Equal(8L, stored.Offset.Value);
    }

    [Fact]
    public async Task DeadLetter_CopyTooLarge_ReducedCopy_BodyDroppedHeader_OffsetStored()
    {
        var tp = new TopicPartition("orders", 0);
        var producer = new FakeKafkaProducerPort();
        var admin = new FakeKafkaAdminPort();
        var consumer = new FakeKafkaConsumerPort();
        var gate = new SemaphoreSlim(1, 1);
        var logger = new CapturingLogger<KafkaTransport>();

        var producedMessages = new List<(string Topic, Message<byte[]?, byte[]> Msg)>();
        producer.ProduceHandler = (topic, msg, _) =>
        {
            if (msg.Value.Length > 0)
            {
                return Task.FromException<DeliveryResult<byte[]?, byte[]>>(
                    new ProduceException<byte[]?, byte[]>(new Error(ErrorCode.MsgSizeTooLarge, "too large"), new DeliveryResult<byte[]?, byte[]>()));
            }

            producedMessages.Add((topic, msg));
            return Task.FromResult(new DeliveryResult<byte[]?, byte[]>
            {
                Topic = topic,
                Partition = new Partition(0),
                Offset = new Offset(0),
                Status = PersistenceStatus.Persisted,
                Message = msg,
            });
        };

        var worker = new PartitionWorker(
            tp,
            "kafka",
            "orders",
            (_, _) => throw new InvalidOperationException("boom"),
            () => producer,
            admin,
            gate,
            createTopics: true,
            TimeProvider.System,
            logger,
            p => consumer.Pause([p]),
            p => consumer.Resume([p]),
            tpo => consumer.Seek(tpo),
            (_, tpo) => consumer.StoreOffset(tpo),
            _ => { });

        worker.OnAssigned();
        Assert.True(worker.TryAccept(CreateConsumeResult(offset: 4, messageId: "big-msg", body: new byte[4096])));
        await worker.WaitForInFlightAsync(SafetyTimeout);

        var reduced = Assert.Single(producedMessages);
        Assert.Equal("orders.dead-letter", reduced.Topic);
        Assert.Empty(reduced.Msg.Value);
        Assert.True(reduced.Msg.Headers.TryGetLastBytes(AsterHeaders.DeadLetterBodyDropped, out var droppedFlag));
        Assert.Equal("true", Encoding.UTF8.GetString(droppedFlag));
        Assert.True(reduced.Msg.Headers.TryGetLastBytes("aster-original-topic", out var origTopic));
        Assert.Equal("orders", Encoding.UTF8.GetString(origTopic));
        Assert.True(reduced.Msg.Headers.TryGetLastBytes("aster-original-offset", out var origOffset));
        Assert.Equal("4", Encoding.UTF8.GetString(origOffset));

        var stored = Assert.Single(consumer.StoredOffsets);
        Assert.Equal(5L, stored.Offset.Value);
    }

    [Fact]
    public async Task DeadLetter_ReducedCopyUnauthorized_PartitionBlocked_HealthUnhealthy()
    {
        var ports = new FakeKafkaPortFactory();
        var logger = new CapturingLogger<KafkaTransport>();
        var blockedSignal = NewTcs();

        ports.DefaultProducer.ProduceHandler = (_, _, _) =>
            Task.FromException<DeliveryResult<byte[]?, byte[]>>(
                new ProduceException<byte[]?, byte[]>(new Error(ErrorCode.TopicAuthorizationFailed, "acl denied"), new DeliveryResult<byte[]?, byte[]>()));

        await using var transport = new KafkaTransport(logger)
            .BootstrapServers("127.0.0.1:9092");
        transport.PortFactory = ports;
        transport.ConsumerGroupPrefix = "svc.";
        await transport.Start("kafka");

        var contract = new MessageContractId("orders.created", 1);
        var ep = new EndpointDefinition("orders", "kafka", [contract], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var handlerCalled = NewTcs();
        await using var consumer = transport.CreateConsumer(ep, (_, _) =>
        {
            handlerCalled.TrySetResult();
            throw new InvalidOperationException("consumer fault");
        });
        await consumer.Start();

        ports.DefaultConsumer.TriggerAssigned(new TopicPartition("orders", 0));
        ports.DefaultConsumer.Enqueue(CreateConsumeResult(offset: 0, messageId: "auth-dlq"));

        await handlerCalled.Task.WaitAsync(SafetyTimeout);

        // Wait deterministically via TCS on CapturingLogger until EventId 2420 is logged, then wait for pause command.
        await logger.WaitForEntryAsync(e => e.EventId.Id == 2420, SafetyTimeout);
        await ports.DefaultConsumer.WaitForPausedAsync(new TopicPartition("orders", 0), SafetyTimeout);

        var health = transport.GetHealth();
        Assert.Equal(TransportHealthStatus.Unhealthy, health.Status);
        Assert.Equal("dead-letter-blocked", health.Description);
        Assert.Empty(ports.DefaultConsumer.StoredOffsets);
        Assert.Contains(new TopicPartition("orders", 0), ports.DefaultConsumer.CurrentlyPaused);

        await transport.Stop();
        _ = blockedSignal;
    }

    [Theory]
    [InlineData(ErrorCode.Local_PurgeQueue)]
    [InlineData(ErrorCode.Local_PurgeInflight)]
    [InlineData(ErrorCode.Local_Destroy)]
    public async Task DeadLetterProduce_PurgedOnStop_Abandoned_NoReducedCopy(ErrorCode purgeCode)
    {
        var tp = new TopicPartition("orders", 0);
        var producer = new FakeKafkaProducerPort();
        var admin = new FakeKafkaAdminPort();
        var consumer = new FakeKafkaConsumerPort();
        var gate = new SemaphoreSlim(1, 1);
        var logger = new CapturingLogger<KafkaTransport>();

        var produceCalls = 0;
        var produceEntered = NewTcs();
        var releaseProduce = NewTcs();
        producer.ProduceHandler = async (_, _, _) =>
        {
            Interlocked.Increment(ref produceCalls);
            produceEntered.TrySetResult();
            await releaseProduce.Task;
            throw new ProduceException<byte[]?, byte[]>(new Error(purgeCode, "purged"), new DeliveryResult<byte[]?, byte[]>());
        };

        var blockedChanged = false;
        using var stopCts = new CancellationTokenSource();
        var worker = new PartitionWorker(
            tp,
            "kafka",
            "orders",
            (_, _) => throw new InvalidOperationException("boom"),
            () => producer,
            admin,
            gate,
            createTopics: true,
            TimeProvider.System,
            logger,
            p => consumer.Pause([p]),
            p => consumer.Resume([p]),
            tpo => consumer.Seek(tpo),
            (_, tpo) => consumer.StoreOffset(tpo),
            b => { if (b) blockedChanged = true; },
            transportStopToken: stopCts.Token);

        worker.OnAssigned();
        Assert.True(worker.TryAccept(CreateConsumeResult(offset: 11, messageId: "purged-msg")));
        await produceEntered.Task.WaitAsync(SafetyTimeout);

        // Truly stop while DLQ produce is in flight, then surface the purge error.
        worker.BeginStopping();
        stopCts.Cancel();
        releaseProduce.TrySetResult();
        await worker.WaitForInFlightAsync(SafetyTimeout);

        Assert.Equal(1, produceCalls);
        Assert.Empty(consumer.StoredOffsets);
        Assert.Empty(producer.Produced);
        Assert.False(blockedChanged);
        Assert.Contains(consumer.SeekedOffsets, s => s.TopicPartition == tp && s.Offset.Value == 11);
    }

    [Fact]
    public async Task DeadLetter_OversizedUnknownAsterHeader_ReducedCopyFits_OffsetStored()
    {
        const int maxMessageBytes = 4_521_984;
        var tp = new TopicPartition("orders", 0);
        var producer = new FakeKafkaProducerPort();
        var admin = new FakeKafkaAdminPort();
        var consumer = new FakeKafkaConsumerPort();
        var gate = new SemaphoreSlim(1, 1);
        var logger = new CapturingLogger<KafkaTransport>();

        var producedMessages = new List<(string Topic, Message<byte[]?, byte[]> Msg)>();
        producer.ProduceHandler = (topic, msg, _) =>
        {
            long wireSize = msg.Value.Length + (msg.Key?.Length ?? 0);
            if (msg.Headers is not null)
            {
                foreach (var h in msg.Headers)
                {
                    wireSize += Encoding.UTF8.GetByteCount(h.Key) + (h.GetValueBytes()?.Length ?? 0);
                }
            }

            if (wireSize > maxMessageBytes)
            {
                return Task.FromException<DeliveryResult<byte[]?, byte[]>>(
                    new ProduceException<byte[]?, byte[]>(new Error(ErrorCode.MsgSizeTooLarge, "too large"), new DeliveryResult<byte[]?, byte[]>()));
            }

            producedMessages.Add((topic, msg));
            return Task.FromResult(new DeliveryResult<byte[]?, byte[]>
            {
                Topic = topic,
                Partition = new Partition(0),
                Offset = new Offset(0),
                Status = PersistenceStatus.Persisted,
                Message = msg,
            });
        };

        var worker = new PartitionWorker(
            tp,
            "kafka",
            "orders",
            (_, _) => throw new InvalidOperationException("boom"),
            () => producer,
            admin,
            gate,
            createTopics: true,
            TimeProvider.System,
            logger,
            p => consumer.Pause([p]),
            p => consumer.Resume([p]),
            tpo => consumer.Seek(tpo),
            (_, tpo) => consumer.StoreOffset(tpo),
            _ => { },
            maxMessageBytes: maxMessageBytes);

        var poisonRecord = CreateConsumeResult(offset: 6, messageId: "poison-hdr", body: new byte[1024]);
        var largeUnknownHeader = new byte[maxMessageBytes - 300];
        Array.Fill(largeUnknownHeader, (byte)'x');
        poisonRecord.Message!.Headers.Add("aster-x", largeUnknownHeader);
        poisonRecord.Message.Headers.Add(KafkaEnvelopeMapper.HeaderTraceState, "trace-extra"u8.ToArray());

        worker.OnAssigned();
        Assert.True(worker.TryAccept(poisonRecord));
        await worker.WaitForInFlightAsync(SafetyTimeout);

        var reduced = Assert.Single(producedMessages);
        Assert.Equal("orders.dead-letter", reduced.Topic);
        Assert.Empty(reduced.Msg.Value);
        Assert.False(reduced.Msg.Headers.TryGetLastBytes("aster-x", out _));
        Assert.False(reduced.Msg.Headers.TryGetLastBytes(KafkaEnvelopeMapper.HeaderTraceState, out _));
        Assert.True(reduced.Msg.Headers.TryGetLastBytes(AsterHeaders.DeadLetterBodyDropped, out _));
        Assert.Equal(PartitionWorkerState.Idle, worker.State);
        Assert.False(worker.IsBlocked);

        var stored = Assert.Single(consumer.StoredOffsets);
        Assert.Equal(7L, stored.Offset.Value);
    }

    [Fact]
    public async Task Requeue_SkipsBodyDroppedRecord_KeepsInDlq_RequeuesNormalRecords()
    {
        var ports = new FakeKafkaPortFactory();
        var dlqTp = new TopicPartition("orders.dead-letter", 0);
        ports.DefaultAdmin.ExistingTopics["orders"] = FakeKafkaAdminPort.CreateHealthyDescription("orders", 1);
        ports.DefaultAdmin.ExistingTopics["orders.dead-letter"] = FakeKafkaAdminPort.CreateHealthyDescription("orders.dead-letter", 1);
        ports.DefaultAdmin.ExistingTopics["aster.orders.created.v1"] = FakeKafkaAdminPort.CreateHealthyDescription("aster.orders.created.v1", 1);

        static ConsumeResult<byte[]?, byte[]> MakeDlqRecord(long offset, string messageId, byte[] body, bool bodyDropped)
        {
            var cr = CreateConsumeResult(topic: "orders.dead-letter", offset: offset, messageId: messageId, body: body);
            cr.Message!.Headers.Add(AsterHeaders.DeadLetterReason, "consumer-faulted"u8.ToArray());
            if (bodyDropped)
            {
                cr.Message.Headers.Add(AsterHeaders.DeadLetterBodyDropped, "true"u8.ToArray());
            }

            return cr;
        }

        var adminConsumersCreated = 0;
        var requeueAdminConsumer = new FakeKafkaConsumerPort
        {
            WatermarkHandler = (_, _) => new WatermarkOffsets(new Offset(0), new Offset(3)),
        };
        requeueAdminConsumer.Enqueue(MakeDlqRecord(0, "ok-1", "{\"n\":1}"u8.ToArray(), bodyDropped: false));
        requeueAdminConsumer.Enqueue(MakeDlqRecord(1, "dropped-1", [], bodyDropped: true));
        requeueAdminConsumer.Enqueue(MakeDlqRecord(2, "ok-2", "{\"n\":2}"u8.ToArray(), bodyDropped: false));

        var droppedOnlyRequeueConsumer = new FakeKafkaConsumerPort
        {
            WatermarkHandler = (_, _) => new WatermarkOffsets(new Offset(0), new Offset(1)),
        };
        droppedOnlyRequeueConsumer.Enqueue(MakeDlqRecord(0, "dropped-only", [], bodyDropped: true));

        var inspectConsumer = new FakeKafkaConsumerPort
        {
            WatermarkHandler = (_, _) => new WatermarkOffsets(new Offset(0), new Offset(1)),
        };
        inspectConsumer.Enqueue(MakeDlqRecord(0, "dropped-only", [], bodyDropped: true));

        ports.ConsumerFactory = (_, _, _, _, _, _, _) =>
        {
            var idx = Interlocked.Increment(ref adminConsumersCreated);
            return idx switch
            {
                1 => requeueAdminConsumer,
                2 => droppedOnlyRequeueConsumer,
                _ => inspectConsumer,
            };
        };

        await using var transport = new KafkaTransport().BootstrapServers("127.0.0.1:9092");
        transport.PortFactory = ports;
        transport.ConsumerGroupPrefix = "svc.";
        await transport.Start("kafka");
        await transport.Provisioner.Provision(new EndpointDefinition("orders", "kafka", [new MessageContractId("orders.created", 1)], null, 1, null));

        // Mixed DLQ: skips body-dropped offset 1, requeues ok-1 and ok-2.
        var requeuedCount = await transport.Requeue("orders", 10);
        Assert.Equal(2, requeuedCount);

        var producedIds = ports.DefaultProducer.Produced
            .Select(p =>
            {
                Assert.Equal("orders", p.Topic);
                p.Message.Headers.TryGetLastBytes(KafkaEnvelopeMapper.HeaderMessageId, out var idBytes);
                return Encoding.UTF8.GetString(idBytes);
            })
            .ToArray();
        Assert.Equal(["ok-1", "ok-2"], producedIds);

        // Body-dropped-only DLQ: skips it without pushing empty message, returns 0, does not commit past it, Inspect still sees it.
        var count2 = await transport.Requeue("orders", 10);
        Assert.Equal(0, count2);
        Assert.Equal(2, ports.DefaultProducer.Produced.Count);
        Assert.Empty(droppedOnlyRequeueConsumer.CommittedOffsetsList);

        var inspected = await transport.Inspect("orders", 10);
        var kept = Assert.Single(inspected);
        Assert.Equal("dropped-only", kept.MessageId);

        _ = dlqTp;
        await transport.Stop();
    }

    [Fact]
    public async Task Send_TopicCheck_NegativeCacheOneSecond_ViaFakeTime()
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 11, 30, 12, 0, 0, TimeSpan.Zero));
        var ports = new FakeKafkaPortFactory();
        await using var transport = new KafkaTransport().BootstrapServers("127.0.0.1:9092");
        transport.PortFactory = ports;
        transport.TimeProvider = fakeTime;
        transport.ConsumerGroupPrefix = "svc.";
        await transport.Start("kafka");

        var env = CreateConsumeResult().Message is var _
            ? new MessageEnvelope("m-1", "orders.created", 1, "application/json", fakeTime.GetUtcNow(), null, null, null, null, null, new Dictionary<string, string>(), "{}"u8.ToArray())
            : throw new InvalidOperationException();

        var res1 = await transport.Publisher.Send(env, "missing-ep");
        Assert.False(res1.Routed);
        Assert.Equal(1, ports.DefaultAdmin.DescribeTopicsCalls);

        // Within 1 s negative cache: DescribeTopicsAsync must NOT be called again.
        fakeTime.Advance(TimeSpan.FromMilliseconds(999));
        var res2 = await transport.Publisher.Send(env, "missing-ep");
        Assert.False(res2.Routed);
        Assert.Equal(1, ports.DefaultAdmin.DescribeTopicsCalls);

        // Past 1 s TTL: DescribeTopicsAsync IS called again (and now topic exists!).
        fakeTime.Advance(TimeSpan.FromMilliseconds(1));
        ports.DefaultAdmin.ExistingTopics["missing-ep"] = FakeKafkaAdminPort.CreateHealthyDescription("missing-ep", 3);
        var res3 = await transport.Publisher.Send(env, "missing-ep");
        Assert.True(res3.Routed);
        Assert.True(res3.Confirmed);
        Assert.Equal(2, ports.DefaultAdmin.DescribeTopicsCalls);

        await transport.Stop();
    }

    [Fact]
    public async Task Send_TopicCheck_PositiveCacheFiveMinutes_ViaFakeTime()
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 11, 30, 12, 0, 0, TimeSpan.Zero));
        var ports = new FakeKafkaPortFactory();
        ports.DefaultAdmin.ExistingTopics["dest-ep"] = FakeKafkaAdminPort.CreateHealthyDescription("dest-ep", 3);

        await using var transport = new KafkaTransport().BootstrapServers("127.0.0.1:9092");
        transport.PortFactory = ports;
        transport.TimeProvider = fakeTime;
        transport.ConsumerGroupPrefix = "svc.";
        await transport.Start("kafka");

        var env = new MessageEnvelope("m-1", "orders.created", 1, "application/json", fakeTime.GetUtcNow(), null, null, null, null, null, new Dictionary<string, string>(), "{}"u8.ToArray());

        Assert.True((await transport.Publisher.Send(env, "dest-ep")).Routed);
        Assert.Equal(1, ports.DefaultAdmin.DescribeTopicsCalls);

        fakeTime.Advance(TimeSpan.FromMinutes(4).Add(TimeSpan.FromSeconds(59)));
        Assert.True((await transport.Publisher.Send(env, "dest-ep")).Routed);
        Assert.Equal(1, ports.DefaultAdmin.DescribeTopicsCalls);

        fakeTime.Advance(TimeSpan.FromSeconds(1));
        Assert.True((await transport.Publisher.Send(env, "dest-ep")).Routed);
        Assert.Equal(2, ports.DefaultAdmin.DescribeTopicsCalls);

        await transport.Stop();
    }

    [Fact]
    public async Task Health_Probe_TracksMetadataStalenessAndErrors_ViaFakeTime()
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 11, 30, 12, 0, 0, TimeSpan.Zero));
        var ports = new FakeKafkaPortFactory();

        await using var transport = new KafkaTransport().BootstrapServers("127.0.0.1:9092");
        transport.PortFactory = ports;
        transport.TimeProvider = fakeTime;
        transport.ConsumerGroupPrefix = "svc.";
        transport.HealthInterval = TimeSpan.FromSeconds(10);

        Assert.Equal(TransportHealthStatus.Unhealthy, transport.GetHealth().Status);

        await transport.Start("kafka");
        Assert.Equal(TransportHealthStatus.Healthy, transport.GetHealth().Status);

        // Stop refreshing metadata on subsequent health probes so advancing past 2 * HealthInterval tests staleness deterministically.
        ports.DefaultAdmin.GetMetadataAllHandler = _ => throw new KafkaException(new Error(ErrorCode.Local_Transport, "metadata stalled"));

        // Advance past 2 * HealthInterval without any fresh metadata success -> Degraded
        fakeTime.Advance(TimeSpan.FromSeconds(21));
        Assert.Equal(TransportHealthStatus.Degraded, transport.GetHealth().Status);

        // Non-fatal error -> Degraded
        ports.LastProducerErrorHandler!(new Error(ErrorCode.Local_Transport, "transient"));
        Assert.Equal(TransportHealthStatus.Degraded, transport.GetHealth().Status);

        // Fatal error -> Unhealthy
        ports.LastProducerErrorHandler!(new Error(ErrorCode.Local_Fatal, "fatal", isFatal: true));
        Assert.Equal(TransportHealthStatus.Unhealthy, transport.GetHealth().Status);

        await transport.Stop();
        Assert.Equal(TransportHealthStatus.Unhealthy, transport.GetHealth().Status);
    }

    [Fact]
    public async Task LogPrivacyTests_Kafka_SentinelNeverLeaks()
    {
        var logger = new CapturingLogger<KafkaTransport>();
        var ports = new FakeKafkaPortFactory();

        await using var transport = new KafkaTransport(logger)
            .BootstrapServers("127.0.0.1:9092")
            .ConfigureSecurity(o =>
            {
                o.Protocol = KafkaSecurityProtocol.SaslPlaintext;
                o.SaslMechanism = KafkaSaslMechanism.Plain;
                o.SaslUsername = "aster-user";
                o.SaslPasswordProvider = () => Sentinel;
                o.AllowPlaintextCredentials = true;
            });
        transport.PortFactory = ports;
        transport.ConsumerGroupPrefix = "svc.";
        await transport.Start("kafka");

        // Emit synthetic librdkafka log lines containing the secret sentinel -> must be dropped.
        ports.LastProducerLogHandler!(new LogMessage("p", SyslogLevel.Error, "CONF", $"sasl.password={Sentinel}"));
        ports.LastProducerErrorHandler!(new Error(ErrorCode.Local_Authentication, $"auth failed for {Sentinel}"));

        // Deliver a message whose payload, user header, TenantId and PartitionKey contain the sentinel and fault.
        var contract = new MessageContractId("orders.created", 1);
        var ep = new EndpointDefinition("orders", "kafka", [contract], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var handled = NewTcs();
        await using var consumer = transport.CreateConsumer(ep, (_, _) =>
        {
            handled.TrySetResult();
            throw new InvalidOperationException($"consumer threw with {Sentinel}");
        });
        await consumer.Start();

        var sensitiveEnv = CreateConsumeResult(
            messageId: "privacy-1",
            body: Encoding.UTF8.GetBytes($"{{\"secret\":\"{Sentinel}\"}}"),
            tenantId: Sentinel,
            partitionKey: Sentinel,
            headers: new Dictionary<string, string>(StringComparer.Ordinal) { ["x-custom"] = Sentinel });

        ports.DefaultConsumer.TriggerAssigned(new TopicPartition("orders", 0));
        ports.DefaultConsumer.Enqueue(sensitiveEnv);
        await handled.Task.WaitAsync(SafetyTimeout);
        await ports.DefaultConsumer.WaitForStoredOffsetAsync(SafetyTimeout);

        // Positive control: confirm logger actually captured Kafka entries (startup, DLQ, error).
        Assert.NotEmpty(logger.Entries);

        foreach (var entry in logger.Entries)
        {
            Assert.DoesNotContain(Sentinel, entry.Message, StringComparison.Ordinal);
            Assert.DoesNotContain(Sentinel, entry.StateText ?? string.Empty, StringComparison.Ordinal);
            foreach (var scope in entry.Scopes)
            {
                Assert.DoesNotContain(Sentinel, scope, StringComparison.Ordinal);
            }

            if (entry.Exception is not null)
            {
                Assert.DoesNotContain(Sentinel, entry.Exception.ToString(), StringComparison.Ordinal);
            }
        }

        // Verify DeadLetterMessageInfo produced by Inspect also contains no sentinel.
        var dlqItem = Assert.Single(ports.DefaultProducer.Produced);
        var dlqInfo = KafkaEnvelopeMapper.ToDeadLetterMessageInfo(new ConsumeResult<byte[]?, byte[]>
        {
            Topic = dlqItem.Topic,
            Partition = 0,
            Offset = 0,
            Message = dlqItem.Message,
        });
        Assert.Equal("privacy-1", dlqInfo.MessageId);
        Assert.DoesNotContain(Sentinel, dlqInfo.ToString(), StringComparison.Ordinal);

        await transport.Stop();
    }

    [Theory]
    [InlineData(10_000_000L)]
    [InlineData(1_000_000_000L)]
    [InlineData(2_500_000_000L)]
    public void TimerObservingTimeProvider_DelegatesTimestampFrequency_FromInnerProvider(long frequencyHz)
    {
        var inner = new HighFrequencyTimeProvider(frequencyHz);
        var wrapper = new TimerObservingTimeProvider(inner);

        Assert.Equal(inner.TimestampFrequency, wrapper.TimestampFrequency);
        var start = wrapper.GetTimestamp();
        inner.Advance(TimeSpan.FromMilliseconds(25));
        var end = wrapper.GetTimestamp();
        Assert.Equal(TimeSpan.FromMilliseconds(25), wrapper.GetElapsedTime(start, end));
    }

    private sealed class HighFrequencyTimeProvider(long frequencyHz) : TimeProvider
    {
        private readonly long _frequencyHz = frequencyHz;
        private long _timestamp = frequencyHz;
        private DateTimeOffset _utcNow = new(2026, 12, 8, 12, 0, 0, TimeSpan.Zero);

        public override long TimestampFrequency => _frequencyHz;

        public override long GetTimestamp() => _timestamp;

        public override DateTimeOffset GetUtcNow() => _utcNow;

        public void Advance(TimeSpan delta)
        {
            _utcNow += delta;
            _timestamp += checked((long)((Int128)delta.Ticks * _frequencyHz / TimeSpan.TicksPerSecond));
        }
    }
}
