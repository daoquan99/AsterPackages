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

    private sealed class TimerObservingTimeProvider(FakeTimeProvider inner) : TimeProvider
    {
        private readonly ConcurrentQueue<TaskCompletionSource<TimeSpan>> _waiters = new();
        public List<TimeSpan> ArmedDueTimes { get; } = [];

        public override DateTimeOffset GetUtcNow() => inner.GetUtcNow();

        public override long GetTimestamp() => inner.GetTimestamp();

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
            producer,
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
            producer,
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
            producer,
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
            producer,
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
        producer.ProduceHandler = (_, _, _) =>
        {
            Interlocked.Increment(ref produceCalls);
            return Task.FromException<DeliveryResult<byte[]?, byte[]>>(
                new ProduceException<byte[]?, byte[]>(new Error(purgeCode, "purged"), new DeliveryResult<byte[]?, byte[]>()));
        };

        var blockedChanged = false;
        var worker = new PartitionWorker(
            tp,
            "kafka",
            "orders",
            (_, _) => throw new InvalidOperationException("boom"),
            producer,
            admin,
            gate,
            createTopics: true,
            TimeProvider.System,
            logger,
            p => consumer.Pause([p]),
            p => consumer.Resume([p]),
            tpo => consumer.Seek(tpo),
            (_, tpo) => consumer.StoreOffset(tpo),
            b => { if (b) blockedChanged = true; });

        worker.OnAssigned();
        Assert.True(worker.TryAccept(CreateConsumeResult(offset: 11, messageId: "purged-msg")));
        await worker.WaitForInFlightAsync(SafetyTimeout);

        Assert.Equal(1, produceCalls);
        Assert.Empty(consumer.StoredOffsets);
        Assert.Empty(producer.Produced);
        Assert.False(blockedChanged);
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
}
