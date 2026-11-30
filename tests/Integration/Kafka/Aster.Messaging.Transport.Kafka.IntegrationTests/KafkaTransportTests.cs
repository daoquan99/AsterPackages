using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using Confluent.Kafka;
using Confluent.Kafka.Admin;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Aster.Messaging.Transport.Kafka.IntegrationTests;

[Collection(KafkaSharedFixtures.Name)]
public sealed class KafkaTransportTests(KafkaSharedContainerFixture fixture) : IAsyncLifetime
{
    private const string Sentinel = "ASTER-SECRET-SENTINEL";

    [AsterMessage("orders.it-event", 1)]
    public sealed record TestOrderEvent(string OrderId, int Sequence);

    private sealed class TestOrderConsumerState
    {
        public ConcurrentQueue<ConsumeContext<TestOrderEvent>> Received { get; } = new();
        public TaskCompletionSource<ConsumeContext<TestOrderEvent>> FirstReceived { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);
        public Func<ConsumeContext<TestOrderEvent>, Task>? Handler { get; set; }
    }

    private sealed class TestOrderConsumer(TestOrderConsumerState state) : IConsumer<TestOrderEvent>
    {
        public async Task Consume(ConsumeContext<TestOrderEvent> context)
        {
            state.Received.Enqueue(context);
            state.FirstReceived.TrySetResult(context);
            if (state.Handler is not null)
            {
                await state.Handler(context);
            }
        }
    }

    private sealed class CapturingLoggerProvider(CapturingLogger<KafkaTransport> target) : ILoggerProvider, ISupportExternalScope
    {
        private readonly CapturingLogger<KafkaTransport> _target = target;

        public ILogger CreateLogger(string categoryName) => _target;

        public void SetScopeProvider(IExternalScopeProvider scopeProvider)
        {
            _ = scopeProvider;
        }

        public void Dispose()
        {
        }
    }

    public Task InitializeAsync() => Task.CompletedTask;

    public async Task DisposeAsync() => await fixture.DeleteAllNonInternalTopicsAsync();

    [Fact]
    public async Task Ordering_SamePartitionKey_PreservedWithConcurrency4()
    {
        await using var transport = fixture.CreateTransport(defaultPartitionCount: 4);
        await transport.Start("kafka");

        var ep = new EndpointDefinition("ord-keyed", "kafka", [new MessageContractId("ord.evt", 1)], null, ConcurrentMessageLimit: 4, null);
        await transport.Provisioner.Provision(ep);

        var seqAlpha = new ConcurrentQueue<int>();
        var seqBeta = new ConcurrentQueue<int>();
        var total = 0;
        var allDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var consumer = transport.CreateConsumer(ep, async (msg, _) =>
        {
            await Task.Yield();
            var seq = int.Parse(Encoding.UTF8.GetString(msg.Envelope.Body.Span), System.Globalization.CultureInfo.InvariantCulture);
            if (msg.Envelope.PartitionKey == "alpha")
            {
                seqAlpha.Enqueue(seq);
            }
            else
            {
                seqBeta.Enqueue(seq);
            }

            if (Interlocked.Increment(ref total) == 20)
            {
                allDone.TrySetResult();
            }
        });
        await consumer.Start();

        for (var i = 0; i < 10; i++)
        {
            var e1 = CreateEnvelope($"a-{i}", "ord.evt", 1, Encoding.UTF8.GetBytes(i.ToString(System.Globalization.CultureInfo.InvariantCulture)), partitionKey: "alpha");
            var e2 = CreateEnvelope($"b-{i}", "ord.evt", 1, Encoding.UTF8.GetBytes(i.ToString(System.Globalization.CultureInfo.InvariantCulture)), partitionKey: "beta");
            Assert.True((await transport.Publisher.Send(e1, "ord-keyed")).Confirmed);
            Assert.True((await transport.Publisher.Send(e2, "ord-keyed")).Confirmed);
        }

        await allDone.Task.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout);

        Assert.Equal(Enumerable.Range(0, 10), seqAlpha.ToArray());
        Assert.Equal(Enumerable.Range(0, 10), seqBeta.ToArray());
        await transport.Stop();
    }

    [Fact]
    public async Task Publish_FanOut_TwoGroupsReceive_And_NoSubscriber_Succeeds()
    {
        await using var t1 = fixture.CreateTransport(defaultPartitionCount: 2);
        await using var t2 = fixture.CreateTransport(defaultPartitionCount: 2);
        await t1.Start("kafka");
        await t2.Start("kafka");

        var contract = new MessageContractId("fan.evt", 1);
        var ep1 = new EndpointDefinition("fan-sub-1", "kafka", [contract], null, 1, null);
        var ep2 = new EndpointDefinition("fan-sub-2", "kafka", [contract], null, 1, null);
        await t1.Provisioner.Provision(ep1);
        await t2.Provisioner.Provision(ep2);

        var got1 = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var got2 = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var c1 = t1.CreateConsumer(ep1, (m, _) => { got1.TrySetResult(m.Envelope.MessageId); return Task.CompletedTask; });
        await using var c2 = t2.CreateConsumer(ep2, (m, _) => { got2.TrySetResult(m.Envelope.MessageId); return Task.CompletedTask; });
        await c1.Start();
        await c2.Start();

        var fanMsg = CreateEnvelope("fan-msg-1", "fan.evt", 1);
        var pubResult = await t1.Publisher.Publish(fanMsg);
        Assert.True(pubResult.Confirmed);
        Assert.True(pubResult.Routed);

        Assert.Equal("fan-msg-1", await got1.Task.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout));
        Assert.Equal("fan-msg-1", await got2.Task.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout));

        // Publish event with zero subscribers must also succeed and auto-create contract topic.
        var lonelyMsg = CreateEnvelope("lonely-1", "lonely.evt", 1);
        var lonelyRes = await t1.Publisher.Publish(lonelyMsg);
        Assert.True(lonelyRes.Confirmed);
        Assert.True(lonelyRes.Routed);

        await t1.Stop();
        await t2.Stop();
    }

    [Fact]
    public async Task Send_UnknownTopic_RoutedFalse_NoProduce_And_NotCreated()
    {
        await using var transport = fixture.CreateTransport();
        await transport.Start("kafka");

        var missingTopic = $"unknown-dest-{Guid.NewGuid():N}";
        var env = CreateEnvelope("m-send-miss", "ord.evt", 1);
        var res = await transport.Publisher.Send(env, missingTopic);

        Assert.False(res.Routed);
        Assert.False(res.Confirmed);

        using var admin = fixture.CreateAdminClient();
        var meta = admin.GetMetadata(missingTopic, TimeSpan.FromSeconds(5));
        var topicMeta = meta.Topics.FirstOrDefault(t => string.Equals(t.Topic, missingTopic, StringComparison.Ordinal));
        Assert.True(topicMeta is null || topicMeta.Error.Code == ErrorCode.UnknownTopicOrPart);

        await transport.Stop();
    }

    [Fact]
    public async Task Provision_CreateTopicsFalse_And_SmallerMaxMessageBytes_Warns2410()
    {
        var logger = new CapturingLogger<KafkaTransport>();
        await using var tNoCreate = fixture.CreateTransport(t => t.CreateTopics = false);
        await tNoCreate.Start("kafka");

        var contract = new MessageContractId("pre.evt", 1);
        var missingEp = new EndpointDefinition("missing-pre", "kafka", [contract], null, 1, null);
        await Assert.ThrowsAsync<MessagingConfigurationException>(() => tNoCreate.Provisioner.Provision(missingEp));
        await tNoCreate.Stop();

        // Pre-create topics with smaller max.message.bytes (1 MiB) and Provision with CreateTopics=false.
        using (var admin = fixture.CreateAdminClient())
        {
            var cfg = new Dictionary<string, string> { ["max.message.bytes"] = "1048576" };
            await admin.CreateTopicsAsync(
            [
                new TopicSpecification { Name = "pre-ep", NumPartitions = 2, ReplicationFactor = 1, Configs = cfg },
                new TopicSpecification { Name = "pre-ep.dead-letter", NumPartitions = 2, ReplicationFactor = 1, Configs = cfg },
                new TopicSpecification { Name = "aster.pre.evt.v1", NumPartitions = 2, ReplicationFactor = 1, Configs = cfg },
            ]);
        }

        await using var tExisting = fixture.CreateTransport(t => t.CreateTopics = false, logger: logger);
        await tExisting.Start("kafka");
        await tExisting.Provisioner.Provision(new EndpointDefinition("pre-ep", "kafka", [contract], null, 1, null));

        Assert.Contains(logger.Entries, e => e.EventId.Id == 2410 && e.Level == LogLevel.Warning);
        await tExisting.Stop();
    }

    [Fact]
    public async Task DeadLetter_TopicHasReasonHeaders_OffsetCommittedOnlyAfterDlqAck()
    {
        var logger = new CapturingLogger<KafkaTransport>();
        var hooks = new KafkaTestHooks();
        var beforeDlqCalled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseDlq = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var committedObserved = new TaskCompletionSource<IReadOnlyList<(string Topic, int Partition, long Offset)>>(
            TaskCreationOptions.RunContinuationsAsynchronously);

        // The hook blocks the dead-letter produce so the "before DLQ ack" window can be inspected on the broker.
        hooks.BeforeDeadLetterProduce = async () =>
        {
            beforeDlqCalled.TrySetResult();
            await releaseDlq.Task.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout);
        };
        hooks.OnOffsetsCommitted = committed =>
        {
            if (committed.Count > 0)
            {
                committedObserved.TrySetResult(committed);
            }
        };

        await using var transport = fixture.CreateTransport(
            t =>
            {
                t.CommitInterval = TimeSpan.FromSeconds(30);
                t.TestHooks = hooks;
            },
            logger: logger,
            defaultPartitionCount: 1);

        await transport.Start("kafka");
        var epName = "dlq-hdr-ep";
        var ep = new EndpointDefinition(epName, "kafka", [new MessageContractId("dlq.evt", 1)], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var dlqTopic = $"{epName}.dead-letter";
        await using var consumer = transport.CreateConsumer(ep, (_, _) => throw new InvalidOperationException($"failure-detail {Sentinel}"));
        await consumer.Start();

        await transport.Publisher.Send(CreateEnvelope("dlq-msg-1", "dlq.evt", 1), epName);

        await beforeDlqCalled.Task.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout);

        // DLQ produce is held: an explicit commit now must not move the group's committed offset past the failed record.
        await transport.CommitNow();
        Assert.False(committedObserved.Task.IsCompleted);
        Assert.True(await ReadCommittedOffsetAsync($"{transport.ConsumerGroupPrefix}{epName}", epName, 0) < 1);

        releaseDlq.TrySetResult();

        // Wait deterministically until DLQ record appears on dlqTopic, then commit stored offset.
        ConsumeResult<byte[]?, byte[]>? dlqRecord = null;
        await KafkaSharedContainerFixture.WaitUntilAsync(
            () => (dlqRecord = TryReadSingleRecord(dlqTopic)) is not null,
            KafkaSharedContainerFixture.SafetyTimeout,
            "Dead-letter record did not arrive on Kafka DLQ topic.");

        await transport.CommitNow();
        var committed = await committedObserved.Task.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout);
        Assert.Contains(committed, c => c.Topic == epName && c.Partition == 0 && c.Offset == 1);
        Assert.Equal(1, await ReadCommittedOffsetAsync($"{transport.ConsumerGroupPrefix}{epName}", epName, 0));

        var headers = dlqRecord!.Message!.Headers;
        Assert.Equal("consumer-faulted", ReadHeader(headers, AsterHeaders.DeadLetterReason));
        Assert.Equal(typeof(InvalidOperationException).FullName, ReadHeader(headers, AsterHeaders.ExceptionType));
        Assert.Equal(epName, ReadHeader(headers, AsterHeaders.OriginalEndpoint));
        Assert.Equal(epName, ReadHeader(headers, KafkaEnvelopeMapper.HeaderOriginalTopic));
        Assert.Equal("0", ReadHeader(headers, KafkaEnvelopeMapper.HeaderOriginalPartition));
        Assert.Equal("0", ReadHeader(headers, KafkaEnvelopeMapper.HeaderOriginalOffset));

        // Exception message sentinel must NOT appear in DLQ headers.
        foreach (var h in headers)
        {
            var val = h.GetValueBytes();
            if (val is not null)
            {
                Assert.DoesNotContain(Sentinel, Encoding.UTF8.GetString(val), StringComparison.Ordinal);
            }
        }

        await transport.Stop();
    }

    [Fact]
    public async Task DeadLetter_CopyTooLarge_ReducedCopy_BodyDroppedHeader_OffsetStored()
    {
        var epName = "dlq-reduced-ep";
        var dlqTopic = $"{epName}.dead-letter";
        using (var admin = fixture.CreateAdminClient())
        {
            await admin.CreateTopicsAsync(
            [
                new TopicSpecification
                {
                    Name = epName,
                    NumPartitions = 1,
                    ReplicationFactor = 1,
                    Configs = new Dictionary<string, string> { ["max.message.bytes"] = "1048576" },
                },
                new TopicSpecification
                {
                    Name = dlqTopic,
                    NumPartitions = 1,
                    ReplicationFactor = 1,
                    Configs = new Dictionary<string, string> { ["max.message.bytes"] = "1024" },
                },
                new TopicSpecification
                {
                    Name = "aster.big.evt.v1",
                    NumPartitions = 1,
                    ReplicationFactor = 1,
                    Configs = new Dictionary<string, string> { ["max.message.bytes"] = "1048576" },
                },
            ]);
        }

        var hooks = new KafkaTestHooks();
        var committedTcs = new TaskCompletionSource<IReadOnlyList<(string Topic, int Partition, long Offset)>>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        hooks.OnOffsetsCommitted = items =>
        {
            if (items.Count > 0)
            {
                committedTcs.TrySetResult(items);
            }
        };

        await using var transport = fixture.CreateTransport(
            t =>
            {
                t.CommitInterval = TimeSpan.FromMilliseconds(200);
                t.TestHooks = hooks;
            },
            defaultPartitionCount: 1);

        await transport.Start("kafka");
        var ep = new EndpointDefinition(epName, "kafka", [new MessageContractId("big.evt", 1)], null, 1, null);
        await transport.Provisioner.Provision(ep);

        await using var consumer = transport.CreateConsumer(ep, (_, _) => throw new InvalidOperationException("too-big-boom"));
        await consumer.Start();

        var largePayload = new byte[12_000];
        Array.Fill(largePayload, (byte)'A');
        await transport.Publisher.Send(CreateEnvelope("reduced-1", "big.evt", 1, largePayload), epName);

        ConsumeResult<byte[]?, byte[]>? dlqRecord = null;
        await KafkaSharedContainerFixture.WaitUntilAsync(
            () => (dlqRecord = TryReadSingleRecord(dlqTopic)) is not null,
            KafkaSharedContainerFixture.SafetyTimeout,
            "Reduced dead-letter record did not appear.");

        var committed = await committedTcs.Task.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout);
        Assert.Contains(committed, c => c.Topic == epName && c.Offset == 1);

        Assert.Empty(dlqRecord!.Message!.Value);
        Assert.Equal("true", ReadHeader(dlqRecord.Message.Headers, AsterHeaders.DeadLetterBodyDropped));
        Assert.Equal(epName, ReadHeader(dlqRecord.Message.Headers, KafkaEnvelopeMapper.HeaderOriginalTopic));
        Assert.Equal("0", ReadHeader(dlqRecord.Message.Headers, KafkaEnvelopeMapper.HeaderOriginalPartition));
        Assert.Equal("0", ReadHeader(dlqRecord.Message.Headers, KafkaEnvelopeMapper.HeaderOriginalOffset));

        await transport.Stop();
    }

    [Fact]
    public async Task DeadLetterProduceFails_NoHandlerReinvocation_NoOffsetCommit()
    {
        // A real single broker cannot be made to reject acks=all reliably (cp-kafka 7.9 persists even with
        // min.insync.replicas > RF), so the transient DLQ produce error is injected deterministically through the hook:
        // attempts 1-2 fail with NotEnoughReplicas (transient per §R2 N2), attempt 3 proceeds to the real broker.
        var epName = $"dlq-retry-{Guid.NewGuid():N}";
        var dlqAttempts = 0;
        var secondAttemptObserved = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseThirdAttempt = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var committedOne = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var hooks = new KafkaTestHooks
        {
            BeforeDeadLetterProduce = async () =>
            {
                var attempt = Interlocked.Increment(ref dlqAttempts);
                if (attempt == 2)
                {
                    secondAttemptObserved.TrySetResult();
                }

                if (attempt <= 2)
                {
                    throw new KafkaException(new Error(ErrorCode.NotEnoughReplicas, "injected"));
                }

                await releaseThirdAttempt.Task.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout);
            },
            OnOffsetsCommitted = items =>
            {
                if (items.Any(i => i.Topic == epName && i.Offset == 1))
                {
                    committedOne.TrySetResult();
                }
            },
        };

        var logger = new CapturingLogger<KafkaTransport>();
        await using var transport = fixture.CreateTransport(
            t =>
            {
                t.CommitInterval = TimeSpan.FromMilliseconds(150);
                t.TestHooks = hooks;
            },
            logger: logger,
            defaultPartitionCount: 1);

        await transport.Start("kafka");
        var ep = new EndpointDefinition(epName, "kafka", [new MessageContractId("dlqf.evt", 1)], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var handlerCalls = 0;
        await using var consumer = transport.CreateConsumer(ep, (_, _) =>
        {
            Interlocked.Increment(ref handlerCalls);
            throw new InvalidOperationException("fault-for-transient-dlq");
        });
        await consumer.Start();

        await transport.Publisher.Send(CreateEnvelope("dlq-transient-1", "dlqf.evt", 1), epName);

        // Two failed DLQ attempts (1 s transient backoff between them): handler ran once, no offset committed.
        await secondAttemptObserved.Task.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout);
        Assert.Equal(1, Volatile.Read(ref handlerCalls));
        await transport.CommitNow();
        Assert.True(await ReadCommittedOffsetAsync($"{transport.ConsumerGroupPrefix}{epName}", epName, 0) < 1);
        Assert.Empty(TryReadAllRecords($"{epName}.dead-letter"));
        Assert.Contains(logger.Entries, e => e.EventId.Id == 2408 && e.Level == LogLevel.Warning);

        // Third attempt reaches the broker: full copy persisted, then (and only then) offset 1 is committed.
        releaseThirdAttempt.TrySetResult();
        await committedOne.Task.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout);
        var dlq = Assert.Single(TryReadAllRecords($"{epName}.dead-letter"));
        Assert.Equal("consumer-faulted", ReadHeader(dlq.Message!.Headers, AsterHeaders.DeadLetterReason));
        Assert.Equal(1, Volatile.Read(ref handlerCalls));
        Assert.Equal(3, Volatile.Read(ref dlqAttempts));

        await transport.Stop();
    }

    [Fact]
    public async Task Rebalance_TwoPartitionsInFlight_RevokeWaits_NoUnfinishedOffsetCommitted()
    {
        var epName = "reb-ep";
        using (var admin = fixture.CreateAdminClient())
        {
            await admin.CreateTopicsAsync(
            [
                new TopicSpecification { Name = epName, NumPartitions = 2, ReplicationFactor = 1 },
                new TopicSpecification { Name = $"{epName}.dead-letter", NumPartitions = 2, ReplicationFactor = 1 },
                new TopicSpecification { Name = "aster.reb.evt.v1", NumPartitions = 2, ReplicationFactor = 1 },
            ]);
        }

        var groupPrefix = $"reb.{Guid.NewGuid():N}.";
        var assignedCount = 0;
        var bothAssigned = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var revokedTcs = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var committedDuringHold = new ConcurrentQueue<(string Topic, int Partition, long Offset)>();

        var hooks1 = new KafkaTestHooks
        {
            OnRebalance = evt =>
            {
                if (evt.Kind == "assigned")
                {
                    assignedCount += evt.Partitions.Count;
                    if (assignedCount >= 2)
                    {
                        bothAssigned.TrySetResult();
                    }
                }
                else if (evt.Kind == "revoked" && evt.Partitions.Any(p => p.Topic == epName))
                {
                    revokedTcs.TrySetResult(evt.Partitions.First(p => p.Topic == epName).Partition);
                }
            },
            OnOffsetsCommitted = items =>
            {
                foreach (var item in items)
                {
                    committedDuringHold.Enqueue(item);
                }
            },
        };

        await using var t1 = fixture.CreateTransport(t =>
        {
            t.ConsumerGroupPrefix = groupPrefix;
            t.CommitInterval = TimeSpan.FromMilliseconds(200);
            t.TestHooks = hooks1;
        }, defaultPartitionCount: 2);
        await t1.Start("kafka");

        // No contracts: the group subscribes to the endpoint topic only, so the cooperative-sticky rebalance must move
        // exactly one of its two partitions (a contract-topic partition could otherwise be the one revoked).
        var ep = new EndpointDefinition(epName, "kafka", [], null, ConcurrentMessageLimit: 2, null);
        await t1.Provisioner.Provision(ep);

        var p0Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var p1Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseAll = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var c1 = t1.CreateConsumer(ep, async (msg, _) =>
        {
            if (msg.Envelope.MessageId == "p0-msg")
            {
                p0Entered.TrySetResult();
            }
            else
            {
                p1Entered.TrySetResult();
            }

            // Wait until revoke completes; throw SimulatedCrashException on the revoked partition so it remains unfinished!
            var revokedPartition = await revokedTcs.Task;
            var myPartition = msg.Envelope.MessageId == "p0-msg" ? 0 : 1;
            if (myPartition == revokedPartition)
            {
                throw new SimulatedCrashException("unfinished-on-revoke");
            }

            await releaseAll.Task;
        });
        await c1.Start();
        await bothAssigned.Task.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout);

        // Produce explicitly to partition 0 and partition 1 so both partitions have an in-flight message on C1.
        using (var rawProducer = new ProducerBuilder<byte[]?, byte[]>(new ProducerConfig { BootstrapServers = fixture.BootstrapServers, Acks = Acks.All }).Build())
        {
            await rawProducer.ProduceAsync(new TopicPartition(epName, 0), KafkaEnvelopeMapper.ToKafkaMessage(CreateEnvelope("p0-msg", "reb.evt", 1)));
            await rawProducer.ProduceAsync(new TopicPartition(epName, 1), KafkaEnvelopeMapper.ToKafkaMessage(CreateEnvelope("p1-msg", "reb.evt", 1)));
        }

        await p0Entered.Task.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout);
        await p1Entered.Task.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout);
        Assert.Empty(committedDuringHold);

        var c2Received = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var t2 = fixture.CreateTransport(t =>
        {
            t.ConsumerGroupPrefix = groupPrefix;
            t.CommitInterval = TimeSpan.FromMilliseconds(200);
        }, defaultPartitionCount: 2);
        await t2.Start("kafka");
        await t2.Provisioner.Provision(ep);
        await using var c2 = t2.CreateConsumer(ep, (msg, _) =>
        {
            c2Received.TrySetResult(msg.Envelope.MessageId);
            return Task.CompletedTask;
        });
        await c2.Start();

        var revokedPart = await revokedTcs.Task.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout);
        var expectedUnfinishedId = revokedPart == 0 ? "p0-msg" : "p1-msg";

        // Because the revoked partition threw SimulatedCrashException (abandoned/unfinished), NO offset was committed for it,
        // and C2 takes over the revoked partition and receives that exact message.
        var redeliveredToC2 = await c2Received.Task.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout);
        Assert.Equal(expectedUnfinishedId, redeliveredToC2);
        Assert.DoesNotContain(committedDuringHold, x => x.Partition == revokedPart);

        releaseAll.TrySetResult();
        await t2.Stop();
        await t1.Stop();
    }

    [Fact]
    public async Task CrashBeforeCommit_SecondTransportSameGroup_Redelivered()
    {
        var epName = "crash-ep";
        var groupPrefix = $"crash.{Guid.NewGuid():N}.";
        var ep = new EndpointDefinition(epName, "kafka", [new MessageContractId("crash.evt", 1)], null, 1, null);

        var handledBeforeCrash = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var hooks1 = new KafkaTestHooks
        {
            SkipFinalCommit = true,
            AfterHandlerBeforeStoreOffset = _ =>
            {
                handledBeforeCrash.TrySetResult();
                return Task.CompletedTask;
            },
        };

        await using (var t1 = fixture.CreateTransport(t =>
        {
            t.ConsumerGroupPrefix = groupPrefix;
            t.CommitInterval = TimeSpan.FromSeconds(60);
            t.TestHooks = hooks1;
        }, defaultPartitionCount: 1))
        {
            await t1.Start("kafka");
            await t1.Provisioner.Provision(ep);

            await using var c1 = t1.CreateConsumer(ep, (_, _) => Task.CompletedTask);
            await c1.Start();

            await transportSendAsync(t1, epName, "crash-msg-1");
            await handledBeforeCrash.Task.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout);
            await t1.Stop();
        }

        // Second consumer in same group must redeliver "crash-msg-1" because T1 crashed/stopped with SkipFinalCommit=true.
        var received2 = new TaskCompletionSource<TransportMessage>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var t2 = fixture.CreateTransport(t => t.ConsumerGroupPrefix = groupPrefix, defaultPartitionCount: 1);
        await t2.Start("kafka");
        await t2.Provisioner.Provision(ep);
        await using var c2 = t2.CreateConsumer(ep, (m, _) =>
        {
            received2.TrySetResult(m);
            return Task.CompletedTask;
        });
        await c2.Start();

        var redelivered = await received2.Task.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout);
        Assert.Equal("crash-msg-1", redelivered.Envelope.MessageId);
        await t2.Stop();

        static Task<TransportPublishResult> transportSendAsync(KafkaTransport t, string endpoint, string id) =>
            t.Publisher.Send(CreateEnvelope(id, "crash.evt", 1), endpoint);
    }

    [Fact]
    public async Task MaxPayload_ExceedsBudget_RejectedBeforeProduce()
    {
        await using var transport = fixture.CreateTransport();
        await transport.Start("kafka");

        var maxPayload = transport.Capabilities.MaxPayloadBytes!.Value;
        var oversized = CreateEnvelope("too-big", "ord.evt", 1, new byte[maxPayload + 1]);

        await Assert.ThrowsAsync<ArgumentException>(() => transport.Publisher.Publish(oversized));
        await transport.Stop();
    }

    [Fact]
    public async Task Header_DuplicateKeyOnWire_Rejected_ToDlq()
    {
        await using var transport = fixture.CreateTransport(defaultPartitionCount: 1);
        await transport.Start("kafka");

        var epName = "dup-hdr-ep";
        var ep = new EndpointDefinition(epName, "kafka", [new MessageContractId("dup.evt", 1)], null, 1, null);
        await transport.Provisioner.Provision(ep);

        var handlerCalled = false;
        await using var consumer = transport.CreateConsumer(ep, (_, _) =>
        {
            handlerCalled = true;
            return Task.CompletedTask;
        });
        await consumer.Start();

        var wireMsg = new Message<byte[]?, byte[]>
        {
            Key = null,
            Value = "{}"u8.ToArray(),
            Headers =
            [
                new Header(KafkaEnvelopeMapper.HeaderMessageId, Encoding.UTF8.GetBytes("dup-1")),
                new Header(KafkaEnvelopeMapper.HeaderMessageId, Encoding.UTF8.GetBytes("dup-2")),
                new Header(KafkaEnvelopeMapper.HeaderMessageType, Encoding.UTF8.GetBytes("dup.evt")),
                new Header(KafkaEnvelopeMapper.HeaderSchemaVersion, Encoding.UTF8.GetBytes("1")),
                new Header(KafkaEnvelopeMapper.HeaderContentType, Encoding.UTF8.GetBytes("application/json")),
                new Header(KafkaEnvelopeMapper.HeaderCreatedAt, Encoding.UTF8.GetBytes(DateTimeOffset.UtcNow.ToString("O"))),
            ],
        };

        using (var rawProducer = new ProducerBuilder<byte[]?, byte[]>(new ProducerConfig { BootstrapServers = fixture.BootstrapServers, Acks = Acks.All }).Build())
        {
            await rawProducer.ProduceAsync(epName, wireMsg);
        }

        ConsumeResult<byte[]?, byte[]>? dlqRecord = null;
        await KafkaSharedContainerFixture.WaitUntilAsync(
            () => (dlqRecord = TryReadSingleRecord($"{epName}.dead-letter")) is not null,
            KafkaSharedContainerFixture.SafetyTimeout,
            "Duplicate-header message was not dead-lettered.");

        Assert.False(handlerCalled);
        Assert.Equal("rejected", ReadHeader(dlqRecord!.Message!.Headers, AsterHeaders.DeadLetterReason));
        await transport.Stop();
    }

    [Fact]
    public async Task Dlq_Inspect_NonDestructive_NoGroup_And_Requeue_AdminGroupPrefix_AtMostOnce()
    {
        var prefix = $"adm.{Guid.NewGuid():N}.";
        var epName = "dlq-admin-ep";
        var dlqCount = 0;
        var threeDeadLettered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var modeFault = true;
        var requeuedMessages = new ConcurrentQueue<string>();
        var twoRequeued = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var thirdRequeued = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var services = new ServiceCollection();
        var logger = new CapturingLogger<KafkaTransport>();
        services.AddLogging(b => b.AddProvider(new CapturingLoggerProvider(logger)));
        services.AddSingleton(new TestOrderConsumerState
        {
            Handler = ctx =>
            {
                if (Volatile.Read(ref modeFault))
                {
                    if (Interlocked.Increment(ref dlqCount) == 3)
                    {
                        threeDeadLettered.TrySetResult();
                    }

                    throw new InvalidOperationException($"dlq-fault {Sentinel}");
                }

                requeuedMessages.Enqueue(ctx.Message.OrderId);
                var count = requeuedMessages.Count;
                if (count == 2)
                {
                    twoRequeued.TrySetResult();
                }
                else if (count == 3)
                {
                    thirdRequeued.TrySetResult();
                }

                return Task.CompletedTask;
            },
        });

        services.AddAsterMessaging(builder =>
        {
            builder.DeadLetter.RecordExceptionType = true;
            builder.AddTransport<KafkaTransport>("kafka", t =>
            {
                t.BootstrapServers(fixture.BootstrapServers);
                t.ConsumerGroupPrefix = prefix;
                t.DefaultPartitionCount = 1;
                t.CommitInterval = TimeSpan.FromMilliseconds(150);
            });
            builder.AddConsumer<TestOrderConsumer>();
            builder.ConfigureEndpoint<TestOrderConsumer>(ep =>
            {
                ep.Name = epName;
                ep.Transport = "kafka";
            });
        });

        await using var sp = services.BuildServiceProvider();
        var runtime = sp.GetRequiredService<MessagingRuntime>();
        await runtime.StartAsync(CancellationToken.None);

        var publisher = sp.GetRequiredService<IPublishEndpoint>();
        var adminDlq = sp.GetRequiredService<IDeadLetterAdmin>();

        for (var i = 1; i <= 3; i++)
        {
            await publisher.Publish(new TestOrderEvent($"order-{i}", i), new PublishOptions { MessageId = $"adm-m-{i}" });
        }

        await threeDeadLettered.Task.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout);

        // Wait until all 3 records exist on broker DLQ topic before running Inspect.
        await KafkaSharedContainerFixture.WaitUntilAsync(
            () => TryReadAllRecords($"{epName}.dead-letter").Count == 3,
            KafkaSharedContainerFixture.SafetyTimeout,
            "All 3 dead-lettered records were not produced to Kafka DLQ.");

        var inspect2 = await adminDlq.Inspect("kafka", epName, 2);
        Assert.Equal(2, inspect2.Count);

        // Verify Inspect did not create a consumer group on broker.
        using (var adminClient = fixture.CreateAdminClient())
        {
            var groups = await adminClient.ListConsumerGroupsAsync();
            Assert.DoesNotContain(groups.Valid, g => g.GroupId.Contains("dlq-inspect", StringComparison.Ordinal));
        }

        // Inspect is non-destructive: all 3 remain inspectable.
        var inspectAll = await adminDlq.Inspect("kafka", epName, 10);
        Assert.Equal(3, inspectAll.Count);
        foreach (var info in inspectAll)
        {
            Assert.DoesNotContain(Sentinel, info.ToString(), StringComparison.Ordinal);
        }

        // Switch consumer to accept requeued messages.
        Volatile.Write(ref modeFault, false);

        var requeuedFirstBatch = await adminDlq.Requeue("kafka", epName, 2);
        Assert.Equal(2, requeuedFirstBatch);
        await twoRequeued.Task.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout);

        // Admin group must use ConsumerGroupPrefix.
        using (var adminClient = fixture.CreateAdminClient())
        {
            var groups = await adminClient.ListConsumerGroupsAsync();
            Assert.Contains(groups.Valid, g => string.Equals(g.GroupId, $"{prefix}aster.dlq-admin.{epName}", StringComparison.Ordinal));
        }

        // Second Requeue picks up only the remaining 1st-uncommitted record (offset 2).
        var requeuedSecondBatch = await adminDlq.Requeue("kafka", epName, 10);
        Assert.Equal(1, requeuedSecondBatch);
        await thirdRequeued.Task.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout);

        Assert.Equal(3, requeuedMessages.Count);
        Assert.Equal(0, await adminDlq.Requeue("kafka", epName, 10));

        await runtime.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task Health_Probe_TracksLifecycle()
    {
        await using var transport = fixture.CreateTransport();
        Assert.Equal(TransportHealthStatus.Unhealthy, transport.GetHealth().Status);

        await transport.Start("kafka");
        Assert.Equal(TransportHealthStatus.Healthy, transport.GetHealth().Status);

        await transport.Stop();
        Assert.Equal(TransportHealthStatus.Unhealthy, transport.GetHealth().Status);
    }

    [Fact]
    public async Task Kafka_Spans_HaveSystemConsumerGroupPartitionTags_And_Privacy_Sentinel()
    {
        var capturedActivities = new ConcurrentQueue<Activity>();
        using var listener = new ActivityListener
        {
            ShouldListenTo = static s => string.Equals(s.Name, AsterTelemetry.MessagingSourceName, StringComparison.Ordinal),
            Sample = static (ref ActivityCreationOptions<ActivityContext> _) => ActivitySamplingResult.AllDataAndRecorded,
            ActivityStopped = activity => capturedActivities.Enqueue(activity),
        };
        ActivitySource.AddActivityListener(listener);

        var prefix = $"otel.{Guid.NewGuid():N}.";
        var epName = "otel-orders";
        var logger = new CapturingLogger<KafkaTransport>();
        var consumerState = new TestOrderConsumerState
        {
            Handler = _ => throw new InvalidOperationException($"handler-ex {Sentinel}"),
        };

        var services = new ServiceCollection();
        services.AddLogging(b => b.AddProvider(new CapturingLoggerProvider(logger)));
        services.AddSingleton(consumerState);

        services.AddAsterMessaging(builder =>
        {
            builder.DeadLetter.RecordExceptionType = true;
            builder.AddTransport<KafkaTransport>("kafka", t =>
            {
                t.BootstrapServers(fixture.BootstrapServers);
                t.ConsumerGroupPrefix = prefix;
                t.DefaultPartitionCount = 1;
                t.CommitInterval = TimeSpan.FromMilliseconds(150);
            });
            builder.AddConsumer<TestOrderConsumer>();
            builder.ConfigureEndpoint<TestOrderConsumer>(ep =>
            {
                ep.Name = epName;
                ep.Transport = "kafka";
            });
        });

        await using var sp = services.BuildServiceProvider();
        var runtime = sp.GetRequiredService<MessagingRuntime>();
        await runtime.StartAsync(CancellationToken.None);

        var publisher = sp.GetRequiredService<IPublishEndpoint>();
        var dlqAdmin = sp.GetRequiredService<IDeadLetterAdmin>();

        await publisher.Publish(
            new TestOrderEvent(Sentinel, 42),
            new PublishOptions
            {
                MessageId = "otel-priv-1",
                TenantId = Sentinel,
                PartitionKey = Sentinel,
                Headers = { ["x-custom-secret"] = Sentinel },
            });

        await consumerState.FirstReceived.Task.WaitAsync(KafkaSharedContainerFixture.SafetyTimeout);

        await KafkaSharedContainerFixture.WaitUntilAsync(
            () => TryReadAllRecords($"{epName}.dead-letter").Count == 1,
            KafkaSharedContainerFixture.SafetyTimeout,
            "Dead-letter record did not arrive for telemetry/privacy test.");

        // Ensure process span has stopped and ActivityStopped fired.
        await KafkaSharedContainerFixture.WaitUntilAsync(
            () => capturedActivities.Any(a => a.Kind == ActivityKind.Consumer)
                  && capturedActivities.Any(a => a.Kind == ActivityKind.Producer),
            KafkaSharedContainerFixture.SafetyTimeout,
            "Expected both Producer and Consumer spans were not recorded.");

        var producerSpan = capturedActivities.First(a => a.Kind == ActivityKind.Producer);
        Assert.Equal("kafka", producerSpan.GetTagItem("messaging.system"));
        Assert.NotNull(producerSpan.GetTagItem("messaging.destination.partition.id"));

        var consumerSpan = capturedActivities.First(a => a.Kind == ActivityKind.Consumer);
        Assert.Equal("kafka", consumerSpan.GetTagItem("messaging.system"));
        Assert.Equal($"{prefix}{epName}", consumerSpan.GetTagItem("messaging.consumer.group.name"));
        Assert.NotNull(consumerSpan.GetTagItem("messaging.destination.partition.id"));

        // Verify zero sentinel leak in Activities, Logs/Scopes, and DeadLetterMessageInfo.
        foreach (var act in capturedActivities)
        {
            Assert.DoesNotContain(Sentinel, act.DisplayName, StringComparison.Ordinal);
            foreach (var tag in act.TagObjects)
            {
                Assert.DoesNotContain(Sentinel, tag.Key, StringComparison.Ordinal);
                Assert.DoesNotContain(Sentinel, tag.Value?.ToString() ?? string.Empty, StringComparison.Ordinal);
            }

            foreach (var evt in act.Events)
            {
                Assert.DoesNotContain(Sentinel, evt.Name, StringComparison.Ordinal);
            }
        }

        Assert.NotEmpty(logger.Entries);
        foreach (var entry in logger.Entries)
        {
            Assert.DoesNotContain(Sentinel, entry.Message, StringComparison.Ordinal);
            foreach (var scope in entry.Scopes)
            {
                Assert.DoesNotContain(Sentinel, scope, StringComparison.Ordinal);
            }

            if (entry.Exception is not null)
            {
                Assert.DoesNotContain(Sentinel, entry.Exception.ToString(), StringComparison.Ordinal);
            }
        }

        var inspected = await dlqAdmin.Inspect("kafka", epName, 10);
        var info = Assert.Single(inspected);
        Assert.Equal("otel-priv-1", info.MessageId);
        Assert.DoesNotContain(Sentinel, info.ToString(), StringComparison.Ordinal);

        await runtime.StopAsync(CancellationToken.None);
    }

    [Fact]
    public async Task Publish_NoSubscriber_Succeeds()
    {
        await using var transport = fixture.CreateTransport(defaultPartitionCount: 1);
        await transport.Start("kafka");

        var contractName = $"nosub{Guid.NewGuid():N}.evt";
        var result = await transport.Publisher.Publish(CreateEnvelope("nosub-1", contractName, 1));

        Assert.True(result.Confirmed);
        Assert.True(result.Routed);

        // The contract topic was created on demand (CreateTopics=true) and holds exactly the one event.
        var topic = $"aster.{contractName}.v1";
        var record = Assert.Single(TryReadAllRecords(topic));
        Assert.Equal("nosub-1", ReadHeader(record.Message!.Headers, KafkaEnvelopeMapper.HeaderMessageId));
        await transport.Stop();
    }

    [Fact]
    public async Task Provision_WaitsForPartitionLeaders()
    {
        await using var transport = fixture.CreateTransport(defaultPartitionCount: 6);
        await transport.Start("kafka");

        var epName = $"leaders-{Guid.NewGuid():N}";
        var ep = new EndpointDefinition(epName, "kafka", [new MessageContractId("leaders.evt", 1)], null, 1, null);
        await transport.Provisioner.Provision(ep);

        // Provision returned => every partition of every provisioned topic already has a leader (no retry needed).
        using var admin = fixture.CreateAdminClient();
        var described = await admin.DescribeTopicsAsync(
            TopicCollection.OfTopicNames([epName, $"{epName}.dead-letter", "aster.leaders.evt.v1"]),
            new DescribeTopicsOptions { RequestTimeout = TimeSpan.FromSeconds(10) });

        Assert.Equal(3, described.TopicDescriptions.Count);
        foreach (var topic in described.TopicDescriptions)
        {
            Assert.Equal(ErrorCode.NoError, topic.Error.Code);
            Assert.Equal(6, topic.Partitions.Count);
            Assert.All(topic.Partitions, p => Assert.NotNull(p.Leader));
        }

        await transport.Stop();
    }

    [Fact]
    public async Task KafkaFixture_Teardown_DeletesTopics()
    {
        var topic = $"teardown-{Guid.NewGuid():N}";
        using (var admin = fixture.CreateAdminClient())
        {
            await admin.CreateTopicsAsync([new TopicSpecification { Name = topic, NumPartitions = 1, ReplicationFactor = 1 }]);
            Assert.Contains(admin.GetMetadata(TimeSpan.FromSeconds(10)).Topics, t => t.Topic == topic);
        }

        await fixture.DeleteAllNonInternalTopicsAsync();

        using (var admin = fixture.CreateAdminClient())
        {
            var meta = admin.GetMetadata(TimeSpan.FromSeconds(10));
            Assert.DoesNotContain(meta.Topics, t => t.Topic == topic && t.Error.Code == ErrorCode.NoError);
        }
    }

    private async Task<long> ReadCommittedOffsetAsync(string groupId, string topic, int partition)
    {
        using var admin = fixture.CreateAdminClient();
        var results = await admin.ListConsumerGroupOffsetsAsync(
            [new ConsumerGroupTopicPartitions(groupId, [new TopicPartition(topic, partition)])],
            new ListConsumerGroupOffsetsOptions { RequestTimeout = TimeSpan.FromSeconds(10) });

        var entry = Assert.Single(Assert.Single(results).Partitions);
        return entry.Offset.Value; // Offset.Unset (-1001) when the group has never committed this partition.
    }

    private ConsumeResult<byte[]?, byte[]>? TryReadSingleRecord(string topic) =>
        TryReadAllRecords(topic).FirstOrDefault();

    private List<ConsumeResult<byte[]?, byte[]>> TryReadAllRecords(string topic)
    {
        var cfg = new ConsumerConfig
        {
            BootstrapServers = fixture.BootstrapServers,
            GroupId = $"test-read.{Guid.NewGuid():N}",
            EnableAutoCommit = false,
            EnableAutoOffsetStore = false,
            AutoOffsetReset = AutoOffsetReset.Earliest,
            IsolationLevel = IsolationLevel.ReadCommitted,
            EnablePartitionEof = true,
            AllowAutoCreateTopics = false,
        };

        using var c = new ConsumerBuilder<byte[]?, byte[]>(cfg).Build();
        WatermarkOffsets wm;
        try
        {
            wm = c.QueryWatermarkOffsets(new TopicPartition(topic, 0), TimeSpan.FromSeconds(2));
        }
        catch
        {
            return [];
        }

        if (wm.High.Value <= wm.Low.Value)
        {
            return [];
        }

        c.Assign([new TopicPartitionOffset(topic, 0, new Offset(wm.Low.Value))]);
        var list = new List<ConsumeResult<byte[]?, byte[]>>();
        while (true)
        {
            var cr = c.Consume(TimeSpan.FromSeconds(2));
            if (cr is null || cr.IsPartitionEOF)
            {
                break;
            }

            list.Add(cr);
            if (cr.Offset.Value + 1 >= wm.High.Value)
            {
                break;
            }
        }

        return list;
    }

    private static MessageEnvelope CreateEnvelope(
        string messageId,
        string messageType,
        int schemaVersion,
        byte[]? body = null,
        string? partitionKey = null) =>
        new(
            messageId,
            messageType,
            schemaVersion,
            "application/json",
            DateTimeOffset.UtcNow,
            null,
            null,
            null,
            null,
            partitionKey,
            new Dictionary<string, string>(),
            body ?? "{}"u8.ToArray());

    private static string? ReadHeader(Headers headers, string key)
    {
        foreach (var h in headers)
        {
            if (string.Equals(h.Key, key, StringComparison.OrdinalIgnoreCase))
            {
                var bytes = h.GetValueBytes();
                return bytes is null ? null : Encoding.UTF8.GetString(bytes);
            }
        }

        return null;
    }
}
