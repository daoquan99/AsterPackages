using System.Collections.Concurrent;
using System.Text;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;

namespace Aster.Messaging.Transport.RabbitMQ.Tests;

public sealed class RabbitMqAckBatchingUnitTests
{
    private static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(10);

    private static BrokerQueuedMessage CreateBrokerMessage(string messageId, byte[]? body = null)
    {
        var envelope = new MessageEnvelope(
            MessageId: messageId,
            MessageType: "orders.created",
            SchemaVersion: 1,
            ContentType: "application/json",
            CreatedAtUtc: new DateTimeOffset(2026, 12, 3, 1, 0, 0, TimeSpan.Zero),
            CorrelationId: null,
            CausationId: null,
            TraceParent: null,
            TenantId: null,
            PartitionKey: null,
            Headers: new Dictionary<string, string>(StringComparer.Ordinal),
            Body: body ?? Encoding.UTF8.GetBytes("{\"ok\":true}"));

        return new BrokerQueuedMessage(
            messageId,
            envelope.MessageType,
            envelope.SchemaVersion,
            envelope.Body.ToArray(),
            RabbitMqEnvelopeMapper.ToBasicProperties(envelope));
    }

    private static async Task WaitUntilAsync(Func<bool> condition, string description)
    {
        var deadline = DateTime.UtcNow + SafetyTimeout;
        while (!condition())
        {
            if (DateTime.UtcNow >= deadline)
            {
                throw new TimeoutException($"Timed out waiting for condition: {description}");
            }

            await Task.Delay(10).ConfigureAwait(false);
        }
    }

    [Fact]
    public async Task BatchAck_DoesNotAckPastUnfinishedDeliveryTag()
    {
        var connection = new FakeRabbitMqConnection();
        await using var transport = new RabbitMqTransport
        {
            ConsumerAckBatchSize = 2,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        transport.TestHooks = new RabbitMqTestHooks
        {
            CreateConnectionOverride = (_, _) => Task.FromResult<IConnection>(connection),
        };

        await transport.Start("rmq");

        var ep = new EndpointDefinition(
            "orders",
            "rmq",
            [new MessageContractId("orders.created", 1)],
            PrefetchCount: 16,
            ConcurrentMessageLimit: 4,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var tag1Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseTag1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var laterThreeFinished = 0;
        var allLaterFinished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var consumer = transport.CreateConsumer(ep, async (msg, _) =>
        {
            if (msg.Envelope.MessageId == "m-1")
            {
                tag1Entered.TrySetResult();
                await releaseTag1.Task.ConfigureAwait(false);
            }
            else if (Interlocked.Increment(ref laterThreeFinished) == 3)
            {
                allLaterFinished.TrySetResult();
            }
        });

        await consumer.Start();
        var ch = connection.LatestConsumerChannel!;

        connection.Broker.Enqueue("orders", CreateBrokerMessage("m-1"));
        connection.Broker.Enqueue("orders", CreateBrokerMessage("m-2"));
        connection.Broker.Enqueue("orders", CreateBrokerMessage("m-3"));
        connection.Broker.Enqueue("orders", CreateBrokerMessage("m-4"));

        await tag1Entered.Task.WaitAsync(SafetyTimeout);
        await allLaterFinished.Task.WaitAsync(SafetyTimeout);

        // Give the background flusher more than enough time to fire if there were a bug.
        await Task.Delay(40);
        Assert.Empty(ch.Acks);
        Assert.True(ch.IsTagUnacked(1));
        Assert.True(ch.IsTagUnacked(2));
        Assert.True(ch.IsTagUnacked(3));
        Assert.True(ch.IsTagUnacked(4));

        releaseTag1.TrySetResult();
        await WaitUntilAsync(() => ch.UnackedCount == 0, "all 4 deliveries acked");

        Assert.Contains(ch.Acks, a => a.DeliveryTag == 4 && a.Multiple);
        Assert.True(ch.Acks.Count <= 2, $"Expected batched ack(s), got {ch.Acks.Count}.");

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task BatchAck_FlushesOnBatchSizeThreshold_MultipleTrue()
    {
        var connection = new FakeRabbitMqConnection();
        await using var transport = new RabbitMqTransport
        {
            ConsumerAckBatchSize = 4,
            // Deliberately long timer to prove batch-count triggers flush immediately.
            ConsumerAckFlushInterval = TimeSpan.FromSeconds(10),
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        transport.TestHooks = new RabbitMqTestHooks
        {
            CreateConnectionOverride = (_, _) => Task.FromResult<IConnection>(connection),
        };

        await transport.Start("rmq");
        var ep = new EndpointDefinition(
            "orders",
            "rmq",
            [new MessageContractId("orders.created", 1)],
            PrefetchCount: 16,
            ConcurrentMessageLimit: 4,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var handled = 0;
        var allHandled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var consumer = transport.CreateConsumer(ep, (_, _) =>
        {
            if (Interlocked.Increment(ref handled) == 8)
            {
                allHandled.TrySetResult();
            }

            return Task.CompletedTask;
        });

        await consumer.Start();
        var ch = connection.LatestConsumerChannel!;

        for (var i = 1; i <= 4; i++)
        {
            connection.Broker.Enqueue("orders", CreateBrokerMessage($"m-{i}"));
        }

        await WaitUntilAsync(() => ch.UnackedCount == 0 && ch.Acks.Count == 1, "first batch of 4 flushed");

        for (var i = 5; i <= 8; i++)
        {
            connection.Broker.Enqueue("orders", CreateBrokerMessage($"m-{i}"));
        }

        await allHandled.Task.WaitAsync(SafetyTimeout);
        await WaitUntilAsync(() => ch.UnackedCount == 0, "second batch of 4 flushed");

        Assert.All(ch.Acks, a => Assert.True(a.Multiple));
        Assert.Equal(2, ch.Acks.Count);
        Assert.Equal(4UL, ch.Acks[0].DeliveryTag);
        Assert.Equal(8UL, ch.Acks[1].DeliveryTag);

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task BatchAck_FlushesPartialBatchOnShortFlushInterval()
    {
        var connection = new FakeRabbitMqConnection();
        await using var transport = new RabbitMqTransport
        {
            ConsumerAckBatchSize = 16,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(20),
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        transport.TestHooks = new RabbitMqTestHooks
        {
            CreateConnectionOverride = (_, _) => Task.FromResult<IConnection>(connection),
        };

        await transport.Start("rmq");
        var ep = new EndpointDefinition(
            "orders",
            "rmq",
            [new MessageContractId("orders.created", 1)],
            PrefetchCount: 64,
            ConcurrentMessageLimit: 4,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var handled = 0;
        var threeHandled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var consumer = transport.CreateConsumer(ep, (_, _) =>
        {
            if (Interlocked.Increment(ref handled) == 3)
            {
                threeHandled.TrySetResult();
            }

            return Task.CompletedTask;
        });

        await consumer.Start();
        var ch = connection.LatestConsumerChannel!;

        for (var i = 1; i <= 3; i++)
        {
            connection.Broker.Enqueue("orders", CreateBrokerMessage($"m-{i}"));
        }

        await threeHandled.Task.WaitAsync(SafetyTimeout);
        await WaitUntilAsync(() => ch.UnackedCount == 0, "partial batch flushed by timer");

        Assert.Single(ch.Acks);
        Assert.Equal(new AckRecord(3, Multiple: true), ch.Acks[0]);

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task NackRequeue_SimulatedCrash_DoesNotGetAckedByLaterSuccess_AndRedelivers()
    {
        var connection = new FakeRabbitMqConnection();
        await using var transport = new RabbitMqTransport
        {
            ConsumerAckBatchSize = 2,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(10),
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        transport.TestHooks = new RabbitMqTestHooks
        {
            CreateConnectionOverride = (_, _) => Task.FromResult<IConnection>(connection),
        };

        await transport.Start("rmq");
        var ep = new EndpointDefinition(
            "orders",
            "rmq",
            [new MessageContractId("orders.created", 1)],
            PrefetchCount: 16,
            ConcurrentMessageLimit: 4,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var m2Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var m3Done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var m2Attempts = 0;
        var m2Recovered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseM2Crash = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var consumer = transport.CreateConsumer(ep, async (msg, _) =>
        {
            if (msg.Envelope.MessageId == "m-2")
            {
                if (Interlocked.Increment(ref m2Attempts) == 1)
                {
                    m2Entered.TrySetResult();
                    await releaseM2Crash.Task.ConfigureAwait(false);
                    throw new SimulatedCrashException();
                }

                m2Recovered.TrySetResult();
            }
            else if (msg.Envelope.MessageId == "m-3")
            {
                m3Done.TrySetResult();
            }
        });

        await consumer.Start();
        var ch = connection.LatestConsumerChannel!;

        connection.Broker.Enqueue("orders", CreateBrokerMessage("m-1"));
        connection.Broker.Enqueue("orders", CreateBrokerMessage("m-2"));
        connection.Broker.Enqueue("orders", CreateBrokerMessage("m-3"));

        await m2Entered.Task.WaitAsync(SafetyTimeout);
        await m3Done.Task.WaitAsync(SafetyTimeout);
        await Task.Delay(30);

        // m-2 (tag 2) has not finished yet, so m-3 (tag 3) MUST NOT have been acked with multiple=true!
        Assert.DoesNotContain(ch.Acks, a => a.DeliveryTag >= 2);
        Assert.True(ch.IsTagUnacked(2));
        Assert.True(ch.IsTagUnacked(3));

        releaseM2Crash.TrySetResult();
        await m2Recovered.Task.WaitAsync(SafetyTimeout);
        await WaitUntilAsync(() => ch.UnackedCount == 0, "all deliveries settled after m-2 redelivery");

        Assert.Contains(ch.Nacks, n => n.DeliveryTag == 2 && !n.Multiple && n.Requeue);
        // Nack(2) must appear in channel operations before any ack covering >= 3.
        var nackIndex = ch.OpsOrder.ToList().FindIndex(op => op.StartsWith("nack:2:", StringComparison.Ordinal));
        var ackAfterIndex = ch.OpsOrder.ToList().FindIndex(op => op.StartsWith("ack:3:", StringComparison.Ordinal) || op.StartsWith("ack:4:", StringComparison.Ordinal));
        Assert.True(nackIndex >= 0 && ackAfterIndex > nackIndex, "Nack of tag 2 must precede cumulative ack covering tag 3.");
        Assert.Empty(connection.Broker.DeadLetters);

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task DeadLetterAndOversizedReject_HandledProperlyWithoutLosingNeighbors()
    {
        var connection = new FakeRabbitMqConnection();
        await using var transport = new RabbitMqTransport
        {
            ConsumerAckBatchSize = 2,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(10),
            MaxMessageSizeBytes = 64,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        transport.TestHooks = new RabbitMqTestHooks
        {
            CreateConnectionOverride = (_, _) => Task.FromResult<IConnection>(connection),
        };

        await transport.Start("rmq");
        var ep = new EndpointDefinition(
            "orders",
            "rmq",
            [new MessageContractId("orders.created", 1)],
            PrefetchCount: 16,
            ConcurrentMessageLimit: 4,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var okIds = new ConcurrentQueue<string>();
        var okThree = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var consumer = transport.CreateConsumer(ep, (msg, _) =>
        {
            if (msg.Envelope.MessageId == "fault-2")
            {
                throw new InvalidOperationException("boom");
            }

            okIds.Enqueue(msg.Envelope.MessageId);
            if (okIds.Count == 3)
            {
                okThree.TrySetResult();
            }

            return Task.CompletedTask;
        });

        await consumer.Start();
        var ch = connection.LatestConsumerChannel!;

        connection.Broker.Enqueue("orders", CreateBrokerMessage("ok-1"));
        connection.Broker.Enqueue("orders", CreateBrokerMessage("fault-2"));
        connection.Broker.Enqueue("orders", CreateBrokerMessage("ok-3"));
        connection.Broker.Enqueue("orders", CreateBrokerMessage("oversized-4", new byte[128]));
        connection.Broker.Enqueue("orders", CreateBrokerMessage("ok-5"));

        await okThree.Task.WaitAsync(SafetyTimeout);
        await WaitUntilAsync(() => ch.UnackedCount == 0, "all 5 messages settled");

        Assert.Equal(3, okIds.Count);
        Assert.Contains(ch.Rejects, r => r.DeliveryTag == 4 && !r.Requeue);
        Assert.Equal(2, connection.Broker.DeadLetters.Count);
        Assert.Contains(connection.Broker.DeadLetters, d => d.Properties.MessageId == "fault-2");
        Assert.Contains(connection.Broker.DeadLetters, d => d.Properties.MessageId == "oversized-4");

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task AfterHandlerHookThrows_LeavesTagUnacked_AndAcksLaterTagsIndividually()
    {
        var connection = new FakeRabbitMqConnection();
        var logger = new TestCapturingLogger<RabbitMqTransport>();
        await using var transport = new RabbitMqTransport(logger)
        {
            ConsumerAckBatchSize = 4,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(10),
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        transport.TestHooks = new RabbitMqTestHooks
        {
            CreateConnectionOverride = (_, _) => Task.FromResult<IConnection>(connection),
            AfterHandlerBeforeAck = msg =>
            {
                if (msg.Envelope.MessageId == "ack-fail-1")
                {
                    throw new IOException("simulated ack failure");
                }

                return Task.CompletedTask;
            },
        };

        await transport.Start("rmq");
        var ep = new EndpointDefinition(
            "orders",
            "rmq",
            [new MessageContractId("orders.created", 1)],
            PrefetchCount: 16,
            ConcurrentMessageLimit: 1,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var sentinelDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var consumer = transport.CreateConsumer(ep, (msg, _) =>
        {
            if (msg.Envelope.MessageId == "m-3")
            {
                sentinelDone.TrySetResult();
            }

            return Task.CompletedTask;
        });

        await consumer.Start();
        var ch = connection.LatestConsumerChannel!;

        connection.Broker.Enqueue("orders", CreateBrokerMessage("ack-fail-1"));
        connection.Broker.Enqueue("orders", CreateBrokerMessage("m-2"));
        connection.Broker.Enqueue("orders", CreateBrokerMessage("m-3"));

        await sentinelDone.Task.WaitAsync(SafetyTimeout);
        await WaitUntilAsync(() => ch.UnackedCount == 1, "tags 2 and 3 acked while tag 1 remains unacked");

        // Tag 1 must remain unacked (never swept by multiple: true on tag 2 or 3).
        Assert.True(ch.IsTagUnacked(1));
        Assert.False(ch.IsTagUnacked(2));
        Assert.False(ch.IsTagUnacked(3));
        Assert.DoesNotContain(ch.Acks, a => a.Multiple && a.DeliveryTag >= 1);
        Assert.Contains(ch.Acks, a => a.DeliveryTag == 2 && !a.Multiple);
        Assert.Contains(ch.Acks, a => a.DeliveryTag == 3 && !a.Multiple);
        Assert.Contains(logger.Entries, e => e.Level == LogLevel.Warning && e.Message.Contains("ack-fail-1", StringComparison.Ordinal));

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task Stop_FlushesPendingAckBatchBeforeClosingChannel()
    {
        var connection = new FakeRabbitMqConnection();
        await using var transport = new RabbitMqTransport
        {
            ConsumerAckBatchSize = 32,
            // Very long timer so Stop() MUST explicitly flush the partial batch.
            ConsumerAckFlushInterval = TimeSpan.FromSeconds(30),
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        transport.TestHooks = new RabbitMqTestHooks
        {
            CreateConnectionOverride = (_, _) => Task.FromResult<IConnection>(connection),
        };

        await transport.Start("rmq");
        var ep = new EndpointDefinition(
            "orders",
            "rmq",
            [new MessageContractId("orders.created", 1)],
            PrefetchCount: 64,
            ConcurrentMessageLimit: 4,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var handled = 0;
        var allThree = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var consumer = transport.CreateConsumer(ep, (_, _) =>
        {
            if (Interlocked.Increment(ref handled) == 3)
            {
                allThree.TrySetResult();
            }

            return Task.CompletedTask;
        });

        await consumer.Start();
        var ch = connection.LatestConsumerChannel!;

        for (var i = 1; i <= 3; i++)
        {
            connection.Broker.Enqueue("orders", CreateBrokerMessage($"m-{i}"));
        }

        await allThree.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(3, ch.UnackedCount);

        await consumer.Stop();

        Assert.Contains(ch.Acks, a => a.DeliveryTag == 3 && a.Multiple);
        var ackIdx = ch.OpsOrder.ToList().FindIndex(op => op.StartsWith("ack:3:", StringComparison.Ordinal));
        var closeIdx = ch.OpsOrder.ToList().FindIndex(op => op.StartsWith("close:", StringComparison.Ordinal));
        Assert.True(ackIdx >= 0 && closeIdx > ackIdx, "Flush ack must occur before channel close on Stop().");
        Assert.Equal(0, connection.Broker.QueueDepth("orders"));

        await transport.Stop();
    }

    [Fact]
    public async Task ChannelShutdownMidBatch_RedeliversUnackedMessages_ZeroLoss()
    {
        var connection = new FakeRabbitMqConnection();
        await using var transport = new RabbitMqTransport
        {
            ConsumerAckBatchSize = 16,
            ConsumerAckFlushInterval = TimeSpan.FromSeconds(30),
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        transport.TestHooks = new RabbitMqTestHooks
        {
            CreateConnectionOverride = (_, _) => Task.FromResult<IConnection>(connection),
        };

        await transport.Start("rmq");
        var ep = new EndpointDefinition(
            "orders",
            "rmq",
            [new MessageContractId("orders.created", 1)],
            PrefetchCount: 64,
            ConcurrentMessageLimit: 4,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var deliveredCounts = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        var firstBatchHandled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var redeliveredAll = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var consumer = transport.CreateConsumer(ep, (msg, _) =>
        {
            var count = deliveredCounts.AddOrUpdate(msg.Envelope.MessageId, 1, (_, c) => c + 1);
            if (deliveredCounts.Count == 5 && deliveredCounts.Values.All(c => c >= 1))
            {
                firstBatchHandled.TrySetResult();
            }

            if (deliveredCounts.Count == 5 && deliveredCounts.Values.All(c => c >= 2))
            {
                redeliveredAll.TrySetResult();
            }

            return Task.CompletedTask;
        });

        await consumer.Start();
        var ch1 = connection.LatestConsumerChannel!;

        for (var i = 1; i <= 5; i++)
        {
            connection.Broker.Enqueue("orders", CreateBrokerMessage($"m-{i}"));
        }

        await firstBatchHandled.Task.WaitAsync(SafetyTimeout);
        Assert.Empty(ch1.Acks);
        Assert.Equal(5, ch1.UnackedCount);

        // Simulate abrupt channel shutdown before batch ack flushes: broker requeues all 5 unacked deliveries.
        await ch1.SimulateChannelShutdownAsync(504, "mid-batch channel drop");

        // Consumer recovery opens a new channel and receives redeliveries of all 5 messages.
        await redeliveredAll.Task.WaitAsync(SafetyTimeout);
        await WaitUntilAsync(() => connection.LatestConsumerChannel is { } ch2 && !ReferenceEquals(ch2, ch1), "recovered channel created");

        await consumer.Stop();
        var ch2 = connection.LatestConsumerChannel!;
        Assert.Contains(ch2.Acks, a => a.DeliveryTag == 5 && a.Multiple);
        Assert.Equal(0, connection.Broker.QueueDepth("orders"));

        await transport.Stop();
    }

    [Fact]
    public async Task HighConcurrency_MixedOutcomes_PreservesAtLeastOnce_NoPrematureAck()
    {
        const int totalMessages = 120;
        var connection = new FakeRabbitMqConnection();
        await using var transport = new RabbitMqTransport
        {
            ConsumerAckBatchSize = 12,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        transport.TestHooks = new RabbitMqTestHooks
        {
            CreateConnectionOverride = (_, _) => Task.FromResult<IConnection>(connection),
        };

        await transport.Start("rmq");
        var ep = new EndpointDefinition(
            "orders",
            "rmq",
            [new MessageContractId("orders.created", 1)],
            PrefetchCount: 64,
            ConcurrentMessageLimit: 16,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var crashedOnce = new ConcurrentDictionary<string, byte>(StringComparer.Ordinal);
        var succeeded = new ConcurrentDictionary<string, byte>(StringComparer.Ordinal);
        var dlqExpected = new ConcurrentBag<string>();
        var totalExpectedSettled = 0;
        var allDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var consumer = transport.CreateConsumer(ep, async (msg, ct) =>
        {
            var id = msg.Envelope.MessageId;
            var num = int.Parse(id.AsSpan(2), System.Globalization.CultureInfo.InvariantCulture);

            if (num % 3 == 0)
            {
                await Task.Delay(Random.Shared.Next(1, 8), ct).ConfigureAwait(false);
            }

            if (num % 17 == 0 && crashedOnce.TryAdd(id, 0))
            {
                throw new SimulatedCrashException();
            }

            if (num % 23 == 0)
            {
                dlqExpected.Add(id);
                throw new InvalidOperationException("poison");
            }

            if (succeeded.TryAdd(id, 0))
            {
                if (Interlocked.Increment(ref totalExpectedSettled) == totalMessages - (totalMessages / 23))
                {
                    allDone.TrySetResult();
                }
            }
        });

        await consumer.Start();
        var ch = connection.LatestConsumerChannel!;

        for (var i = 1; i <= totalMessages; i++)
        {
            connection.Broker.Enqueue("orders", CreateBrokerMessage($"m-{i}"));
        }

        await allDone.Task.WaitAsync(SafetyTimeout);
        await WaitUntilAsync(() => ch.UnackedCount == 0 && connection.Broker.QueueDepth("orders") == 0, "all 120 messages settled");
        await consumer.Stop().WaitAsync(SafetyTimeout);

        var expectedDlqCount = totalMessages / 23;
        Assert.Equal(expectedDlqCount, connection.Broker.DeadLetters.Count);
        Assert.Equal(totalMessages - expectedDlqCount, succeeded.Count);
        Assert.True(ch.Acks.Count < totalMessages / 2, $"Expected batched acks, got {ch.Acks.Count} acks for {totalMessages} messages.");

        await transport.Stop().WaitAsync(SafetyTimeout);
    }

    [Fact]
    public async Task ChannelAckBatcher_AfterShutdownResync_AcksIndividuallyUntilDrainedThenResumesBatching()
    {
        var broker = new FakeRabbitMqBroker();
        var ch = new FakeRabbitMqChannel(1, new CreateChannelOptions(false, false, consumerDispatchConcurrency: 4), broker);
        using var gate = new SemaphoreSlim(1, 1);
        var logger = new TestCapturingLogger<RabbitMqTransport>();

        await using var batcher = new ChannelAckBatcher(
            ch,
            gate,
            batchSize: 4,
            flushInterval: TimeSpan.FromSeconds(10),
            prefetchCount: 16,
            logger,
            "rmq",
            "orders");

        var gen0 = batcher.BeginDelivery(1);
        var gen0b = batcher.BeginDelivery(2);
        batcher.RecordAck(1, gen0, "m-1");
        batcher.RecordAck(2, gen0b, "m-2");

        // Simulate autorecovery channel shutdown before batch flushes.
        batcher.OnChannelShutdown();

        // Stale gen0 completion must be ignored after shutdown.
        batcher.RecordAck(3, gen0, "m-stale");

        // Post-recovery deliveries (tags 5 and 6) arrive concurrently.
        var gen1a = batcher.BeginDelivery(5);
        var gen1b = batcher.BeginDelivery(6);
        batcher.RecordAck(5, gen1a, "m-5");
        // Tag 6 is still in-flight, so resync stays active and tag 5 acks individually (multiple: false).
        await WaitUntilAsync(() => ch.Acks.Count == 1, "post-recovery tag 5 acked individually");
        Assert.Equal(new AckRecord(5, Multiple: false), ch.Acks[0]);

        batcher.RecordAck(6, gen1b, "m-6");
        // Tag 6 drains in-flight to 0 -> acks individually and completes resync.
        await WaitUntilAsync(() => ch.Acks.Count == 2, "post-recovery tag 6 acked individually");
        Assert.Equal(new AckRecord(6, Multiple: false), ch.Acks[1]);

        // Subsequent tags 7..10 batch with multiple: true!
        for (ulong tag = 7; tag <= 10; tag++)
        {
            var g = batcher.BeginDelivery(tag);
            batcher.RecordAck(tag, g, $"m-{tag}");
        }

        await WaitUntilAsync(() => ch.Acks.Count >= 3 && ch.Acks[^1].DeliveryTag == 10, "resumed batch ack up to tag 10");
        Assert.True(ch.Acks[^1].Multiple);
    }

    private sealed class TestCapturingLogger<T> : ILogger<T>
    {
        private readonly ConcurrentQueue<(LogLevel Level, string Message)> _entries = new();

        public IReadOnlyList<(LogLevel Level, string Message)> Entries => _entries.ToArray();

        public IDisposable BeginScope<TState>(TState state) where TState : notnull => NullScope.Instance;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            => _entries.Enqueue((logLevel, formatter(state, exception)));

        private sealed class NullScope : IDisposable
        {
            public static readonly NullScope Instance = new();
            public void Dispose() { }
        }
    }
}
