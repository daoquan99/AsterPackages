using System.Collections.Concurrent;
using System.Reflection;
using System.Text;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;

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
            ConsumerAckBatchSize = 4,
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

        var tag1Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseTag1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var laterThreeFinished = 0;
        var allLaterFinished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var consumer = transport.CreateConsumer(ep, async (msg, ct) =>
        {
            if (msg.Envelope.MessageId == "m-1")
            {
                tag1Entered.TrySetResult();
                await releaseTag1.Task.WaitAsync(ct).ConfigureAwait(false);
            }
            else if (Interlocked.Increment(ref laterThreeFinished) == 3)
            {
                allLaterFinished.TrySetResult();
            }
        });

        try
        {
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
        finally
        {
            releaseTag1.TrySetResult();
        }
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

        await using var consumer = transport.CreateConsumer(ep, async (msg, ct) =>
        {
            if (msg.Envelope.MessageId == "m-2")
            {
                if (Interlocked.Increment(ref m2Attempts) == 1)
                {
                    m2Entered.TrySetResult();
                    await releaseM2Crash.Task.WaitAsync(ct).ConfigureAwait(false);
                    throw new SimulatedCrashException();
                }

                m2Recovered.TrySetResult();
            }
            else if (msg.Envelope.MessageId == "m-3")
            {
                m3Done.TrySetResult();
            }
        });

        try
        {
            await consumer.Start();
            var ch = connection.LatestConsumerChannel!;

            connection.Broker.Enqueue("orders", CreateBrokerMessage("m-1"));
            connection.Broker.Enqueue("orders", CreateBrokerMessage("m-2"));
            connection.Broker.Enqueue("orders", CreateBrokerMessage("m-3"));

            await m2Entered.Task.WaitAsync(SafetyTimeout);
            await m3Done.Task.WaitAsync(SafetyTimeout);
            await Task.Delay(30);

            // m-2 (tag 2) has not finished yet, so it MUST NOT have been acked (even if m-3 acked individually via P1-B).
            Assert.DoesNotContain(ch.Acks, a => a.DeliveryTag == 2 || (a.Multiple && a.DeliveryTag >= 2));
            Assert.True(ch.IsTagUnacked(2));

            releaseM2Crash.TrySetResult();
            await m2Recovered.Task.WaitAsync(SafetyTimeout);
            await WaitUntilAsync(() => ch.UnackedCount == 0, "all deliveries settled after m-2 redelivery");

            Assert.Contains(ch.Nacks, n => n.DeliveryTag == 2 && !n.Multiple && n.Requeue);
            var nackIndex = ch.OpsOrder.ToList().FindIndex(op => op.StartsWith("nack:2:", StringComparison.Ordinal));
            var ackRedeliveredIndex = ch.OpsOrder.ToList().FindIndex(op => op.StartsWith("ack:4:", StringComparison.Ordinal));
            Assert.True(nackIndex >= 0 && ackRedeliveredIndex > nackIndex, "Nack of tag 2 must precede ack of redelivered tag 4.");
            Assert.Empty(connection.Broker.DeadLetters);

            await consumer.Stop();
            await transport.Stop();
        }
        finally
        {
            releaseM2Crash.TrySetResult();
        }
    }

    [Fact]
    public async Task DeadLetterAndOversizedReject_HandledProperlyWithoutLosingNeighbors()
    {
        var connection = new FakeRabbitMqConnection();
        await using var transport = new RabbitMqTransport
        {
            ConsumerAckBatchSize = 2,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(10),
            MaxMessageBytes = 64,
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
            ConsumerAckBatchSize = 32,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(25),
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

        await using var consumer = transport.CreateConsumer(ep, async (msg, _) =>
        {
            var id = msg.Envelope.MessageId;
            var num = int.Parse(id.AsSpan(2), System.Globalization.CultureInfo.InvariantCulture);

            if (num % 3 == 0)
            {
                await Task.Yield();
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
        Assert.True(ch.IsOpen);
        await consumer.Stop().WaitAsync(SafetyTimeout);

        var expectedDlqCount = totalMessages / 23;
        Assert.Equal(expectedDlqCount, connection.Broker.DeadLetters.Count);
        Assert.Equal(totalMessages - expectedDlqCount, succeeded.Count);
        Assert.Contains(ch.Acks, a => a.Multiple);
        Assert.True(ch.Acks.Count < totalMessages, $"Expected batched acks, got {ch.Acks.Count} acks for {totalMessages} messages.");
        Assert.Equal(ShutdownInitiator.Application, ch.CloseReason?.Initiator);

        await transport.Stop().WaitAsync(SafetyTimeout);
    }

    [Fact]
    public async Task ChannelAckBatcher_AfterShutdown_PermanentlyAcksIndividually()
    {
        var broker = new FakeRabbitMqBroker();
        var ch = new FakeRabbitMqChannel(1, new CreateChannelOptions(false, false, consumerDispatchConcurrency: 4), broker);
        for (ulong t = 1; t <= 10; t++) ch.SeedUnackedTagForTest(t, $"m-{t}");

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

        // Post-recovery deliveries (tags 5 and 6) arrive concurrently and ack individually.
        var gen1a = batcher.BeginDelivery(5);
        var gen1b = batcher.BeginDelivery(6);
        batcher.RecordAck(5, gen1a, "m-5");
        await WaitUntilAsync(() => ch.Acks.Count == 1, "post-recovery tag 5 acked individually");
        Assert.Equal(new AckRecord(5, Multiple: false), ch.Acks[0]);

        batcher.RecordAck(6, gen1b, "m-6");
        await WaitUntilAsync(() => ch.Acks.Count == 2, "post-recovery tag 6 acked individually");
        Assert.Equal(new AckRecord(6, Multiple: false), ch.Acks[1]);

        // Subsequent tags 7..10 also stay on permanent individual acks (never jump watermark on same channel).
        for (ulong tag = 7; tag <= 10; tag++)
        {
            var g = batcher.BeginDelivery(tag);
            batcher.RecordAck(tag, g, $"m-{tag}");
        }

        await WaitUntilAsync(() => ch.Acks.Count == 6, "post-recovery tags 7..10 acked individually");
        Assert.All(ch.Acks, a => Assert.False(a.Multiple));
        Assert.True(ch.IsOpen);
    }

    [Fact]
    public async Task ChannelAckBatcher_AfterResync_OutOfOrderBeginDelivery_NeverMultipleAcksPastUnseenTag()
    {
        var broker = new FakeRabbitMqBroker();
        var ch = new FakeRabbitMqChannel(1, new CreateChannelOptions(false, false, consumerDispatchConcurrency: 4), broker);
        for (ulong t = 1; t <= 10; t++) ch.SeedUnackedTagForTest(t, $"m-{t}");

        using var gate = new SemaphoreSlim(1, 1);
        var logger = new TestCapturingLogger<RabbitMqTransport>();

        await using var batcher = new ChannelAckBatcher(
            ch,
            gate,
            batchSize: 4,
            flushInterval: TimeSpan.FromMilliseconds(5),
            prefetchCount: 16,
            logger,
            "rmq",
            "orders");

        var gen0 = batcher.BeginDelivery(1);
        batcher.RecordAck(1, gen0, "m-1");
        batcher.OnChannelShutdown();

        // Concurrency > 1 dispatcher invokes BeginDelivery(6)+RecordAck(6) BEFORE BeginDelivery(5).
        var gen1_6 = batcher.BeginDelivery(6);
        batcher.RecordAck(6, gen1_6, "m-6");

        for (ulong tag = 7; tag <= 10; tag++)
        {
            var g = batcher.BeginDelivery(tag);
            batcher.RecordAck(tag, g, $"m-{tag}");
        }

        await WaitUntilAsync(() => ch.Acks.Count >= 5, "tags 6..10 acknowledged while tag 5 is still unseen");

        Assert.DoesNotContain(ch.Acks, a => a.Multiple && a.DeliveryTag >= 5);
        Assert.DoesNotContain(ch.Acks, a => a.DeliveryTag == 5);

        // Now unseen tag 5 finally arrives and completes.
        var gen1_5 = batcher.BeginDelivery(5);
        batcher.RecordAck(5, gen1_5, "m-5");
        await WaitUntilAsync(() => ch.Acks.Any(a => a.DeliveryTag == 5), "tag 5 acknowledged after settlement");
        Assert.DoesNotContain(ch.Acks, a => a.Multiple);
        Assert.True(ch.IsOpen);
    }

    [Fact]
    public async Task ChannelAckBatcher_BeforeShutdown_UnseenDeliveryTagGap_BlocksBatchAckUntilSeenAndSettled()
    {
        var broker = new FakeRabbitMqBroker();
        var ch = new FakeRabbitMqChannel(1, new CreateChannelOptions(false, false, consumerDispatchConcurrency: 4), broker);
        for (ulong t = 1; t <= 10; t++) ch.SeedUnackedTagForTest(t, $"m-{t}");

        using var gate = new SemaphoreSlim(1, 1);
        var logger = new TestCapturingLogger<RabbitMqTransport>();

        await using var batcher = new ChannelAckBatcher(
            ch,
            gate,
            batchSize: 4,
            flushInterval: TimeSpan.FromMilliseconds(10),
            prefetchCount: 16,
            logger,
            "rmq",
            "orders");

        for (ulong tag = 1; tag <= 4; tag++)
        {
            var g = batcher.BeginDelivery(tag);
            batcher.RecordAck(tag, g, $"m-{tag}");
        }

        await WaitUntilAsync(() => ch.Acks.Count == 1, "initial batch 1..4 flushed");
        Assert.Equal(new AckRecord(4, Multiple: true), ch.Acks[0]);

        // Tag 6 arrives and completes BEFORE BeginDelivery(5) is even called; 7..10 also complete.
        var g6 = batcher.BeginDelivery(6);
        batcher.RecordAck(6, g6, "m-6");
        for (ulong tag = 7; tag <= 10; tag++)
        {
            var g = batcher.BeginDelivery(tag);
            batcher.RecordAck(tag, g, $"m-{tag}");
        }

        await WaitUntilAsync(() => ch.Acks.Count >= 6, "tags 6..10 flushed individually behind unseen gap at 5");
        Assert.DoesNotContain(ch.Acks, a => a.Multiple && a.DeliveryTag >= 5);
        Assert.DoesNotContain(ch.Acks, a => a.DeliveryTag == 5);

        // Once tag 5 arrives and settles, it can be acknowledged (without re-acking 6..10 as batch tag N).
        var g5 = batcher.BeginDelivery(5);
        batcher.RecordAck(5, g5, "m-5");
        await WaitUntilAsync(() => ch.Acks.Any(a => a.DeliveryTag == 5), "tag 5 settled");
        Assert.Equal(0, ch.UnackedCount);
        Assert.True(ch.IsOpen);
    }

    [Fact]
    public async Task ChannelAckBatcher_MarkLeftUnackedDuringResync_NeverAcksThatTag()
    {
        var broker = new FakeRabbitMqBroker();
        var ch = new FakeRabbitMqChannel(1, new CreateChannelOptions(false, false, consumerDispatchConcurrency: 4), broker);
        for (ulong t = 1; t <= 10; t++) ch.SeedUnackedTagForTest(t, $"m-{t}");

        using var gate = new SemaphoreSlim(1, 1);
        var logger = new TestCapturingLogger<RabbitMqTransport>();

        await using var batcher = new ChannelAckBatcher(
            ch,
            gate,
            batchSize: 4,
            flushInterval: TimeSpan.FromMilliseconds(5),
            prefetchCount: 16,
            logger,
            "rmq",
            "orders");

        var gen0 = batcher.BeginDelivery(1);
        batcher.RecordAck(1, gen0, "m-1");
        batcher.OnChannelShutdown();

        // MarkLeftUnacked with generation and with null generation after shutdown.
        var g5 = batcher.BeginDelivery(5);
        batcher.MarkLeftUnacked(5, g5);
        batcher.MarkLeftUnacked(4, generation: null);

        for (ulong tag = 6; tag <= 10; tag++)
        {
            var g = batcher.BeginDelivery(tag);
            batcher.RecordAck(tag, g, $"m-{tag}");
        }

        await WaitUntilAsync(() => ch.Acks.Count == 5, "tags 6..10 acked individually");
        Assert.DoesNotContain(ch.Acks, a => a.DeliveryTag is 4 or 5);
        Assert.DoesNotContain(ch.Acks, a => a.Multiple && a.DeliveryTag >= 4);
        Assert.True(ch.IsOpen);
    }

    [Fact]
    public async Task BatchAck_SlowHeadOfLineMessage_DoesNotStallLaterMessagesOrExhaustPrefetch()
    {
        var connection = new FakeRabbitMqConnection();
        await using var transport = new RabbitMqTransport
        {
            ConsumerAckBatchSize = 8,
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

        var tag1Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseTag1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var laterCompleted = 0;
        var allLaterCompleted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var postBatchCompleted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var consumer = transport.CreateConsumer(ep, async (msg, ct) =>
        {
            if (msg.Envelope.MessageId == "m-1")
            {
                tag1Entered.TrySetResult();
                await releaseTag1.Task.WaitAsync(ct).ConfigureAwait(false);
            }
            else
            {
                var count = Interlocked.Increment(ref laterCompleted);
                if (count == 100)
                {
                    allLaterCompleted.TrySetResult();
                }
                else if (count == 116)
                {
                    postBatchCompleted.TrySetResult();
                }
            }
        });

        try
        {
            await consumer.Start();
            var ch = connection.LatestConsumerChannel!;

            connection.Broker.Enqueue("orders", CreateBrokerMessage("m-1"));
            for (var i = 2; i <= 101; i++)
            {
                connection.Broker.Enqueue("orders", CreateBrokerMessage($"m-{i}"));
            }

            await tag1Entered.Task.WaitAsync(SafetyTimeout);
            await allLaterCompleted.Task.WaitAsync(SafetyTimeout);
            await WaitUntilAsync(() => ch.UnackedCount <= 1 + 8, "unacked drained to <= 1 + batch while tag 1 is stuck");
            await WaitUntilAsync(() => ch.UnackedCount == 1, "all 100 later messages acked while tag 1 stays unacked");

            Assert.True(ch.IsTagUnacked(1));
            Assert.Contains(ch.Acks, a => !a.Multiple);

            releaseTag1.TrySetResult();
            await WaitUntilAsync(() => ch.UnackedCount == 0, "tag 1 settled and unacked drained to 0");

            // Verify subsequent batching still works cleanly after stuck tag settles.
            for (var i = 102; i <= 117; i++)
            {
                connection.Broker.Enqueue("orders", CreateBrokerMessage($"m-{i}"));
            }

            await postBatchCompleted.Task.WaitAsync(SafetyTimeout);
            await WaitUntilAsync(() => ch.UnackedCount == 0, "post-recovery batch settled");
            Assert.True(ch.Acks[^1].Multiple);
            Assert.True(ch.IsOpen);

            await consumer.Stop();
            await transport.Stop();
        }
        finally
        {
            releaseTag1.TrySetResult();
        }
    }

    [Fact]
    public async Task FakeRabbitMqChannel_AckNackRejectUnknownOrAlreadySettledTag_ClosesChannelWith406()
    {
        var broker = new FakeRabbitMqBroker();
        broker.EnsureQueue("orders");
        broker.Enqueue("orders", CreateBrokerMessage("m-1"));

        var ch = new FakeRabbitMqChannel(1, new CreateChannelOptions(false, false, consumerDispatchConcurrency: 1), broker);
        var delivered = new TaskCompletionSource<ulong>(TaskCreationOptions.RunContinuationsAsynchronously);
        var consumer = new AsyncEventingBasicConsumer(ch);
        consumer.ReceivedAsync += (_, ea) =>
        {
            delivered.TrySetResult(ea.DeliveryTag);
            return Task.CompletedTask;
        };
        await ch.BasicConsumeAsync("orders", autoAck: false, string.Empty, false, false, null, consumer);
        var tag = await delivered.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(1UL, tag);

        // First ack succeeds.
        await ch.BasicAckAsync(1, multiple: false);

        // Second ack on already settled tag closes channel with 406.
        var ex = await Assert.ThrowsAnyAsync<OperationInterruptedException>(
            () => ch.BasicAckAsync(1, multiple: false).AsTask());
        Assert.Equal((ushort)Constants.PreconditionFailed, ex.ShutdownReason?.ReplyCode);
        Assert.False(ch.IsOpen);
        Assert.Equal((ushort)Constants.PreconditionFailed, ch.CloseReason?.ReplyCode);

        // Unknown tag on BasicNack closes channel with 406.
        var ch2 = new FakeRabbitMqChannel(2, new CreateChannelOptions(false, false, consumerDispatchConcurrency: 1), broker);
        var ex2 = await Assert.ThrowsAnyAsync<OperationInterruptedException>(
            () => ch2.BasicNackAsync(999, multiple: false, requeue: true).AsTask());
        Assert.Equal((ushort)Constants.PreconditionFailed, ex2.ShutdownReason?.ReplyCode);
        Assert.False(ch2.IsOpen);

        // Unknown tag on BasicReject closes channel with 406.
        var ch3 = new FakeRabbitMqChannel(3, new CreateChannelOptions(false, false, consumerDispatchConcurrency: 1), broker);
        var ex3 = await Assert.ThrowsAnyAsync<OperationInterruptedException>(
            () => ch3.BasicRejectAsync(999, requeue: false).AsTask());
        Assert.Equal((ushort)Constants.PreconditionFailed, ex3.ShutdownReason?.ReplyCode);
        Assert.False(ch3.IsOpen);

        // multiple: true targeting unknown delivery tag N closes channel with 406 even if earlier tag is unacked.
        var ch4 = new FakeRabbitMqChannel(4, new CreateChannelOptions(false, false, consumerDispatchConcurrency: 1), broker);
        ch4.SeedUnackedTagForTest(1, "m-1");
        var ex4 = await Assert.ThrowsAnyAsync<OperationInterruptedException>(
            () => ch4.BasicAckAsync(2, multiple: true).AsTask());
        Assert.Equal((ushort)Constants.PreconditionFailed, ex4.ShutdownReason?.ReplyCode);
        Assert.False(ch4.IsOpen);
    }

    [Fact]
    public async Task OnMessageReceived_UnexpectedNackException_MarksTagLeftUnackedAndDoesNotStall()
    {
        var connection = new FakeRabbitMqConnection();
        await using var transport = new RabbitMqTransport
        {
            ConsumerAckBatchSize = 4,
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
            ConcurrentMessageLimit: 1,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var laterCount = 0;
        var laterDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var consumer = transport.CreateConsumer(ep, (msg, _) =>
        {
            if (msg.Envelope.MessageId == "crash-1")
            {
                throw new SimulatedCrashException();
            }

            if (Interlocked.Increment(ref laterCount) == 5)
            {
                laterDone.TrySetResult();
            }

            return Task.CompletedTask;
        });

        await consumer.Start();
        var ch = connection.LatestConsumerChannel!;
        // Force BasicNackAsync to throw an unhandled IOException once (not AlreadyClosedException/ObjectDisposedException).
        ch.NackExceptionToThrow = new IOException("transient socket glitch during nack");
        ch.ThrowOnFirstNackOnly = true;

        connection.Broker.Enqueue("orders", CreateBrokerMessage("crash-1"));
        for (var i = 2; i <= 6; i++)
        {
            connection.Broker.Enqueue("orders", CreateBrokerMessage($"ok-{i}"));
        }

        await laterDone.Task.WaitAsync(SafetyTimeout);
        await WaitUntilAsync(() => ch.UnackedCount == 1, "tags 2..6 acked individually while tag 1 stays unacked");

        Assert.True(ch.IsTagUnacked(1));
        Assert.DoesNotContain(ch.Acks, a => a.Multiple && a.DeliveryTag >= 1);
        Assert.Equal(5, ch.Acks.Count);

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task ChannelAckBatcher_GapMode_DoesNotGrowRingForHighTagsAbovePoison()
    {
        var broker = new FakeRabbitMqBroker();
        var ch = new FakeRabbitMqChannel(1, new CreateChannelOptions(false, false, consumerDispatchConcurrency: 4), broker);
        for (ulong t = 1; t <= 1000; t++) ch.SeedUnackedTagForTest(t, $"m-{t}");

        using var gate = new SemaphoreSlim(1, 1);
        var logger = new TestCapturingLogger<RabbitMqTransport>();

        await using var batcher = new ChannelAckBatcher(
            ch,
            gate,
            batchSize: 8,
            flushInterval: TimeSpan.FromMilliseconds(5),
            prefetchCount: 16,
            logger,
            "rmq",
            "orders");

        var initialCap = batcher.RingCapacity;
        var g1 = batcher.BeginDelivery(1);
        batcher.MarkLeftUnacked(1, g1);

        for (ulong tag = 2; tag <= 1000; tag++)
        {
            var g = batcher.BeginDelivery(tag);
            if (tag == 1000)
            {
                batcher.MarkLeftUnacked(tag, g);
            }
            else
            {
                batcher.RecordAck(tag, g, $"m-{tag}");
            }
        }

        await WaitUntilAsync(() => ch.Acks.Count == 998, "all 998 non-poisoned tags acked individually");
        Assert.Equal(initialCap, batcher.RingCapacity);
        Assert.True(ch.IsTagUnacked(1));
        Assert.True(ch.IsTagUnacked(1000));
        Assert.Equal(2, ch.UnackedCount);
    }

    [Fact]
    public async Task ChannelAckBatcher_FlushAndDisposeTimeout_DisposesWakeSignal()
    {
        var broker = new FakeRabbitMqBroker();
        var ch = new FakeRabbitMqChannel(1, new CreateChannelOptions(false, false, consumerDispatchConcurrency: 1), broker);
        ch.SeedUnackedTagForTest(1, "m-1");
        var blockAckTcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var basicAckEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        ch.AckWaitTask = blockAckTcs.Task;
        ch.OnBasicAckEntered = () => basicAckEntered.TrySetResult();

        using var gate = new SemaphoreSlim(1, 1);
        var logger = new TestCapturingLogger<RabbitMqTransport>();

        var batcher = new ChannelAckBatcher(
            ch,
            gate,
            batchSize: 1,
            flushInterval: TimeSpan.FromSeconds(10),
            prefetchCount: 16,
            logger,
            "rmq",
            "orders");

        try
        {
            var g1 = batcher.BeginDelivery(1);
            batcher.RecordAck(1, g1, "m-1");

            // Wait deterministically until flusher enters blocked BasicAckAsync, then time out FlushAndDisposeAsync.
            await basicAckEntered.Task.WaitAsync(SafetyTimeout);
            await batcher.FlushAndDisposeAsync(TimeSpan.FromMilliseconds(20));

            Assert.True(batcher.IsWakeSignalDisposed);
        }
        finally
        {
            blockAckTcs.TrySetResult();
            await batcher.DisposeAsync();
        }
    }

    [Fact]
    public async Task ChannelAckBatcher_StuckWatermarkBelowBatchThreshold_FlushesAboveWatermarkIndividuallyOnTimer()
    {
        var broker = new FakeRabbitMqBroker();
        var ch = new FakeRabbitMqChannel(1, new CreateChannelOptions(false, false, consumerDispatchConcurrency: 4), broker);
        for (ulong t = 1; t <= 4; t++) ch.SeedUnackedTagForTest(t, $"m-{t}");

        using var gate = new SemaphoreSlim(1, 1);
        var logger = new TestCapturingLogger<RabbitMqTransport>();

        await using var batcher = new ChannelAckBatcher(
            ch,
            gate,
            batchSize: 16,
            flushInterval: TimeSpan.FromMilliseconds(15),
            prefetchCount: 64,
            logger,
            "rmq",
            "orders");

        // Tag 1 stays in-flight; only 3 tags (< _effectiveBatchSize = 16) complete above watermark.
        var g1 = batcher.BeginDelivery(1);
        for (ulong t = 2; t <= 4; t++)
        {
            var g = batcher.BeginDelivery(t);
            batcher.RecordAck(t, g, $"m-{t}");
        }

        // Timer expiration flushes tags 2..4 individually (StateAckedIndividually) while tag 1 remains unacked.
        await WaitUntilAsync(() => ch.Acks.Count == 3, "timer flushed 3 tags individually while tag 1 stuck");
        Assert.All(ch.Acks, a => Assert.False(a.Multiple));
        Assert.True(ch.IsTagUnacked(1));
        Assert.Equal(1, ch.UnackedCount);

        // When tag 1 settles, it MUST NOT use AckedIndividually tag 4 as batch tag N (would cause 406!).
        batcher.RecordAck(1, g1, "m-1");
        await WaitUntilAsync(() => ch.UnackedCount == 0, "tag 1 settled after AckedIndividually tags");
        Assert.True(ch.IsOpen);
        Assert.Equal(new AckRecord(1, Multiple: true), ch.Acks[^1]);
    }

    [Fact]
    public async Task BatchAck_FlushThrowsUnexpectedException_DropsBatchHoldsCreditAndRedeliversOnClose()
    {
        var connection = new FakeRabbitMqConnection();
        var logger = new TestCapturingLogger<RabbitMqTransport>();
        await using var transport = new RabbitMqTransport(logger)
        {
            ConsumerAckBatchSize = 2,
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
            ConcurrentMessageLimit: 2,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var twoDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var delivered = 0;
        await using var consumer = transport.CreateConsumer(ep, (_, _) =>
        {
            if (Interlocked.Increment(ref delivered) == 2)
            {
                twoDone.TrySetResult();
            }

            return Task.CompletedTask;
        });

        await consumer.Start();
        var ch = connection.LatestConsumerChannel!;
        ch.AckExceptionToThrow = new IOException("transient wire write failure");
        ch.ThrowOnFirstAckOnly = true;

        connection.Broker.Enqueue("orders", CreateBrokerMessage("m-1"));
        connection.Broker.Enqueue("orders", CreateBrokerMessage("m-2"));

        await twoDone.Task.WaitAsync(SafetyTimeout);
        await WaitUntilAsync(
            () => logger.Entries.Any(e => e.Level == LogLevel.Warning && e.Message.Contains("m-", StringComparison.Ordinal)),
            "flusher logged warning on ack exception");

        // Dropped batch leaves both deliveries unacked on the broker (holding credit) until channel closes.
        Assert.Equal(2, ch.UnackedCount);
        Assert.Empty(ch.Acks);

        await consumer.Stop();
        // Closing channel causes broker to requeue the unacked deliveries (zero loss).
        Assert.Equal(2, connection.Broker.QueueDepth("orders"));

        await transport.Stop();
    }

    [Fact]
    public async Task ChannelAckBatcher_CounterDrift_ReconcilesAndDoesNotSpinOrHangOnStop()
    {
        var broker = new FakeRabbitMqBroker();
        var ch = new FakeRabbitMqChannel(1, new CreateChannelOptions(false, false, consumerDispatchConcurrency: 4), broker);
        ch.SeedUnackedTagForTest(1, "m-1");

        using var gate = new SemaphoreSlim(1, 1);
        var logger = new TestCapturingLogger<RabbitMqTransport>();

        var batcher = new ChannelAckBatcher(
            ch,
            gate,
            batchSize: 4,
            flushInterval: TimeSpan.FromSeconds(10),
            prefetchCount: 16,
            logger,
            "rmq",
            "orders");

        try
        {
            var lockField = typeof(ChannelAckBatcher).GetField("_lock", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var countField = typeof(ChannelAckBatcher).GetField("_aboveWatermarkReadyCount", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var channelDeadField = typeof(ChannelAckBatcher).GetField("_channelDead", BindingFlags.Instance | BindingFlags.NonPublic)!;
            var syncRoot = lockField.GetValue(batcher)!;

            // Simulate counter drift: _aboveWatermarkReadyCount >= _effectiveBatchSize (4) while ring has 0 ReadyToAck slots.
            lock (syncRoot)
            {
                countField.SetValue(batcher, 4);
            }

            // Trigger flusher via a normal contiguous delivery; FlushLoopAsync must reconcile the drifted count to 0.
            var g1 = batcher.BeginDelivery(1);
            batcher.RecordAck(1, g1, "m-1");

            await WaitUntilAsync(() => ch.UnackedCount == 0, "tag 1 acked");
            await WaitUntilAsync(() =>
            {
                lock (syncRoot)
                {
                    return (int)countField.GetValue(batcher)! == 0;
                }
            }, "drifted _aboveWatermarkReadyCount reconciled to 0");

            // Simulate counter drift again right before FlushAndDisposeAsync so FlushLoopAsync hits the drain-only branch with _stopping = true.
            lock (syncRoot)
            {
                countField.SetValue(batcher, 4);
            }

            await batcher.FlushAndDisposeAsync(TimeSpan.FromMilliseconds(300));

            Assert.False((bool)channelDeadField.GetValue(batcher)!);
            lock (syncRoot)
            {
                Assert.Equal(0, (int)countField.GetValue(batcher)!);
            }
        }
        finally
        {
            await batcher.DisposeAsync();
        }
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
