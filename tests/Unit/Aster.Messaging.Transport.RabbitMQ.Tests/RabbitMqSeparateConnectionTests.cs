using System.Collections.Concurrent;
using System.Text;
using Microsoft.Extensions.Logging;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;
using RabbitMQ.Client.Exceptions;

namespace Aster.Messaging.Transport.RabbitMQ.Tests;

public sealed class RabbitMqSeparateConnectionTests
{
    private static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(10);

    private static MessageEnvelope CreateEnvelope(string messageId, string messageType = "orders.created") =>
        new(
            MessageId: messageId,
            MessageType: messageType,
            SchemaVersion: 1,
            ContentType: "application/json",
            CreatedAtUtc: new DateTimeOffset(2026, 12, 3, 1, 0, 0, TimeSpan.Zero),
            CorrelationId: null,
            CausationId: null,
            TraceParent: null,
            TenantId: null,
            PartitionKey: null,
            Headers: new Dictionary<string, string>(StringComparer.Ordinal),
            Body: Encoding.UTF8.GetBytes("{\"ok\":true}"));

    private static BrokerQueuedMessage CreateBrokerMessage(string messageId)
    {
        var env = CreateEnvelope(messageId);
        return new BrokerQueuedMessage(
            messageId,
            env.MessageType,
            env.SchemaVersion,
            env.Body.ToArray(),
            RabbitMqEnvelopeMapper.ToBasicProperties(env));
    }

    private static async Task WaitUntilAsync(Func<bool> condition, string description)
    {
        var deadline = DateTime.UtcNow + SafetyTimeout;
        while (!condition())
        {
            if (DateTime.UtcNow >= deadline)
            {
                throw new TimeoutException($"Timed out waiting for: {description}");
            }

            await Task.Delay(10).ConfigureAwait(false);
        }
    }

    private static (FakeRabbitMqBroker Broker, List<(ConnectionFactory Factory, FakeRabbitMqConnection Connection)> Created)
        CreateDualConnectionHarness()
    {
        var broker = new FakeRabbitMqBroker();
        var created = new List<(ConnectionFactory Factory, FakeRabbitMqConnection Connection)>();
        return (broker, created);
    }

    private static RabbitMqTestHooks CreateHooksForHarness(
        FakeRabbitMqBroker broker,
        List<(ConnectionFactory Factory, FakeRabbitMqConnection Connection)> created)
        => new()
        {
            CreateConnectionOverride = (factory, _) =>
            {
                var conn = new FakeRabbitMqConnection(broker, factory.ClientProvidedName, factory.TopologyRecoveryFilter);
                lock (created)
                {
                    created.Add((factory, conn));
                }

                return Task.FromResult<IConnection>(conn);
            },
        };

    [Fact]
    public async Task SeparateConsumerConnection_DefaultsToTrue_AndSetterAfterStartThrows()
    {
        var transport = new RabbitMqTransport();
        Assert.True(transport.SeparateConsumerConnection);

        var (broker, created) = CreateDualConnectionHarness();
        transport.ConnectionString("amqp://guest:guest@localhost:5672/")
            .TestHooks = CreateHooksForHarness(broker, created);

        await using (transport)
        {
            await transport.Start("rmq");
            Assert.Throws<InvalidOperationException>(() => transport.SeparateConsumerConnection = false);
            await transport.Stop();
        }
    }

    [Theory]
    [InlineData(null, "aster-rmq-publish", "aster-rmq-consume")]
    [InlineData("orders-svc", "orders-svc-publish", "orders-svc-consume")]
    public async Task SeparateConsumerConnection_True_CreatesTwoConnectionsWithDistinctNonSecretNames(
        string? customName,
        string expectedPublishName,
        string expectedConsumeName)
    {
        const string secretPass = "SuperSecretPass_1234!";
        const string secretUser = "secretUser_5678";
        var (broker, created) = CreateDualConnectionHarness();

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = customName,
            SeparateConsumerConnection = true,
        }.ConnectionString($"amqp://{secretUser}:{secretPass}@localhost:5672/");
        transport.TestHooks = CreateHooksForHarness(broker, created);

        await transport.Start("rmq");

        Assert.Equal(2, created.Count);
        Assert.Contains(created, c => c.Factory.ClientProvidedName == expectedPublishName);
        Assert.Contains(created, c => c.Factory.ClientProvidedName == expectedConsumeName);
        foreach (var (factory, _) in created)
        {
            Assert.True(factory.AutomaticRecoveryEnabled);
            Assert.True(factory.TopologyRecoveryEnabled);
            Assert.DoesNotContain(secretPass, factory.ClientProvidedName ?? string.Empty, StringComparison.Ordinal);
            Assert.DoesNotContain(secretUser, factory.ClientProvidedName ?? string.Empty, StringComparison.Ordinal);
            Assert.DoesNotContain("amqp://", factory.ClientProvidedName ?? string.Empty, StringComparison.OrdinalIgnoreCase);
        }

        Assert.NotSame(transport.TryGetOpenConnection(), transport.TryGetOpenConsumerConnection());
        Assert.Equal(expectedPublishName, transport.TryGetOpenConnection()!.ClientProvidedName);
        Assert.Equal(expectedConsumeName, transport.TryGetOpenConsumerConnection()!.ClientProvidedName);

        await transport.Stop();
    }

    [Fact]
    public async Task SeparateConsumerConnection_False_CreatesSingleSharedConnectionWithRc2Name()
    {
        var (broker, created) = CreateDualConnectionHarness();

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "orders-svc",
            SeparateConsumerConnection = false,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = CreateHooksForHarness(broker, created);

        await transport.Start("rmq");

        Assert.Single(created);
        Assert.Equal("orders-svc", created[0].Factory.ClientProvidedName);
        Assert.Same(transport.TryGetOpenConnection(), transport.TryGetOpenConsumerConnection());

        await transport.Stop();
    }

    [Fact]
    public async Task DropConsumeConnection_DoesNotAffectPublish_AndHealthReflectsBoth()
    {
        var (broker, created) = CreateDualConnectionHarness();

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = CreateHooksForHarness(broker, created);

        await transport.Start("rmq");
        var pubConn = created.Single(c => c.Factory.ClientProvidedName == "svc-publish").Connection;
        var conConn = created.Single(c => c.Factory.ClientProvidedName == "svc-consume").Connection;

        var probe = (ITransportHealthProbe)transport;
        Assert.Equal(TransportHealthStatus.Healthy, probe.GetHealth().Status);

        // Drop ONLY the consumer connection.
        await conConn.SimulatePeerShutdownAsync();

        var degraded = probe.GetHealth();
        Assert.Equal(TransportHealthStatus.Degraded, degraded.Status);
        Assert.Equal("transport-recovering", degraded.Description);

        // Publish must still work uninterrupted on the publish connection.
        var pubRes = await transport.Publisher.Publish(CreateEnvelope("p-while-con-down"));
        Assert.True(pubRes.Confirmed);
        Assert.True(pubConn.IsOpen);
        Assert.Contains(broker.Published, p => p.ConnectionName == "svc-publish" && p.Properties.MessageId == "p-while-con-down");

        // Recover consumer connection -> health becomes Healthy again.
        await conConn.SimulateRecoverySucceededAsync();
        Assert.Equal(TransportHealthStatus.Healthy, probe.GetHealth().Status);

        await transport.Stop();
    }

    [Fact]
    public async Task DropPublishConnection_PausesDurableAndPreservesReplyConsume_AndHealthReflectsBoth()
    {
        var (broker, created) = CreateDualConnectionHarness();

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
            ConsumerAckBatchSize = 2,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(10),
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = CreateHooksForHarness(broker, created);

        await transport.Start("rmq");
        var pubConn = created.Single(c => c.Factory.ClientProvidedName == "svc-publish").Connection;
        var conConn = created.Single(c => c.Factory.ClientProvidedName == "svc-consume").Connection;

        var durableEp = new EndpointDefinition(
            "orders",
            "rmq",
            [new MessageContractId("orders.created", 1)],
            PrefetchCount: 16,
            ConcurrentMessageLimit: 4,
            Durable: true);
        await transport.Provisioner.Provision(durableEp);

        var replyEp = new EndpointDefinition(
            "aster.reply.isolation",
            "rmq",
            [],
            PrefetchCount: 16,
            ConcurrentMessageLimit: 2,
            Durable: false)
        {
            Temporary = true,
        };
        await transport.Provisioner.Provision(replyEp);

        var durableReceived = new ConcurrentQueue<string>();
        var durableDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var durableConsumer = transport.CreateConsumer(durableEp, (msg, _) =>
        {
            durableReceived.Enqueue(msg.Envelope.MessageId);
            if (durableReceived.Count == 2)
            {
                durableDone.TrySetResult();
            }

            return Task.CompletedTask;
        });

        var replyReceived = new ConcurrentQueue<string>();
        var twoRepliesReceived = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var replyConsumer = transport.CreateConsumer(replyEp, (msg, _) =>
        {
            replyReceived.Enqueue(msg.Envelope.MessageId);
            if (replyReceived.Count == 2)
            {
                twoRepliesReceived.TrySetResult();
            }

            return Task.CompletedTask;
        });

        await durableConsumer.Start();
        await replyConsumer.Start();
        var durableCh = conConn.Channels.Single(c => c.ConsumedQueue == durableEp.Name);
        var replyCh = conConn.Channels.Single(c => c.ConsumedQueue == replyEp.Name);

        var probe = (ITransportHealthProbe)transport;
        Assert.Equal(TransportHealthStatus.Healthy, probe.GetHealth().Status);

        // Drop ONLY the publish connection.
        await pubConn.SimulatePeerShutdownAsync();

        var degraded = probe.GetHealth();
        Assert.Equal(TransportHealthStatus.Degraded, degraded.Status);
        Assert.Equal("transport-recovering", degraded.Description);
        await Assert.ThrowsAsync<TransportUnavailableException>(() =>
            transport.Publisher.Publish(CreateEnvelope("pub-while-down")));

        // Consumer TCP connection remains open: temporary reply consumer stays attached and acking uninterrupted,
        // while durable consumer pauses so messages are not pulled/DLQ'd during publish outage.
        Assert.True(conConn.IsOpen);
        Assert.True(replyCh.IsOpen);
        await WaitUntilAsync(
            () => !durableCh.IsOpen || durableCh.OpsOrder.Any(op => op.StartsWith("cancel:", StringComparison.Ordinal)),
            "durable consumer paused while publish connection dropped");

        broker.Enqueue(replyEp.Name, CreateBrokerMessage("r-1"));
        broker.Enqueue(replyEp.Name, CreateBrokerMessage("r-2"));
        await twoRepliesReceived.Task.WaitAsync(SafetyTimeout);
        await WaitUntilAsync(() => replyCh.UnackedCount == 0, "reply consumer acked messages while publish connection was down");
        Assert.Contains(replyCh.Acks, a => a.Multiple);

        broker.Enqueue(durableEp.Name, CreateBrokerMessage("c-1"));
        broker.Enqueue(durableEp.Name, CreateBrokerMessage("c-2"));
        await Task.Delay(50);
        Assert.Empty(durableReceived);
        Assert.Empty(broker.DeadLetters);

        // Recover publish connection -> health Healthy, publish succeeds, and durable consumer automatically resumes.
        await pubConn.SimulateRecoverySucceededAsync();
        Assert.Equal(TransportHealthStatus.Healthy, probe.GetHealth().Status);
        var pubRes = await transport.Publisher.Publish(CreateEnvelope("pub-after-recover"));
        Assert.True(pubRes.Confirmed);

        await durableDone.Task.WaitAsync(SafetyTimeout);
        Assert.Empty(broker.DeadLetters);

        await replyConsumer.Stop();
        await durableConsumer.Stop();
        await transport.Stop();
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task AutomaticRecoveryFalse_LosingEitherConnection_FaultsTransport(bool dropConsumerConnection)
    {
        var (broker, created) = CreateDualConnectionHarness();

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            AutomaticRecovery = false,
            SeparateConsumerConnection = true,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = CreateHooksForHarness(broker, created);

        await transport.Start("rmq");
        var pubConn = created.Single(c => c.Factory.ClientProvidedName == "svc-publish").Connection;
        var conConn = created.Single(c => c.Factory.ClientProvidedName == "svc-consume").Connection;

        var target = dropConsumerConnection ? conConn : pubConn;
        await target.SimulatePeerShutdownAsync();

        var probe = (ITransportHealthProbe)transport;
        var health = probe.GetHealth();
        Assert.Equal(TransportHealthStatus.Unhealthy, health.Status);
        Assert.Equal("transport-faulted", health.Description);
        Assert.True(transport.IsFaulted);
        await Assert.ThrowsAsync<TransportUnavailableException>(() =>
            transport.Publisher.Publish(CreateEnvelope("after-fault")));

        await transport.Stop();
    }

    [Fact]
    public async Task Stop_DrainsConsumerAndFlushesAckBatch_BeforeClosingBothConnections()
    {
        var (broker, created) = CreateDualConnectionHarness();

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
            ConsumerAckBatchSize = 32,
            ConsumerAckFlushInterval = TimeSpan.FromSeconds(30),
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = CreateHooksForHarness(broker, created);

        await transport.Start("rmq");
        var pubConn = created.Single(c => c.Factory.ClientProvidedName == "svc-publish").Connection;
        var conConn = created.Single(c => c.Factory.ClientProvidedName == "svc-consume").Connection;

        var ep = new EndpointDefinition(
            "orders",
            "rmq",
            [new MessageContractId("orders.created", 1)],
            PrefetchCount: 64,
            ConcurrentMessageLimit: 4,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var m1Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseM1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var enteredCount = 0;
        var threeEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var completedCount = 0;
        var threeCompleted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var consumer = transport.CreateConsumer(ep, async (msg, ct) =>
        {
            if (Interlocked.Increment(ref enteredCount) == 3)
            {
                threeEntered.TrySetResult();
            }

            if (msg.Envelope.MessageId == "m-1")
            {
                m1Entered.TrySetResult();
                await releaseM1.Task.WaitAsync(ct).ConfigureAwait(false);
            }

            if (Interlocked.Increment(ref completedCount) == 3)
            {
                threeCompleted.TrySetResult();
            }
        });
        await consumer.Start();
        var conCh = conConn.LatestConsumerChannel!;

        try
        {
            broker.Enqueue("orders", CreateBrokerMessage("m-1"));
            broker.Enqueue("orders", CreateBrokerMessage("m-2"));
            broker.Enqueue("orders", CreateBrokerMessage("m-3"));

            // Ensure all 3 deliveries have entered OnReceivedAsync/handler (and are tracked in-flight)
            // BEFORE transport.Stop() transitions the consumer into Stopping and stops accepting new deliveries.
            await m1Entered.Task.WaitAsync(SafetyTimeout);
            await threeEntered.Task.WaitAsync(SafetyTimeout);
            var stopTask = transport.Stop();

            // While m-1 is still in-flight, Stop must not close consumer channel or connections yet.
            await Task.Delay(25);
            Assert.False(stopTask.IsCompleted);
            Assert.True(conConn.IsOpen);
            Assert.True(pubConn.IsOpen);

            releaseM1.TrySetResult();
            await threeCompleted.Task.WaitAsync(SafetyTimeout);
            await stopTask.WaitAsync(SafetyTimeout);
        }
        finally
        {
            releaseM1.TrySetResult();
        }

        Assert.False(conConn.IsOpen);
        Assert.False(pubConn.IsOpen);
        Assert.Contains(conCh.Acks, a => a.DeliveryTag == 3 && a.Multiple);
        var ackIdx = conCh.OpsOrder.ToList().FindIndex(op => op.StartsWith("ack:3:", StringComparison.Ordinal));
        var closeIdx = conCh.OpsOrder.ToList().FindIndex(op => op.StartsWith("close:", StringComparison.Ordinal));
        Assert.True(ackIdx >= 0 && closeIdx > ackIdx, "Batch ack must flush before consumer channel closes.");
    }

    [Fact]
    public async Task DeadLetterFromConsumer_UsesPublishConnectionBeforeAck_AndRejectsWithoutAckOnFailure()
    {
        var (broker, created) = CreateDualConnectionHarness();
        var events = new ConcurrentQueue<string>();

        broker.BeforeDeadLetterPublishAsync = () =>
        {
            events.Enqueue("before-dlq-publish");
            return Task.CompletedTask;
        };

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
            ConsumerAckBatchSize = 4,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(10),
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = CreateHooksForHarness(broker, created);

        await transport.Start("rmq");
        var conConn = created.Single(c => c.Factory.ClientProvidedName == "svc-consume").Connection;

        var ep = new EndpointDefinition(
            "orders",
            "rmq",
            [new MessageContractId("orders.created", 1)],
            PrefetchCount: 16,
            ConcurrentMessageLimit: 1,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var dlqHandled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var failedDlqHandled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var consumer = transport.CreateConsumer(ep, (msg, _) =>
        {
            if (msg.Envelope.MessageId == "poison-ok")
            {
                dlqHandled.TrySetResult();
                throw new InvalidOperationException("poison");
            }

            if (msg.Envelope.MessageId == "poison-fail-dlq")
            {
                failedDlqHandled.TrySetResult();
                throw new InvalidOperationException("poison2");
            }

            return Task.CompletedTask;
        });
        await consumer.Start();
        var conCh = conConn.LatestConsumerChannel!;

        // 1. Successful DLQ publish executes on publish connection BEFORE consumer acks tag 1.
        broker.Enqueue("orders", CreateBrokerMessage("poison-ok"));
        await dlqHandled.Task.WaitAsync(SafetyTimeout);
        await WaitUntilAsync(() => conCh.UnackedCount == 0, "tag 1 settled after DLQ publish");

        Assert.Single(broker.DeadLetters);
        Assert.Contains("before-dlq-publish", events);
        Assert.Contains(broker.Published, p =>
            p.Exchange == RabbitMqEnvelopeMapper.DeadLetterExchangeName
            && p.ConnectionName == "svc-publish"
            && p.Properties.MessageId == "poison-ok");
        Assert.Contains(conCh.Acks, a => a.DeliveryTag == 1 && !a.Multiple);

        // 2. Failed DLQ publish must NEVER ack; falls back to BasicReject(requeue: false).
        broker.DeadLetterPublishException = new IOException("dlq broker write failed");
        broker.Enqueue("orders", CreateBrokerMessage("poison-fail-dlq"));
        await failedDlqHandled.Task.WaitAsync(SafetyTimeout);
        await WaitUntilAsync(() => conCh.Rejects.Count == 1 && conCh.UnackedCount == 0, "tag 2 rejected on DLQ publish failure");

        Assert.DoesNotContain(conCh.Acks, a => a.DeliveryTag == 2);
        Assert.Contains(conCh.Rejects, r => r.DeliveryTag == 2 && !r.Requeue);

        await consumer.Stop();
        await transport.Stop();
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task Recovery_N1_CreatesNewChannelAndBatcher_RegainsBatchAcking_AndNeverAcksOldTags(bool autoRecoverOldChannel)
    {
        var (broker, created) = CreateDualConnectionHarness();
        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
            ConsumerAckBatchSize = 4,
            ConsumerAckFlushInterval = TimeSpan.FromSeconds(10),
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = CreateHooksForHarness(broker, created);

        await transport.Start("rmq");
        var conConn = created.Single(c => c.Factory.ClientProvidedName == "svc-consume").Connection;

        var ep = new EndpointDefinition(
            "orders",
            "rmq",
            [new MessageContractId("orders.created", 1)],
            PrefetchCount: 32,
            ConcurrentMessageLimit: 4,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var oldHandlerBlocked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseOldHandler = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var firstPassReady = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var postRecoveryBatchDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var m1Attempts = 0;
        var postRecoveryHandled = 0;
        var redeliveredIds = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);

        await using var consumer = transport.CreateConsumer(ep, async (msg, ct) =>
        {
            var id = msg.Envelope.MessageId;
            if (id == "m-1" && Interlocked.Increment(ref m1Attempts) == 1)
            {
                oldHandlerBlocked.TrySetResult();
                await releaseOldHandler.Task.WaitAsync(ct).ConfigureAwait(false);
                // Simulate handler completing or crashing AFTER channel shutdown/recovery.
                throw new SimulatedCrashException();
            }

            var count = redeliveredIds.AddOrUpdate(id, 1, (_, c) => c + 1);
            if (id is "m-2" or "m-3" && count == 1 && redeliveredIds.Count == 2)
            {
                firstPassReady.TrySetResult();
            }

            if (id.StartsWith("post-", StringComparison.Ordinal) && Interlocked.Increment(ref postRecoveryHandled) == 4)
            {
                postRecoveryBatchDone.TrySetResult();
            }
        });

        try
        {
            await consumer.Start();
            var ch1 = conConn.LatestConsumerChannel!;

            broker.Enqueue("orders", CreateBrokerMessage("m-1"));
            broker.Enqueue("orders", CreateBrokerMessage("m-2"));
            broker.Enqueue("orders", CreateBrokerMessage("m-3"));

            await oldHandlerBlocked.Task.WaitAsync(SafetyTimeout);
            await firstPassReady.Task.WaitAsync(SafetyTimeout);
            // All 3 remain unacked on ch1 because batchSize=4 and flushInterval=10s.
            Assert.Empty(ch1.Acks);

            // Simulate consumer connection loss + recovery (both with and without auto-recovering ch1).
            await conConn.SimulateConnectionDropAndRecoveryAsync(autoRecoverOldChannels: autoRecoverOldChannel);

            // ADR-035 N1: consumer must replace ch1 with a brand-new channel + new ChannelAckBatcher.
            await WaitUntilAsync(
                () => conConn.LatestConsumerChannel is { } latest && !ReferenceEquals(latest, ch1),
                "consumer created a fresh IChannel after connection recovery");

            var ch2 = conConn.LatestConsumerChannel!;
            Assert.NotSame(ch1, ch2);

            // Now let the stale old-channel handler throw SimulatedCrashException:
            // it MUST NOT nack or ack old delivery tag 1 on ch1 (even if auto-recovered) or ch2.
            releaseOldHandler.TrySetResult();
            await Task.Delay(30);
            Assert.True(ch2.IsOpen);
            Assert.Empty(ch1.Nacks);
            Assert.Empty(ch2.Nacks);

            // Redelivered m-1..m-3 plus one more message reach batch threshold 4 on ch2 -> batch ack multiple=true!
            var batchAcksBeforePost = transport.ConsumerBatchAckCount;
            for (var i = 1; i <= 4; i++)
            {
                broker.Enqueue("orders", CreateBrokerMessage($"post-{i}"));
            }

            await postRecoveryBatchDone.Task.WaitAsync(SafetyTimeout);
            await WaitUntilAsync(
                () => transport.ConsumerBatchAckCount > batchAcksBeforePost && ch2.Acks.Any(a => a.Multiple),
                "new channel batch-acked post-recovery deliveries with multiple=true");

            Assert.Contains(ch2.Acks, a => a.Multiple);
            Assert.True(transport.ConsumerBatchAckCount > batchAcksBeforePost);

            await consumer.Stop();
            Assert.Equal(0, ch2.UnackedCount);
            await transport.Stop();
        }
        finally
        {
            releaseOldHandler.TrySetResult();
        }
    }

    [Fact]
    public async Task TemporaryReplyEndpoint_ProvisionsAndConsumesOnConsumerConnection()
    {
        var (broker, created) = CreateDualConnectionHarness();

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = CreateHooksForHarness(broker, created);

        await transport.Start("rmq");
        var pubConn = created.Single(c => c.Factory.ClientProvidedName == "svc-publish").Connection;
        var conConn = created.Single(c => c.Factory.ClientProvidedName == "svc-consume").Connection;

        var replyEndpoint = new EndpointDefinition(
            "aster.reply." + Guid.NewGuid().ToString("N"),
            "rmq",
            [new MessageContractId("orders.reply", 1)],
            PrefetchCount: 16,
            ConcurrentMessageLimit: 4,
            Durable: false)
        {
            Temporary = true,
        };

        await transport.Provisioner.Provision(replyEndpoint);
        await using var consumer = transport.CreateConsumer(replyEndpoint, (_, _) => Task.CompletedTask);
        await consumer.Start();

        Assert.NotNull(conConn.LatestConsumerChannel);
        Assert.Equal(replyEndpoint.Name, conConn.LatestConsumerChannel!.ConsumedQueue);
        Assert.Null(pubConn.LatestConsumerChannel);
        // Provisioning channel for temporary endpoint must have been created on conConn, not pubConn.
        Assert.Empty(pubConn.Channels);
        Assert.True(conConn.Channels.Count >= 2);
        Assert.Equal(TransportHealthStatus.Healthy, ((ITransportHealthProbe)transport).GetHealth().Status);

        await consumer.Stop();
        await transport.Stop();
    }

    [Theory]
    [InlineData("ack")]
    [InlineData("nack")]
    [InlineData("reject")]
    public async Task StaleDelivery_WaitingOnChannelOpGate_NeverSettlesOnAutoRecoveredOldChannel(string settlementKind)
    {
        var (broker, created) = CreateDualConnectionHarness();
        var hooks = CreateHooksForHarness(broker, created);

        var ackBlocker = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var ackGateHeld = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var m2ReadyToSettle = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        // Default options (no RunContinuationsAsynchronously) so SetResult/SetException drives the continuation
        // synchronously inline past the outer IsGenerationActive check and straight into _channelOpGate.WaitAsync.
        var releaseM2 = new TaskCompletionSource();
        var m2Attempts = 0;
        var dlqHookCalls = 0;

        if (settlementKind is "ack" or "reject")
        {
            hooks.BeforeDeadLetterPublish = async () =>
            {
                if (Interlocked.Increment(ref dlqHookCalls) == 1)
                {
                    m2ReadyToSettle.TrySetResult();
                    await releaseM2.Task.ConfigureAwait(false);
                }
            };
        }

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
            ConsumerAckBatchSize = 1,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = hooks;

        await transport.Start("rmq");
        var conConn = created.Single(c => c.Factory.ClientProvidedName == "svc-consume").Connection;

        var ep = new EndpointDefinition(
            "orders",
            "rmq",
            [new MessageContractId("orders.created", 1)],
            PrefetchCount: 16,
            ConcurrentMessageLimit: 4,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        await using var consumer = transport.CreateConsumer(ep, async (msg, _) =>
        {
            if (msg.Envelope.MessageId == "m-2" && Interlocked.Increment(ref m2Attempts) == 1)
            {
                if (settlementKind == "nack")
                {
                    m2ReadyToSettle.TrySetResult();
                    await releaseM2.Task.ConfigureAwait(false);
                    return;
                }

                throw new InvalidOperationException("trigger-dlq");
            }
        });

        try
        {
            await consumer.Start();
            var ch1 = conConn.LatestConsumerChannel!;

            // Tag 1 settles first so auto-recovery redeliveries (tags 1..2) leave tag 3 absent on ch1.
            broker.Enqueue("orders", CreateBrokerMessage("m-0"));
            await WaitUntilAsync(() => ch1.Acks.Count == 1 && ch1.UnackedCount == 0, "m-0 acked as tag 1");

            // Tag 2 holds _channelOpGate inside ChannelAckBatcher.SendAckSafeAsync.
            ch1.AckWaitTask = ackBlocker.Task;
            ch1.OnBasicAckEntered = () => ackGateHeld.TrySetResult();
            broker.Enqueue("orders", CreateBrokerMessage("m-1"));
            await ackGateHeld.Task.WaitAsync(SafetyTimeout);
            ch1.OnBasicAckEntered = null;

            // Tag 3 enters settlement and pauses right before the outer IsGenerationActive / _channelOpGate boundary.
            broker.Enqueue("orders", CreateBrokerMessage("m-2"));
            await m2ReadyToSettle.Task.WaitAsync(SafetyTimeout);

            var enteredSafeSettlement = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            ch1.OnIsOpenChecked = () => enteredSafeSettlement.TrySetResult();

            switch (settlementKind)
            {
                case "ack":
                    releaseM2.SetResult();
                    break;
                case "nack":
                    releaseM2.SetException(new SimulatedCrashException());
                    break;
                case "reject":
                    releaseM2.SetException(new InvalidOperationException("dlq-publish-failed"));
                    break;
                default:
                    throw new ArgumentOutOfRangeException(nameof(settlementKind));
            }

            // Guarantee m-2 has passed the outer IsGenerationActive(0) check and entered Basic*SafeAsync
            // (blocking on _channelOpGate.WaitAsync) BEFORE shutting down ch1.
            await enteredSafeSettlement.Task.WaitAsync(SafetyTimeout);
            ch1.OnIsOpenChecked = null;

            // Ensure the paused SendAckSafeAsync exits cleanly via AlreadyClosedException when released.
            ch1.AckExceptionToThrow = new AlreadyClosedException(new ShutdownEventArgs(ShutdownInitiator.Peer, 200, "old channel closed"));
            ch1.ThrowOnFirstAckOnly = true;
            ch1.AckWaitTask = null;

            // Shut down consumer connection (ch1 closes -> batcher.OnChannelShutdown increments generation -> 1),
            // then simulate RabbitMQ.Client auto-recovering ch1 (ch1.IsOpen == true) before OnConnectionRecovered replaces it.
            await conConn.SimulatePeerShutdownAsync();
            ch1.SimulateAutoRecoverForTest();

            // Release _channelOpGate so the stale tag-3 handler runs its inner check.
            ackBlocker.SetResult();

            await WaitUntilAsync(
                () => ch1.CloseReason?.ReplyCode == Constants.PreconditionFailed || ch1.Acks.Count >= 3,
                "stale settlement failed with 406 or redelivered messages acked cleanly");

            await conConn.SimulateRecoverySucceededAsync(autoRecoverOldChannels: false);
            await WaitUntilAsync(
                () => conConn.LatestConsumerChannel is { } latest && !ReferenceEquals(latest, ch1),
                "consumer created a fresh IChannel after connection recovery");

            Assert.NotEqual<ushort?>(Constants.PreconditionFailed, ch1.CloseReason?.ReplyCode);
            Assert.DoesNotContain(ch1.Acks, a => a.DeliveryTag == 3);
            Assert.Empty(ch1.Nacks);
            Assert.Empty(ch1.Rejects);

            await consumer.Stop();
            await transport.Stop();
        }
        finally
        {
            releaseM2.TrySetCanceled();
            ackBlocker.TrySetResult();
        }
    }

    [Theory]
    [InlineData(16 * 1024 * 1024, false, 1, null, 16)]
    [InlineData(16 * 1024 * 1024, false, 16, null, 16)]
    [InlineData(256 * 1024, false, 1, null, 256)]
    [InlineData(256 * 1024, false, 16, null, 1024)]
    [InlineData(256 * 1024, true, 4, null, 16)]
    [InlineData(256 * 1024, true, 16, null, 64)]
    [InlineData(16 * 1024 * 1024, false, 16, 64, 64)]
    public async Task AttachConsumer_BasicQosAsync_UsesR11DefaultOrExplicitPrefetch(
        int maxMessageSizeBytes,
        bool temporary,
        int concurrency,
        int? configuredPrefetch,
        ushort expectedPrefetch)
    {
        var (broker, created) = CreateDualConnectionHarness();

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
            MaxMessageSizeBytes = maxMessageSizeBytes,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = CreateHooksForHarness(broker, created);

        await transport.Start("rmq");
        var conConn = created.Single(c => c.Factory.ClientProvidedName == "svc-consume").Connection;

        var ep = new EndpointDefinition(
            temporary ? "orders.reply" : "orders",
            "rmq",
            temporary ? [] : [new MessageContractId("orders.created", 1)],
            PrefetchCount: configuredPrefetch,
            ConcurrentMessageLimit: concurrency,
            Durable: !temporary)
        {
            Temporary = temporary,
        };
        await transport.Provisioner.Provision(ep);

        await using var consumer = transport.CreateConsumer(ep, (_, _) => Task.CompletedTask);
        await consumer.Start();

        var conCh = conConn.LatestConsumerChannel;
        Assert.NotNull(conCh);
        Assert.Equal(expectedPrefetch, conCh!.PrefetchCount);
        Assert.False(conCh.PrefetchGlobal);
        Assert.Equal((ushort)concurrency, conCh.DispatchConcurrency);

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task Recovery_ConsumerRecoveryCount_RemainsZeroUntilNewChannelAndBatcherAttached()
    {
        var (broker, created) = CreateDualConnectionHarness();
        var hooks = CreateHooksForHarness(broker, created);

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
            ConsumerAckBatchSize = 4,
            ConsumerAckFlushInterval = TimeSpan.FromSeconds(10),
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = hooks;

        await transport.Start("rmq");
        var conConn = created.Single(c => c.Factory.ClientProvidedName == "svc-consume").Connection;

        var ep = new EndpointDefinition(
            "orders",
            "rmq",
            [new MessageContractId("orders.created", 1)],
            PrefetchCount: 32,
            ConcurrentMessageLimit: 4,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var postRecoveryHandled = 0;
        var postRecoveryBatchDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var consumer = transport.CreateConsumer(ep, (msg, _) =>
        {
            if (msg.Envelope.MessageId.StartsWith("post-", StringComparison.Ordinal)
                && Interlocked.Increment(ref postRecoveryHandled) == 4)
            {
                postRecoveryBatchDone.TrySetResult();
            }

            return Task.CompletedTask;
        });

        var enteredRecoveryAfterBasicConsume = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseRecoveryAfterBasicConsume = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        try
        {
            await consumer.Start();
            var ch1 = conConn.LatestConsumerChannel!;
            Assert.Equal(0, transport.ConsumerRecoveryCount);

            hooks.AfterBasicConsume = async _ =>
            {
                enteredRecoveryAfterBasicConsume.TrySetResult();
                await releaseRecoveryAfterBasicConsume.Task.ConfigureAwait(false);
            };

            await conConn.SimulateConnectionDropAndRecoveryAsync(autoRecoverOldChannels: true);
            await enteredRecoveryAfterBasicConsume.Task.WaitAsync(SafetyTimeout);

            // ConsumerRecoveryCount must remain 0 until recovery finishes attaching the new channel and batcher.
            Assert.Equal(0, transport.ConsumerRecoveryCount);

            releaseRecoveryAfterBasicConsume.TrySetResult();

            await WaitUntilAsync(
                () => transport.ConsumerRecoveryCount == 1,
                "ConsumerRecoveryCount incremented after new channel and batcher attached");
            Assert.Equal(1, transport.ConsumerRecoveryCount);

            var ch2 = conConn.LatestConsumerChannel!;
            Assert.NotSame(ch1, ch2);

            var batchAcksBeforePost = transport.ConsumerBatchAckCount;
            for (var i = 1; i <= 4; i++)
            {
                broker.Enqueue("orders", CreateBrokerMessage($"post-{i}"));
            }

            await postRecoveryBatchDone.Task.WaitAsync(SafetyTimeout);
            await WaitUntilAsync(
                () => transport.ConsumerBatchAckCount > batchAcksBeforePost && ch2.Acks.Any(a => a.Multiple),
                "new channel batch-acked post-recovery deliveries with multiple=true");

            Assert.Contains(ch2.Acks, a => a.Multiple);
            Assert.True(transport.ConsumerBatchAckCount > batchAcksBeforePost);

            await consumer.Stop();
            Assert.Equal(0, ch2.UnackedCount);
            await transport.Stop();
        }
        finally
        {
            releaseRecoveryAfterBasicConsume.TrySetResult();
        }
    }

    [Fact]
    public async Task ConsumerConnection_Recovery_DisablesClientConsumerTopologyRecovery_PreventingDoubleRequeue()
    {
        var (broker, created) = CreateDualConnectionHarness();
        var hooks = CreateHooksForHarness(broker, created);

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
            ConsumerAckBatchSize = 8,
            ConsumerAckFlushInterval = TimeSpan.FromSeconds(10),
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = hooks;

        await transport.Start("rmq");
        var conEntry = created.Single(c => c.Factory.ClientProvidedName == "svc-consume");
        var conFactory = conEntry.Factory;
        var conConn = conEntry.Connection;

        Assert.True(conFactory.TopologyRecoveryEnabled);
        var recorded = new DummyRecordedConsumer("ctag-1", "orders", AutoAck: false, Exclusive: false, Arguments: null);
        Assert.False(conFactory.TopologyRecoveryFilter.ConsumerFilter(recorded));

        var ep = new EndpointDefinition(
            "orders",
            "rmq",
            [new MessageContractId("orders.created", 1)],
            PrefetchCount: 16,
            ConcurrentMessageLimit: 2,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var firstDeliveryEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirstDelivery = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var postRecoveryDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var deliveryCountsSeen = new ConcurrentQueue<int>();
        var firstSeen = 0;

        await using var consumer = transport.CreateConsumer(ep, async (msg, _) =>
        {
            deliveryCountsSeen.Enqueue(msg.DeliveryCount);
            if (Interlocked.Increment(ref firstSeen) == 1)
            {
                firstDeliveryEntered.TrySetResult();
                await releaseFirstDelivery.Task.ConfigureAwait(false);
                return;
            }

            postRecoveryDone.TrySetResult();
        });

        try
        {
            await consumer.Start();
            var ch1 = conConn.LatestConsumerChannel!;

            broker.Enqueue("orders", CreateBrokerMessage("m-1"));
            await firstDeliveryEntered.Task.WaitAsync(SafetyTimeout);

            // Simulate broker recovery honoring ConnectionFactory.TopologyRecoveryFilter.
            // With ConsumerFilter == false, RabbitMQ.Client does NOT auto-re-consume on ch1 before Aster closes ch1,
            // so m-1 is requeued cleanly once and delivered on ch2 with DeliveryCount == 2 (not 3).
            await conConn.SimulateConnectionDropAndRecoveryAsync(
                autoRecoverOldChannels: true,
                honorTopologyRecoveryFilter: true);

            await postRecoveryDone.Task.WaitAsync(SafetyTimeout);
            releaseFirstDelivery.TrySetResult();

            await WaitUntilAsync(
                () => transport.ConsumerRecoveryCount == 1,
                "consumer recovered on ch2");

            var ch2 = conConn.LatestConsumerChannel!;
            Assert.NotSame(ch1, ch2);
            Assert.Empty(ch1.Acks);
            Assert.Equal([1, 2], deliveryCountsSeen.OrderBy(x => x).ToArray());

            await consumer.Stop();
            await transport.Stop();
        }
        finally
        {
            releaseFirstDelivery.TrySetResult();
        }
    }

    [Fact]
    public async Task PublishConnection_Shutdown_PausesDurableConsumer_NoInfraDlq_AndResumesOnRecovery()
    {
        var (broker, created) = CreateDualConnectionHarness();
        var hooks = CreateHooksForHarness(broker, created);

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
            ConsumerAckBatchSize = 1,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = hooks;

        await transport.Start("rmq");
        var pubConn = created.Single(c => c.Factory.ClientProvidedName == "svc-publish").Connection;
        var conConn = created.Single(c => c.Factory.ClientProvidedName == "svc-consume").Connection;

        var ep = new EndpointDefinition(
            "orders",
            "rmq",
            [new MessageContractId("orders.created", 1)],
            PrefetchCount: 16,
            ConcurrentMessageLimit: 2,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var handled = new ConcurrentQueue<string>();
        await using var consumer = transport.CreateConsumer(ep, async (msg, ct) =>
        {
            await transport.Publisher.Publish(CreateEnvelope($"out-{msg.Envelope.MessageId}"), ct);
            handled.Enqueue(msg.Envelope.MessageId);
        });
        await consumer.Start();
        var ch1 = conConn.LatestConsumerChannel!;

        broker.Enqueue("orders", CreateBrokerMessage("m-1"));
        await WaitUntilAsync(() => handled.Count == 1, "m-1 handled before publish drop");

        // Drop ONLY publish connection: consumer MUST pause durable consumption (cancel/close channel)
        // and MUST NOT pull or dead-letter m-2..m-5 while publish connection is unavailable.
        await pubConn.SimulatePeerShutdownAsync();
        await WaitUntilAsync(
            () => !ch1.IsOpen || ch1.OpsOrder.Any(op => op.StartsWith("cancel:", StringComparison.Ordinal)),
            "durable consumer paused when publish connection dropped");

        for (var i = 2; i <= 5; i++)
        {
            broker.Enqueue("orders", CreateBrokerMessage($"m-{i}"));
        }

        await Task.Delay(100);
        Assert.Single(handled);
        Assert.Empty(broker.DeadLetters);
        Assert.Empty(ch1.Rejects);

        // Recover publish connection -> consumer automatically resumes and drains m-2..m-5 with zero loss and zero DLQ.
        await pubConn.SimulateRecoverySucceededAsync();
        await WaitUntilAsync(() => handled.Count == 5, "all remaining messages processed after publish connection recovery");
        await WaitUntilAsync(() => broker.QueueDepth("orders") == 0, "queue drained after resume");

        Assert.Empty(broker.DeadLetters);
        Assert.DoesNotContain(conConn.Channels, c => c.Rejects.Count > 0);

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task PublishConnection_Blocked_PausesDurableConsumer_NoInfraDlq_AndResumesOnUnblock()
    {
        var (broker, created) = CreateDualConnectionHarness();
        var hooks = CreateHooksForHarness(broker, created);

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
            ConsumerAckBatchSize = 1,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = hooks;

        await transport.Start("rmq");
        var pubConn = created.Single(c => c.Factory.ClientProvidedName == "svc-publish").Connection;
        var conConn = created.Single(c => c.Factory.ClientProvidedName == "svc-consume").Connection;

        var ep = new EndpointDefinition(
            "orders",
            "rmq",
            [new MessageContractId("orders.created", 1)],
            PrefetchCount: 16,
            ConcurrentMessageLimit: 2,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var firstEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var handled = new ConcurrentQueue<string>();

        await using var consumer = transport.CreateConsumer(ep, async (msg, ct) =>
        {
            if (msg.Envelope.MessageId == "in-flight-blocked")
            {
                firstEntered.TrySetResult();
                await releaseFirst.Task.ConfigureAwait(false);
            }

            await transport.Publisher.Publish(CreateEnvelope($"out-{msg.Envelope.MessageId}"), ct);
            handled.Enqueue(msg.Envelope.MessageId);
        });

        try
        {
            await consumer.Start();
            var ch1 = conConn.LatestConsumerChannel!;

            broker.Enqueue("orders", CreateBrokerMessage("in-flight-blocked"));
            await firstEntered.Task.WaitAsync(SafetyTimeout);

            // Simulate RabbitMQ connection.blocked alarm on publish connection.
            await pubConn.SimulateConnectionBlockedAsync("memory");

            var health = ((ITransportHealthProbe)transport).GetHealth();
            Assert.Equal(TransportHealthStatus.Degraded, health.Status);
            Assert.Equal("publish-connection-blocked", health.Description);

            await Assert.ThrowsAsync<TransportUnavailableException>(() =>
                transport.Publisher.Publish(CreateEnvelope("blocked-pub")));

            // Release in-flight handler so it attempts publish under blocked alarm -> TransportUnavailableException.
            // Must NOT be dead-lettered or basic.reject(requeue:false).
            releaseFirst.TrySetResult();

            await WaitUntilAsync(
                () => !ch1.IsOpen || ch1.OpsOrder.Any(op => op.StartsWith("cancel:", StringComparison.Ordinal)),
                "durable consumer paused while publish connection blocked");

            broker.Enqueue("orders", CreateBrokerMessage("queued-during-block-1"));
            broker.Enqueue("orders", CreateBrokerMessage("queued-during-block-2"));
            await Task.Delay(100);

            Assert.Empty(handled);
            Assert.Empty(broker.DeadLetters);
            Assert.Empty(ch1.Rejects);

            // Unblock publish connection -> Healthy and consumer resumes and processes all queued deliveries.
            await pubConn.SimulateConnectionUnblockedAsync();
            Assert.Equal(TransportHealthStatus.Healthy, ((ITransportHealthProbe)transport).GetHealth().Status);

            await WaitUntilAsync(() => handled.Count == 3, "in-flight and queued messages processed after unblock");
            await WaitUntilAsync(() => broker.QueueDepth("orders") == 0, "queue drained after unblock");

            Assert.Empty(broker.DeadLetters);
            Assert.DoesNotContain(conConn.Channels, c => c.Rejects.Count > 0);

            await consumer.Stop();
            await transport.Stop();
        }
        finally
        {
            releaseFirst.TrySetResult();
        }
    }

    [Fact]
    public async Task TemporaryReplyConsumer_RemainsAttached_WhenPublishConnectionBlockedOrDown()
    {
        var (broker, created) = CreateDualConnectionHarness();
        var hooks = CreateHooksForHarness(broker, created);

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
            ConsumerAckBatchSize = 1,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = hooks;

        await transport.Start("rmq");
        var pubConn = created.Single(c => c.Factory.ClientProvidedName == "svc-publish").Connection;
        var conConn = created.Single(c => c.Factory.ClientProvidedName == "svc-consume").Connection;

        var replyEp = new EndpointDefinition(
            "aster.reply.test",
            "rmq",
            [],
            PrefetchCount: 16,
            ConcurrentMessageLimit: 2,
            Durable: false)
        {
            Temporary = true,
        };
        await transport.Provisioner.Provision(replyEp);

        var replyCount = 0;
        await using var consumer = transport.CreateConsumer(replyEp, (_, _) =>
        {
            Interlocked.Increment(ref replyCount);
            return Task.CompletedTask;
        });
        await consumer.Start();
        var replyCh = conConn.LatestConsumerChannel!;

        await pubConn.SimulateConnectionBlockedAsync("memory");
        Assert.True(replyCh.IsOpen);
        broker.Enqueue(replyEp.Name, CreateBrokerMessage("reply-1"));
        await WaitUntilAsync(() => Volatile.Read(ref replyCount) == 1, "reply received while publish blocked");

        await pubConn.SimulateConnectionUnblockedAsync();
        await pubConn.SimulatePeerShutdownAsync();
        Assert.True(replyCh.IsOpen);
        broker.Enqueue(replyEp.Name, CreateBrokerMessage("reply-2"));
        await WaitUntilAsync(() => Volatile.Read(ref replyCount) == 2, "reply received while publish down");

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task SeparateConsumerConnection_False_ConnectionBlocked_PausesDurableConsumer_NoInfraDlq_AndResumesOnUnblock()
    {
        var (broker, created) = CreateDualConnectionHarness();
        var hooks = CreateHooksForHarness(broker, created);

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "shared",
            SeparateConsumerConnection = false,
            ConsumerAckBatchSize = 1,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = hooks;

        await transport.Start("rmq");
        Assert.Single(created);
        var sharedConn = created[0].Connection;

        var ep = new EndpointDefinition(
            "orders",
            "rmq",
            [new MessageContractId("orders.created", 1)],
            PrefetchCount: 16,
            ConcurrentMessageLimit: 2,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var firstEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var handled = new ConcurrentQueue<string>();

        await using var consumer = transport.CreateConsumer(ep, async (msg, ct) =>
        {
            if (msg.Envelope.MessageId == "in-flight-shared")
            {
                firstEntered.TrySetResult();
                await releaseFirst.Task.ConfigureAwait(false);
            }

            await transport.Publisher.Publish(CreateEnvelope($"out-{msg.Envelope.MessageId}"), ct);
            handled.Enqueue(msg.Envelope.MessageId);
        });

        try
        {
            await consumer.Start();
            var ch1 = sharedConn.LatestConsumerChannel!;

            broker.Enqueue("orders", CreateBrokerMessage("in-flight-shared"));
            await firstEntered.Task.WaitAsync(SafetyTimeout);

            await sharedConn.SimulateConnectionBlockedAsync("memory");

            var health = ((ITransportHealthProbe)transport).GetHealth();
            Assert.Equal(TransportHealthStatus.Degraded, health.Status);
            Assert.Equal("publish-connection-blocked", health.Description);

            releaseFirst.TrySetResult();

            await WaitUntilAsync(
                () => !ch1.IsOpen || ch1.OpsOrder.Any(op => op.StartsWith("cancel:", StringComparison.Ordinal)),
                "shared-connection durable consumer paused while blocked");

            broker.Enqueue("orders", CreateBrokerMessage("queued-shared-1"));
            await Task.Delay(100);

            Assert.Empty(handled);
            Assert.Empty(broker.DeadLetters);
            Assert.Empty(ch1.Rejects);

            await sharedConn.SimulateConnectionUnblockedAsync();
            Assert.Equal(TransportHealthStatus.Healthy, ((ITransportHealthProbe)transport).GetHealth().Status);

            await WaitUntilAsync(() => handled.Count == 2, "all shared-connection messages processed after unblock");
            await WaitUntilAsync(() => broker.QueueDepth("orders") == 0, "queue drained after shared unblock");
            Assert.Empty(broker.DeadLetters);

            await consumer.Stop();
            await transport.Stop();
        }
        finally
        {
            releaseFirst.TrySetResult();
        }
    }

    [Theory]
    [InlineData((ushort)4, 8, true)]
    [InlineData((ushort)2047, 8, false)]
    [InlineData((ushort)0, 8, false)]
    public async Task Start_ChecksPublisherChannelCountAgainstBrokerChannelMax_LogsWarning4020WhenExceeded(
        ushort brokerChannelMax,
        int publisherChannelCount,
        bool expectWarning)
    {
        var (broker, created) = CreateDualConnectionHarness();
        var logger = new EventCapturingLogger<RabbitMqTransport>();

        await using var transport = new RabbitMqTransport(logger)
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
            PublisherChannelCount = publisherChannelCount,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = new RabbitMqTestHooks
        {
            CreateConnectionOverride = (factory, _) =>
            {
                var conn = new FakeRabbitMqConnection(broker, factory.ClientProvidedName, factory.TopologyRecoveryFilter)
                {
                    ChannelMax = brokerChannelMax,
                };
                lock (created)
                {
                    created.Add((factory, conn));
                }

                return Task.FromResult<IConnection>(conn);
            },
        };

        await transport.Start("rmq");

        var hasWarning = logger.Entries.Any(e => e.EventId.Id == 4020 && e.LogLevel == LogLevel.Warning);
        Assert.Equal(expectWarning, hasWarning);

        await transport.Stop();
    }

    [Fact]
    public async Task AutorecoveringInnerSender_BlockedUnblockedAndShutdown_PausesAndResumesDurableConsumer()
    {
        var (broker, created) = CreateDualConnectionHarness();
        var logger = new EventCapturingLogger<RabbitMqTransport>();

        await using var transport = new RabbitMqTransport(logger)
        {
            ClientProvidedName = "wrapped",
            SeparateConsumerConnection = true,
            ConsumerAckBatchSize = 1,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = CreateHooksForHarness(broker, created);

        await transport.Start("rmq");
        var pubConn = created.Single(c => c.Factory.ClientProvidedName == "wrapped-publish").Connection;
        var innerSender = new FakeRabbitMqConnection(broker, "inner-sender");

        var ep = new EndpointDefinition(
            "orders",
            "rmq",
            [new MessageContractId("orders.created", 1)],
            PrefetchCount: 16,
            ConcurrentMessageLimit: 2,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var handled = new ConcurrentQueue<string>();
        await using var consumer = transport.CreateConsumer(ep, (msg, _) =>
        {
            handled.Enqueue(msg.Envelope.MessageId);
            return Task.CompletedTask;
        });
        await consumer.Start();
        var ch1 = created.Single(c => c.Factory.ClientProvidedName == "wrapped-consume").Connection.LatestConsumerChannel!;

        // RabbitMQ.Client AutorecoveringConnection forwards ConnectionBlockedAsync / ConnectionUnblockedAsync / ConnectionShutdownAsync
        // with sender = InnerConnection rather than the outer AutorecoveringConnection wrapper.
        await pubConn.SimulateConnectionBlockedAsync("memory", senderOverride: innerSender);
        var blockedHealth = ((ITransportHealthProbe)transport).GetHealth();
        Assert.Equal(TransportHealthStatus.Degraded, blockedHealth.Status);
        Assert.Equal("publish-connection-blocked", blockedHealth.Description);
        Assert.Contains(logger.Entries, e => e.EventId.Id == 4018);

        await WaitUntilAsync(() => !ch1.IsOpen, "durable consumer paused when inner sender raised ConnectionBlockedAsync");
        broker.Enqueue("orders", CreateBrokerMessage("during-inner-block"));
        await Task.Delay(80);
        Assert.Empty(handled);

        await pubConn.SimulateConnectionUnblockedAsync(senderOverride: innerSender);
        Assert.Equal(TransportHealthStatus.Healthy, ((ITransportHealthProbe)transport).GetHealth().Status);
        Assert.Contains(logger.Entries, e => e.EventId.Id == 4019);
        await WaitUntilAsync(() => handled.Count == 1, "durable consumer resumed when inner sender raised ConnectionUnblockedAsync");

        var ch2 = created.Single(c => c.Factory.ClientProvidedName == "wrapped-consume").Connection.LatestConsumerChannel!;
        await pubConn.SimulatePeerShutdownAsync(senderOverride: innerSender);
        await WaitUntilAsync(() => !ch2!.IsOpen, "durable consumer paused when inner sender raised ConnectionShutdownAsync");
        Assert.Equal(TransportHealthStatus.Degraded, ((ITransportHealthProbe)transport).GetHealth().Status);

        await pubConn.SimulateRecoverySucceededAsync();
        await WaitUntilAsync(
            () => created.Single(c => c.Factory.ClientProvidedName == "wrapped-consume").Connection.LatestConsumerChannel is { IsOpen: true } latest
                  && !ReferenceEquals(latest, ch2),
            "durable consumer resumed after publish recovery");

        await consumer.Stop();
        await transport.Stop();
    }

    private sealed class EventCapturingLogger<T> : ILogger<T>
    {
        private readonly ConcurrentQueue<(LogLevel LogLevel, EventId EventId, string Message)> _entries = new();

        public IReadOnlyList<(LogLevel LogLevel, EventId EventId, string Message)> Entries => _entries.ToArray();

        public IDisposable BeginScope<TState>(TState state) where TState : notnull => NullScope.Instance;

        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            => _entries.Enqueue((logLevel, eventId, formatter(state, exception)));

        private sealed class NullScope : IDisposable
        {
            public static readonly NullScope Instance = new();
            public void Dispose() { }
        }
    }

    private sealed record DummyRecordedConsumer(
        string ConsumerTag,
        string Queue,
        bool AutoAck,
        bool Exclusive,
        IDictionary<string, object?>? Arguments) : IRecordedConsumer;
}
