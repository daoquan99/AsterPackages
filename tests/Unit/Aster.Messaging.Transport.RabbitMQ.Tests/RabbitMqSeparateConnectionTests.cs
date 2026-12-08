using System.Collections.Concurrent;
using System.Text;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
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
    [InlineData(16 * 1024 * 1024, false, 1, null, 256)]
    [InlineData(16 * 1024 * 1024, false, 16, null, 1024)]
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
            MaxMessageBytes = maxMessageSizeBytes,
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

            // Unblock publish connection -> consumer remains Degraded ("durable-consumer-paused") during minimum pause dwell,
            // then resumes Healthy and processes all queued deliveries.
            await pubConn.SimulateConnectionUnblockedAsync();
            Assert.Equal("durable-consumer-paused", ((ITransportHealthProbe)transport).GetHealth().Description);
            await WaitUntilAsync(
                () => ((ITransportHealthProbe)transport).GetHealth().Status == TransportHealthStatus.Healthy,
                "health transitioned to Healthy after minimum pause dwell");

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
            Assert.Equal("durable-consumer-paused", ((ITransportHealthProbe)transport).GetHealth().Description);
            await WaitUntilAsync(
                () => ((ITransportHealthProbe)transport).GetHealth().Status == TransportHealthStatus.Healthy,
                "shared transport health transitioned to Healthy after minimum pause dwell");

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
        Assert.Equal("durable-consumer-paused", ((ITransportHealthProbe)transport).GetHealth().Description);
        Assert.Contains(logger.Entries, e => e.EventId.Id == 4019);
        await WaitUntilAsync(
            () => ((ITransportHealthProbe)transport).GetHealth().Status == TransportHealthStatus.Healthy,
            "inner-sender transport health returned to Healthy after minimum pause dwell");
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

    [Fact]
    public async Task SeparateConsumerConnection_False_BlockedThenDropThenRecoveryWithoutUnblock_ResumesDurableConsumer()
    {
        var (broker, created) = CreateDualConnectionHarness();
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 6, 0, 0, 0, TimeSpan.Zero));

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "shared",
            SeparateConsumerConnection = false,
            ConsumerAckBatchSize = 1,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
            TimeProvider = fakeTime,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = CreateHooksForHarness(broker, created);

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

        var handled = new ConcurrentQueue<string>();
        await using var consumer = transport.CreateConsumer(ep, (msg, _) =>
        {
            handled.Enqueue(msg.Envelope.MessageId);
            return Task.CompletedTask;
        });
        await consumer.Start();
        var ch1 = sharedConn.LatestConsumerChannel!;

        broker.Enqueue("orders", CreateBrokerMessage("m-1"));
        await WaitUntilAsync(() => handled.Count == 1, "m-1 processed before block");

        // Block shared connection -> durable consumer pauses.
        await sharedConn.SimulateConnectionBlockedAsync("memory");
        Assert.Equal(TransportHealthStatus.Degraded, ((ITransportHealthProbe)transport).GetHealth().Status);
        Assert.Equal("publish-connection-blocked", ((ITransportHealthProbe)transport).GetHealth().Description);
        await WaitUntilAsync(() => !ch1.IsOpen, "shared consumer channel closed on block");

        broker.Enqueue("orders", CreateBrokerMessage("m-2"));
        broker.Enqueue("orders", CreateBrokerMessage("m-3"));
        await Task.Delay(50);
        Assert.Single(handled);

        // Shared connection drops before Unblocked arrives (even if ConnectionUnblockedAsync fires while closed, it is ignored).
        await sharedConn.SimulatePeerShutdownAsync();
        await sharedConn.SimulateConnectionUnblockedAsync();
        Assert.Equal(TransportHealthStatus.Degraded, ((ITransportHealthProbe)transport).GetHealth().Status);
        Assert.Equal("transport-recovering", ((ITransportHealthProbe)transport).GetHealth().Description);

        // Connection recovers WITHOUT another Unblocked event -> durable consumer MUST resume and drain queued messages.
        await sharedConn.SimulateRecoverySucceededAsync(autoRecoverOldChannels: true, honorTopologyRecoveryFilter: true);

        await WaitUntilAsync(() => handled.Count == 3, "shared durable consumer resumed and processed queued messages after recovery");
        await WaitUntilAsync(() => broker.QueueDepth("orders") == 0, "queue drained");
        Assert.Equal(TransportHealthStatus.Healthy, ((ITransportHealthProbe)transport).GetHealth().Status);
        Assert.Empty(broker.DeadLetters);

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task SeparateConsumerConnection_True_BlockedThenDropThenRecoveryWithoutUnblock_ResumesDurableConsumer()
    {
        var (broker, created) = CreateDualConnectionHarness();
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 6, 0, 0, 0, TimeSpan.Zero));

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
            ConsumerAckBatchSize = 1,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
            TimeProvider = fakeTime,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = CreateHooksForHarness(broker, created);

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
        await using var consumer = transport.CreateConsumer(ep, (msg, _) =>
        {
            handled.Enqueue(msg.Envelope.MessageId);
            return Task.CompletedTask;
        });
        await consumer.Start();
        var ch1 = conConn.LatestConsumerChannel!;

        broker.Enqueue("orders", CreateBrokerMessage("m-1"));
        await WaitUntilAsync(() => handled.Count == 1, "m-1 processed before block");

        // Block publish connection -> durable consumer pauses.
        await pubConn.SimulateConnectionBlockedAsync("memory");
        await WaitUntilAsync(() => !ch1.IsOpen, "durable consumer paused on publish block");

        broker.Enqueue("orders", CreateBrokerMessage("m-2"));
        broker.Enqueue("orders", CreateBrokerMessage("m-3"));
        await Task.Delay(50);
        Assert.Single(handled);

        // Consumer connection drops and recovers while publish is still blocked -> consumer must remain paused.
        await conConn.SimulateConnectionDropAndRecoveryAsync(autoRecoverOldChannels: true, honorTopologyRecoveryFilter: true);
        await Task.Delay(50);
        Assert.Single(handled);

        // Publish connection drops before Unblocked arrives, then recovers WITHOUT Unblocked -> consumer must resume.
        await pubConn.SimulatePeerShutdownAsync();
        await pubConn.SimulateConnectionUnblockedAsync();
        await pubConn.SimulateRecoverySucceededAsync();

        await WaitUntilAsync(() => handled.Count == 3, "durable consumer resumed after publish recovery without unblock");
        await WaitUntilAsync(() => broker.QueueDepth("orders") == 0, "queue drained");
        Assert.Equal(TransportHealthStatus.Healthy, ((ITransportHealthProbe)transport).GetHealth().Status);
        Assert.Empty(broker.DeadLetters);

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task HealthProbe_WhenDurableConsumerPausedAndConnectionOpen_ReportsDegraded()
    {
        var (broker, created) = CreateDualConnectionHarness();
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 6, 0, 0, 0, TimeSpan.Zero));
        var hooks = CreateHooksForHarness(broker, created);
        var failTimeout = 1;
        hooks.BeforeBasicPublish = ct => Volatile.Read(ref failTimeout) == 1
            ? Task.Delay(Timeout.InfiniteTimeSpan, ct)
            : Task.CompletedTask;

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = false,
            PublishTimeout = TimeSpan.FromMilliseconds(80),
            ConsumerAckBatchSize = 1,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
            TimeProvider = fakeTime,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = hooks;

        await transport.Start("rmq");
        var probe = (ITransportHealthProbe)transport;

        var ep = new EndpointDefinition(
            "orders",
            "rmq",
            [new MessageContractId("orders.created", 1)],
            PrefetchCount: 16,
            ConcurrentMessageLimit: 1,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var handled = new ConcurrentQueue<string>();
        await using var consumer = transport.CreateConsumer(ep, async (msg, ct) =>
        {
            await transport.Publisher.Publish(CreateEnvelope($"out-{msg.Envelope.MessageId}"), ct);
            handled.Enqueue(msg.Envelope.MessageId);
        });
        await consumer.Start();
        var ch1 = created[0].Connection.LatestConsumerChannel!;

        broker.Enqueue("orders", CreateBrokerMessage("m-timeout"));
        await WaitUntilAsync(() => !ch1.IsOpen, "consumer paused after publish-confirm timeout");

        // Publish connection is still open and not blocked, yet durable consumer is paused -> health MUST be Degraded.
        var pausedHealth = probe.GetHealth();
        Assert.Equal(TransportHealthStatus.Degraded, pausedHealth.Status);
        Assert.Equal("durable-consumer-paused", pausedHealth.Description);

        // Allow publish to succeed and advance past pause dwell -> resumes and returns Healthy.
        Volatile.Write(ref failTimeout, 0);
        fakeTime.Advance(TimeSpan.FromSeconds(15));

        await WaitUntilAsync(() => handled.Count == 1, "message retried and processed after resume");
        await WaitUntilAsync(() => probe.GetHealth().Status == TransportHealthStatus.Healthy, "health returned to Healthy after resume");

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task OnPublishConnectionUnavailable_WhenPublishAlreadyOperational_DoesNotPauseOrStrandDelivery()
    {
        var (broker, created) = CreateDualConnectionHarness();

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
            ConsumerAckBatchSize = 1,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = CreateHooksForHarness(broker, created);

        await transport.Start("rmq");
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
        await using var consumer = (RabbitMqTransportConsumer)transport.CreateConsumer(ep, (msg, _) =>
        {
            handled.Enqueue(msg.Envelope.MessageId);
            return Task.CompletedTask;
        });
        await consumer.Start();
        var ch1 = conConn.LatestConsumerChannel!;

        // Simulate stale check-then-act call arriving AFTER publish connection is already operational.
        consumer.OnPublishConnectionUnavailable("stale-race");
        await Task.Delay(50);

        Assert.True(ch1.IsOpen);
        Assert.Equal(TransportHealthStatus.Healthy, ((ITransportHealthProbe)transport).GetHealth().Status);

        broker.Enqueue("orders", CreateBrokerMessage("after-stale-call"));
        await WaitUntilAsync(() => handled.Count == 1, "consumer still active and processes delivery");

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task PublishConfirmTimeout_InsideDurableConsumerHandler_PausesConsumerWithoutInfraDlq_AndAutoResumes()
    {
        var (broker, created) = CreateDualConnectionHarness();
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 6, 0, 0, 0, TimeSpan.Zero));
        var hooks = CreateHooksForHarness(broker, created);
        var hangPublish = 1;
        hooks.BeforeBasicPublish = ct => Volatile.Read(ref hangPublish) == 1
            ? Task.Delay(Timeout.InfiniteTimeSpan, ct)
            : Task.CompletedTask;

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
            PublishTimeout = TimeSpan.FromMilliseconds(80),
            ConsumerAckBatchSize = 1,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
            TimeProvider = fakeTime,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = hooks;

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

        var handled = new ConcurrentQueue<string>();
        await using var consumer = transport.CreateConsumer(ep, async (msg, ct) =>
        {
            await transport.Publisher.Publish(CreateEnvelope($"out-{msg.Envelope.MessageId}"), ct);
            handled.Enqueue(msg.Envelope.MessageId);
        });
        await consumer.Start();
        var ch1 = conConn.LatestConsumerChannel!;

        broker.Enqueue("orders", CreateBrokerMessage("confirm-to-1"));
        broker.Enqueue("orders", CreateBrokerMessage("confirm-to-2"));

        await WaitUntilAsync(() => !ch1.IsOpen, "consumer paused after confirm timeout");
        Assert.Empty(handled);
        Assert.Empty(broker.DeadLetters);
        Assert.Empty(ch1.Rejects);

        Volatile.Write(ref hangPublish, 0);
        fakeTime.Advance(TimeSpan.FromSeconds(15));

        await WaitUntilAsync(() => handled.Count == 2, "both messages processed after confirm-timeout auto-resume");
        Assert.Empty(broker.DeadLetters);
        Assert.DoesNotContain(conConn.Channels, c => c.Rejects.Count > 0);

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task PublishConfirmTimeout_DuringDlqPublish_PausesConsumerWithoutBasicReject_AndAutoResumes()
    {
        var (broker, created) = CreateDualConnectionHarness();
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 6, 0, 0, 0, TimeSpan.Zero));
        var hangDlqPublish = 1;
        broker.BeforeBasicPublishAsync = (exchange, _, ct) =>
            exchange == RabbitMqEnvelopeMapper.DeadLetterExchangeName && Volatile.Read(ref hangDlqPublish) == 1
                ? Task.Delay(Timeout.InfiniteTimeSpan, ct)
                : Task.CompletedTask;

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
            PublishTimeout = TimeSpan.FromMilliseconds(80),
            ConsumerAckBatchSize = 1,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
            TimeProvider = fakeTime,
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

        var attempts = 0;
        await using var consumer = transport.CreateConsumer(ep, (_, _) =>
        {
            Interlocked.Increment(ref attempts);
            throw new InvalidOperationException("poison");
        });
        await consumer.Start();
        var ch1 = conConn.LatestConsumerChannel!;

        broker.Enqueue("orders", CreateBrokerMessage("poison-timeout"));
        await WaitUntilAsync(() => !ch1.IsOpen, "consumer paused when DLQ publish confirm timed out");

        // Must NOT call BasicReject(requeue:false) on confirm timeout while paused.
        Assert.Empty(ch1.Rejects);
        Assert.Empty(broker.DeadLetters);

        Volatile.Write(ref hangDlqPublish, 0);
        fakeTime.Advance(TimeSpan.FromSeconds(15));

        await WaitUntilAsync(() => broker.DeadLetters.Count == 1, "poison message cleanly dead-lettered after auto-resume");
        Assert.True(Volatile.Read(ref attempts) >= 2);
        Assert.DoesNotContain(conConn.Channels, c => c.Rejects.Count > 0);

        await consumer.Stop();
        await transport.Stop();
    }

    [Theory]
    [InlineData(false, TransportHealthStatus.Unhealthy, "transport-faulted")]
    [InlineData(true, TransportHealthStatus.Degraded, "transport-recovering")]
    public async Task AttachConnection_WhenClosedBeforeEventSubscription_ReflectsClosedState(
        bool automaticRecovery,
        TransportHealthStatus expectedStatus,
        string expectedDescription)
    {
        var broker = new FakeRabbitMqBroker();
        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = false,
            AutomaticRecovery = automaticRecovery,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = new RabbitMqTestHooks
        {
            CreateConnectionOverride = async (factory, _) =>
            {
                var conn = new FakeRabbitMqConnection(broker, factory.ClientProvidedName, factory.TopologyRecoveryFilter);
                // Connection drops BEFORE AttachConnectionAsync subscribes to ConnectionShutdownAsync.
                await conn.SimulatePeerShutdownAsync().ConfigureAwait(false);
                return conn;
            },
        };

        await transport.Start("rmq");
        var health = ((ITransportHealthProbe)transport).GetHealth();
        Assert.Equal(expectedStatus, health.Status);
        Assert.Equal(expectedDescription, health.Description);

        await transport.Stop();
    }

    [Fact]
    public async Task FlappingMemoryAlarm_HoldsMinimumPauseWithHysteresis_PreventsRepeatedRequeueAndDeliveryCountGrowth()
    {
        var (broker, created) = CreateDualConnectionHarness();
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 6, 0, 0, 0, TimeSpan.Zero));

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
            ConsumerAckBatchSize = 1,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
            TimeProvider = fakeTime,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = CreateHooksForHarness(broker, created);

        await transport.Start("rmq");
        var pubConn = created.Single(c => c.Factory.ClientProvidedName == "svc-publish").Connection;
        var conConn = created.Single(c => c.Factory.ClientProvidedName == "svc-consume").Connection;

        var ep = new EndpointDefinition(
            "orders",
            "rmq",
            [new MessageContractId("orders.created", 1)],
            PrefetchCount: 8,
            ConcurrentMessageLimit: 1,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var firstInFlight = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var maxDeliveryCountById = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        var completed = new ConcurrentQueue<string>();
        var firstAttempts = 0;

        await using var consumer = transport.CreateConsumer(ep, async (msg, ct) =>
        {
            var id = msg.Envelope.MessageId;
            maxDeliveryCountById.AddOrUpdate(id, msg.DeliveryCount, (_, prev) => Math.Max(prev, msg.DeliveryCount));
            if (id == "m-1" && Interlocked.Increment(ref firstAttempts) == 1)
            {
                firstInFlight.TrySetResult();
                await releaseFirst.Task.ConfigureAwait(false);
                throw new TransportUnavailableException("blocked");
            }

            completed.Enqueue(id);
        });

        try
        {
            await consumer.Start();
            var ch1 = conConn.LatestConsumerChannel!;

            broker.Enqueue("orders", CreateBrokerMessage("m-1"));
            await firstInFlight.Task.WaitAsync(SafetyTimeout);
            broker.Enqueue("orders", CreateBrokerMessage("m-2"));
            broker.Enqueue("orders", CreateBrokerMessage("m-3"));
            broker.Enqueue("orders", CreateBrokerMessage("m-4"));

            // Trigger 8 rapid Blocked <-> Unblocked flaps (50 ms apart).
            await pubConn.SimulateConnectionBlockedAsync("memory");
            releaseFirst.TrySetResult();
            await WaitUntilAsync(() => !ch1.IsOpen, "ch1 paused on initial block");

            for (var flap = 0; flap < 8; flap++)
            {
                fakeTime.Advance(TimeSpan.FromMilliseconds(50));
                await pubConn.SimulateConnectionUnblockedAsync();
                // Health MUST stay Degraded ("durable-consumer-paused") while holding minimum pause dwell.
                var holdHealth = ((ITransportHealthProbe)transport).GetHealth();
                Assert.Equal(TransportHealthStatus.Degraded, holdHealth.Status);
                Assert.Equal("durable-consumer-paused", holdHealth.Description);

                fakeTime.Advance(TimeSpan.FromMilliseconds(50));
                await pubConn.SimulateConnectionBlockedAsync("memory");
            }

            // During the entire flap storm, consumer MUST NOT re-attach or requeue repeatedly.
            Assert.Equal(0, transport.ConsumerRecoveryCount);
            Assert.Single(conConn.Channels);
            Assert.Empty(completed);

            // Final unblock, still within escalated hysteresis dwell -> remains paused until dwell passes.
            await pubConn.SimulateConnectionUnblockedAsync();
            Assert.Equal(0, transport.ConsumerRecoveryCount);

            // Advance past escalated dwell -> resumes ONCE and drains all 4 messages with DeliveryCount <= 2 (not 8+).
            fakeTime.Advance(TimeSpan.FromSeconds(15));
            await WaitUntilAsync(() => completed.Count == 4, "all messages processed once alarm stabilized");
            await WaitUntilAsync(() => broker.QueueDepth("orders") == 0, "queue drained");

            Assert.Equal(1, transport.ConsumerRecoveryCount);
            Assert.Equal(2, conConn.Channels.Count);
            Assert.All(maxDeliveryCountById, kvp => Assert.True(kvp.Value <= 2, $"Expected DeliveryCount <= 2 for {kvp.Key}, got {kvp.Value}."));

            await consumer.Stop();
            await transport.Stop();
        }
        finally
        {
            releaseFirst.TrySetResult();
        }
    }

    [Fact]
    public async Task OnPublishConnectionAvailable_WhenPublishIsUnavailable_KeepsConsumerPausedWithoutSpuriousResumeLog()
    {
        var (broker, created) = CreateDualConnectionHarness();
        var logger = new EventCapturingLogger<RabbitMqTransport>();

        await using var transport = new RabbitMqTransport(logger)
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
            ConsumerAckBatchSize = 1,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = CreateHooksForHarness(broker, created);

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
        await using var consumer = (RabbitMqTransportConsumer)transport.CreateConsumer(ep, (msg, _) =>
        {
            handled.Enqueue(msg.Envelope.MessageId);
            return Task.CompletedTask;
        });
        await consumer.Start();
        var ch1 = conConn.LatestConsumerChannel!;

        await pubConn.SimulateConnectionBlockedAsync("memory");
        await WaitUntilAsync(() => !ch1.IsOpen, "consumer paused on block");
        var logsBefore = logger.Entries.Count(e => e.EventId.Id == 4023);

        // Stale OnPublishConnectionAvailable arriving while publish is STILL blocked must NOT clear pause or log 4023.
        consumer.OnPublishConnectionAvailable();
        await Task.Delay(50);

        Assert.Equal(logsBefore, logger.Entries.Count(e => e.EventId.Id == 4023));
        Assert.Equal("publish-connection-blocked", ((ITransportHealthProbe)transport).GetHealth().Description);
        broker.Enqueue("orders", CreateBrokerMessage("while-still-blocked"));
        await Task.Delay(50);
        Assert.Empty(handled);

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task AttachConnection_WhenConnectionBlockedFiresDuringEventSubscription_RetainsBlockedState()
    {
        var broker = new FakeRabbitMqBroker();
        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = false,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = new RabbitMqTestHooks
        {
            CreateConnectionOverride = (factory, _) =>
            {
                var conn = new FakeRabbitMqConnection(broker, factory.ClientProvidedName, factory.TopologyRecoveryFilter)
                {
                    OnConnectionBlockedSubscribed = c =>
                        c.SimulateConnectionBlockedAsync("early-memory-alarm").GetAwaiter().GetResult(),
                };
                return Task.FromResult<IConnection>(conn);
            },
        };

        await transport.Start("rmq");
        var health = ((ITransportHealthProbe)transport).GetHealth();
        Assert.Equal(TransportHealthStatus.Degraded, health.Status);
        Assert.Equal("publish-connection-blocked", health.Description);

        await transport.Stop();
    }

    [Fact]
    public async Task PublishBlockedCts_RepeatedBlockUnblockRecoveryCycles_WithConcurrentPublishes_NeverThrowsObjectDisposed()
    {
        var (broker, created) = CreateDualConnectionHarness();
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 6, 0, 0, 0, TimeSpan.Zero));
        TaskCompletionSource? inFlightEntered = null;
        TaskCompletionSource? releaseInFlight = null;

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
            PublisherChannelCount = 2,
            TimeProvider = fakeTime,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        var hooks = CreateHooksForHarness(broker, created);
        hooks.BeforeBasicPublish = async ct =>
        {
            var entered = Volatile.Read(ref inFlightEntered);
            var release = Volatile.Read(ref releaseInFlight);
            if (entered is not null && release is not null)
            {
                entered.TrySetResult();
                await release.Task.ConfigureAwait(false);
                ct.ThrowIfCancellationRequested();
            }
        };
        transport.TestHooks = hooks;

        await transport.Start("rmq");
        var pubConn = created.Single(c => c.Factory.ClientProvidedName == "svc-publish").Connection;

        for (var cycle = 0; cycle < 10; cycle++)
        {
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            Volatile.Write(ref inFlightEntered, entered);
            Volatile.Write(ref releaseInFlight, release);

            var pubTask = transport.Publisher.Publish(CreateEnvelope($"in-flight-{cycle}"));
            await entered.Task.WaitAsync(SafetyTimeout);

            // Replace/dispose _publishBlockedCts across Block -> Unblock -> DropAndRecovery WHILE pubTask still holds linked timeoutCts.
            await pubConn.SimulateConnectionBlockedAsync("memory");
            await pubConn.SimulateConnectionUnblockedAsync();
            await pubConn.SimulateConnectionDropAndRecoveryAsync();

            release.TrySetResult();
            await Assert.ThrowsAsync<TransportUnavailableException>(() => pubTask).WaitAsync(SafetyTimeout);
        }

        Volatile.Write(ref inFlightEntered, null);
        Volatile.Write(ref releaseInFlight, null);
        var finalResult = await transport.Publisher.Publish(CreateEnvelope("final-ok"));
        Assert.True(finalResult.Confirmed && finalResult.Routed);

        await transport.Stop();
    }

    [Fact]
    public async Task DeadLetterAndAck_WhenPublishRecoversBeforePauseCheck_DeadLettersWithoutStrandingUnacked()
    {
        var (broker, created) = CreateDualConnectionHarness();
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 6, 0, 0, 0, TimeSpan.Zero));

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
            ConsumerAckBatchSize = 1,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
            TimeProvider = fakeTime,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = CreateHooksForHarness(broker, created);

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

        var enteredHandler = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseHandler = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var consumer = transport.CreateConsumer(ep, async (msg, _) =>
        {
            if (msg.Envelope.MessageId == "poison-race")
            {
                enteredHandler.TrySetResult();
                await releaseHandler.Task.ConfigureAwait(false);
                throw new InvalidOperationException("poison-business-error");
            }
        });

        try
        {
            await consumer.Start();
            var ch1 = conConn.LatestConsumerChannel!;

            broker.Enqueue("orders", CreateBrokerMessage("poison-race"));
            await enteredHandler.Task.WaitAsync(SafetyTimeout);

            // Simulate publish becoming unavailable then recovering while handler is finishing and about to throw business error.
            await pubConn.SimulatePeerShutdownAsync();
            await pubConn.SimulateRecoverySucceededAsync();
            await WaitUntilAsync(
                () => conConn.LatestConsumerChannel is { IsOpen: true } latest && !ReferenceEquals(latest, ch1),
                "consumer recovered after publish recovery");

            var ch2 = conConn.LatestConsumerChannel!;
            releaseHandler.TrySetResult();

            // Wait until the redelivered poison-race finishes on ch2 with publish operational: MUST dead-letter cleanly and leave 0 unacked.
            await WaitUntilAsync(() => broker.DeadLetters.Count == 1 && ch2.UnackedCount == 0, "poison message dead-lettered without stranding unacked");
            Assert.Equal(TransportHealthStatus.Healthy, ((ITransportHealthProbe)transport).GetHealth().Status);

            await consumer.Stop();
            await transport.Stop();
        }
        finally
        {
            releaseHandler.TrySetResult();
        }
    }

    [Fact]
    public async Task CreatedDurableConsumer_WhenConsumerRecoversDuringPublishOutage_ResumesCleanlyOnStart()
    {
        var (broker, created) = CreateDualConnectionHarness();
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 6, 0, 0, 0, TimeSpan.Zero));

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
            ConsumerAckBatchSize = 1,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
            TimeProvider = fakeTime,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = CreateHooksForHarness(broker, created);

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

        var delivered = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        // Consumer is intentionally created but NOT started yet (_state == ConsumerState.Created).
        await using var consumer = transport.CreateConsumer(ep, (msg, _) =>
        {
            delivered.TrySetResult(msg.Envelope.MessageId);
            return Task.CompletedTask;
        });

        await pubConn.SimulateConnectionBlockedAsync("memory");
        await conConn.SimulateConnectionDropAndRecoveryAsync();
        await pubConn.SimulateConnectionUnblockedAsync();
        fakeTime.Advance(TimeSpan.FromSeconds(2));
        await WaitUntilAsync(
            () => ((ITransportHealthProbe)transport).GetHealth().Status == TransportHealthStatus.Healthy,
            "transport healthy before consumer.Start()");

        broker.Enqueue("orders", CreateBrokerMessage("m-after-created-recovery"));
        await consumer.Start();

        Assert.Equal("m-after-created-recovery", await delivered.Task.WaitAsync(SafetyTimeout));
        var health = ((ITransportHealthProbe)transport).GetHealth();
        Assert.Equal(TransportHealthStatus.Healthy, health.Status);
        Assert.Equal("healthy", health.Description);

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task StartingTransport_PublishBlockedThenUnblockedBeforeStartCompletes_ClearsHoldAndStartsHealthy()
    {
        var (broker, created) = CreateDualConnectionHarness();
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 6, 0, 0, 0, TimeSpan.Zero));
        var publishAttached = new TaskCompletionSource<FakeRabbitMqConnection>(TaskCreationOptions.RunContinuationsAsynchronously);
        var allowConsumeConnect = new TaskCompletionSource<FakeRabbitMqConnection>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
            ConnectMode = RabbitMqStartupConnectMode.Block,
            ConsumerAckBatchSize = 1,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
            TimeProvider = fakeTime,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        FakeRabbitMqConnection? capturedPubConn = null;
        transport.TestHooks = new RabbitMqTestHooks
        {
            CreateConnectionOverride = async (factory, _) =>
            {
                var conn = new FakeRabbitMqConnection(broker, factory.ClientProvidedName, factory.TopologyRecoveryFilter);
                lock (created)
                {
                    created.Add((factory, conn));
                }

                if (factory.ClientProvidedName == "svc-consume")
                {
                    publishAttached.TrySetResult(capturedPubConn!);
                    return await allowConsumeConnect.Task.ConfigureAwait(false);
                }

                capturedPubConn = conn;
                return conn;
            },
        };

        var startTask = transport.Start("rmq");
        var pubConn = await publishAttached.Task.WaitAsync(SafetyTimeout);

        // Block and quickly unblock while transport is still in TransportState.Starting waiting for -consume.
        await pubConn.SimulateConnectionBlockedAsync("memory");
        fakeTime.Advance(TimeSpan.FromMilliseconds(200));
        await pubConn.SimulateConnectionUnblockedAsync();

        var conConn = new FakeRabbitMqConnection(broker, "svc-consume", new TopologyRecoveryFilter { ConsumerFilter = static _ => false });
        allowConsumeConnect.TrySetResult(conConn);
        await startTask.WaitAsync(SafetyTimeout);

        var ep = new EndpointDefinition(
            "orders",
            "rmq",
            [new MessageContractId("orders.created", 1)],
            PrefetchCount: 16,
            ConcurrentMessageLimit: 2,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var delivered = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var consumer = transport.CreateConsumer(ep, (msg, _) =>
        {
            delivered.TrySetResult(msg.Envelope.MessageId);
            return Task.CompletedTask;
        });

        broker.Enqueue("orders", CreateBrokerMessage("m-start-ok"));
        await consumer.Start();

        var health = ((ITransportHealthProbe)transport).GetHealth();
        Assert.Equal(TransportHealthStatus.Healthy, health.Status);
        Assert.Equal("healthy", health.Description);
        Assert.Equal("m-start-ok", await delivered.Task.WaitAsync(SafetyTimeout));

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task DeadLetterAndAck_MessageDeadLetteredAndAckFailed_SanitizeControlCharsInLogs()
    {
        var (broker, created) = CreateDualConnectionHarness();
        var logger = new EventCapturingLogger<RabbitMqTransport>();

        await using var transport = new RabbitMqTransport(logger)
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
            ConsumerAckBatchSize = 1,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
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

        await using var consumer = transport.CreateConsumer(ep, (msg, _) =>
        {
            if (msg.Envelope.MessageId.StartsWith("dlq", StringComparison.Ordinal))
            {
                throw new InvalidOperationException("business-fault");
            }

            return Task.CompletedTask;
        });
        await consumer.Start();

        var ch = conConn.LatestConsumerChannel!;
        ch.AckExceptionToThrow = new IOException("simulated-ack-failure");
        ch.ThrowOnFirstAckOnly = true;

        var dirtyAckId = "ack\r\nforged-id";
        var dirtyAckEnv = CreateEnvelope(dirtyAckId, "orders\r\ncreated");
        broker.Enqueue("orders", new BrokerQueuedMessage(
            dirtyAckId,
            dirtyAckEnv.MessageType,
            dirtyAckEnv.SchemaVersion,
            dirtyAckEnv.Body.ToArray(),
            RabbitMqEnvelopeMapper.ToBasicProperties(dirtyAckEnv)));

        await WaitUntilAsync(
            () => logger.Entries.Any(e => e.EventId.Id == 4012),
            "MessageAckFailed (4012) logged");

        ch.AckExceptionToThrow = null;
        var dirtyDlqId = "dlq\r\nforged-id";
        var dirtyDlqEnv = CreateEnvelope(dirtyDlqId, "orders\tforged-type");
        broker.Enqueue("orders", new BrokerQueuedMessage(
            dirtyDlqId,
            dirtyDlqEnv.MessageType,
            dirtyDlqEnv.SchemaVersion,
            dirtyDlqEnv.Body.ToArray(),
            RabbitMqEnvelopeMapper.ToBasicProperties(dirtyDlqEnv)));

        await WaitUntilAsync(
            () => logger.Entries.Any(e => e.EventId.Id == 4005),
            "MessageDeadLettered (4005) logged");

        var ackEntry = logger.Entries.First(e => e.EventId.Id == 4012);
        Assert.Contains("ack??forged-id", ackEntry.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("\r", ackEntry.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("\n", ackEntry.Message, StringComparison.Ordinal);

        var dlqEntry = logger.Entries.First(e => e.EventId.Id == 4005);
        Assert.Contains("dlq??forged-id", dlqEntry.Message, StringComparison.Ordinal);
        Assert.Contains("orders?forged-type", dlqEntry.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("\r", dlqEntry.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("\n", dlqEntry.Message, StringComparison.Ordinal);
        Assert.DoesNotContain("\t", dlqEntry.Message, StringComparison.Ordinal);

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task PauseForPublishUnavailable_ClearedBeforeInFlightDrains_CompletesWithoutWaitingFullTimeout()
    {
        var (broker, created) = CreateDualConnectionHarness();
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 6, 0, 0, 0, TimeSpan.Zero));

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
            ConsumerAckBatchSize = 1,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
            TimeProvider = fakeTime,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = CreateHooksForHarness(broker, created);

        await transport.Start("rmq");
        var pubConn = created.Single(c => c.Factory.ClientProvidedName == "svc-publish").Connection;
        var conConn = created.Single(c => c.Factory.ClientProvidedName == "svc-consume").Connection;

        var ep = new EndpointDefinition(
            "orders",
            "rmq",
            [new MessageContractId("orders.created", 1)],
            PrefetchCount: 16,
            ConcurrentMessageLimit: 1,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var enteredHandler = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseHandler = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var consumer = transport.CreateConsumer(ep, async (msg, _) =>
        {
            if (msg.Envelope.MessageId == "in-flight-1")
            {
                enteredHandler.TrySetResult();
                await releaseHandler.Task.ConfigureAwait(false);
            }
        });

        try
        {
            await consumer.Start();
            var ch1 = conConn.LatestConsumerChannel!;

            broker.Enqueue("orders", CreateBrokerMessage("in-flight-1"));
            await enteredHandler.Task.WaitAsync(SafetyTimeout);

            // Start pause while in-flight handler is active, wait until basic.cancel was issued (just before drain wait).
            await pubConn.SimulatePeerShutdownAsync();
            await WaitUntilAsync(
                () => ch1.OpsOrder.Any(op => op.StartsWith("cancel:", StringComparison.Ordinal)),
                "pause issued basic.cancel on consumer channel");

            // Clear _pausedForPublishUnavailable while in-flight handler is still running.
            await pubConn.SimulateRecoverySucceededAsync();

            // Release handler and assert replacement channel attaches promptly (well under the 2 s ChannelCloseTimeout stall, widened from 900ms for slow CI).
            var sw = System.Diagnostics.Stopwatch.StartNew();
            releaseHandler.TrySetResult();
            await WaitUntilAsync(
                () => conConn.LatestConsumerChannel is { IsOpen: true } latest && !ReferenceEquals(latest, ch1),
                "replacement consumer channel attached immediately after drain");
            sw.Stop();

            Assert.True(
                sw.Elapsed < TimeSpan.FromMilliseconds(1600),
                $"Expected drain wakeup in < 1600 ms without ChannelCloseTimeout stall, observed {sw.Elapsed.TotalMilliseconds:F0} ms");

            await consumer.Stop();
            await transport.Stop();
        }
        finally
        {
            releaseHandler.TrySetResult();
        }
    }

    [Fact]
    public async Task ForeignTransportUnavailableException_WhileRabbitMqPublishHealthy_RoutesToFailurePathWithoutRequeueLoop()
    {
        var (broker, created) = CreateDualConnectionHarness();
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 6, 0, 0, 0, TimeSpan.Zero));

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
            ConsumerAckBatchSize = 1,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
            TimeProvider = fakeTime,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = CreateHooksForHarness(broker, created);

        var (foreignBroker, foreignCreated) = CreateDualConnectionHarness();
        await using var foreignTransport = new RabbitMqTransport
        {
            ClientProvidedName = "foreign",
            SeparateConsumerConnection = true,
            TimeProvider = fakeTime,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        foreignTransport.TestHooks = CreateHooksForHarness(foreignBroker, foreignCreated);

        await transport.Start("rmq");
        await foreignTransport.Start("rmq-foreign");
        var pubConn = created.Single(c => c.Factory.ClientProvidedName == "svc-publish").Connection;
        var conConn = created.Single(c => c.Factory.ClientProvidedName == "svc-consume").Connection;
        var foreignPubConn = foreignCreated.Single(c => c.Factory.ClientProvidedName == "foreign-publish").Connection;

        // Place RabbitMQ publish into the recent-recovery window while keeping it healthy now.
        await pubConn.SimulateConnectionBlockedAsync("memory");
        await pubConn.SimulateConnectionUnblockedAsync();
        fakeTime.Advance(TimeSpan.FromSeconds(2));
        await WaitUntilAsync(
            () => ((ITransportHealthProbe)transport).GetHealth().Status == TransportHealthStatus.Healthy,
            "primary RabbitMQ transport healthy within recent-unavailable window");

        // Block foreign transport so calling it throws an authentic TransportUnavailableException from another RabbitMqTransport instance.
        await foreignPubConn.SimulateConnectionBlockedAsync("foreign-memory-alarm");

        var ep = new EndpointDefinition(
            "orders",
            "rmq",
            [new MessageContractId("orders.created", 1)],
            PrefetchCount: 16,
            ConcurrentMessageLimit: 1,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var plainForeignAttempts = 0;
        var otherInstanceAttempts = 0;
        var healthyProcessed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var consumer = transport.CreateConsumer(ep, async (msg, ct) =>
        {
            switch (msg.Envelope.MessageId)
            {
                case "foreign-kafka-down":
                    Interlocked.Increment(ref plainForeignAttempts);
                    throw new TransportUnavailableException("Kafka broker unavailable.");
                case "foreign-other-rabbit":
                    Interlocked.Increment(ref otherInstanceAttempts);
                    await foreignTransport.Publisher.Publish(CreateEnvelope("to-foreign"), ct).ConfigureAwait(false);
                    break;
                case "healthy-after-foreign":
                    healthyProcessed.TrySetResult();
                    break;
            }
        });
        await consumer.Start();
        var ch1 = conConn.LatestConsumerChannel!;

        broker.Enqueue("orders", CreateBrokerMessage("foreign-kafka-down"));
        broker.Enqueue("orders", CreateBrokerMessage("foreign-other-rabbit"));

        await WaitUntilAsync(
            () => broker.DeadLetters.Count == 2,
            "foreign TransportUnavailableException failures immediately dead-lettered without requeue loop");

        Assert.Equal(1, Volatile.Read(ref plainForeignAttempts));
        Assert.Equal(1, Volatile.Read(ref otherInstanceAttempts));
        Assert.Empty(ch1.Nacks);
        Assert.Equal(TransportHealthStatus.Healthy, ((ITransportHealthProbe)transport).GetHealth().Status);

        broker.Enqueue("orders", CreateBrokerMessage("healthy-after-foreign"));
        await healthyProcessed.Task.WaitAsync(SafetyTimeout);
        await WaitUntilAsync(() => ch1.UnackedCount == 0, "healthy follow-up message acked cleanly");

        await consumer.Stop();
        await foreignTransport.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task OriginatingRabbitMqPublishFailure_WhenRecoveredBeforeCatch_RequeuesOnceAndSucceeds()
    {
        var (broker, created) = CreateDualConnectionHarness();
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 6, 0, 0, 0, TimeSpan.Zero));
        var hooks = CreateHooksForHarness(broker, created);

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
            ConsumerAckBatchSize = 1,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
            TimeProvider = fakeTime,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        var failFirstPublish = 1;
        hooks.BeforeBasicPublish = _ =>
        {
            if (Interlocked.Exchange(ref failFirstPublish, 0) == 1)
            {
                throw new IOException("transient socket glitch right after recovery");
            }

            return Task.CompletedTask;
        };
        transport.TestHooks = hooks;

        await transport.Start("rmq");
        var pubConn = created.Single(c => c.Factory.ClientProvidedName == "svc-publish").Connection;
        var conConn = created.Single(c => c.Factory.ClientProvidedName == "svc-consume").Connection;

        // Place RabbitMQ publish into the recent-recovery window while operational now so the originating
        // TransportUnavailableException hits the BasicNack(requeue: true) branch cleanly on ch1.
        await pubConn.SimulateConnectionBlockedAsync("memory");
        await pubConn.SimulateConnectionUnblockedAsync();
        fakeTime.Advance(TimeSpan.FromSeconds(2));
        await WaitUntilAsync(
            () => ((ITransportHealthProbe)transport).GetHealth().Status == TransportHealthStatus.Healthy,
            "transport healthy within recent-unavailable window");

        var ep = new EndpointDefinition(
            "orders",
            "rmq",
            [new MessageContractId("orders.created", 1)],
            PrefetchCount: 16,
            ConcurrentMessageLimit: 1,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var attempts = 0;
        var succeeded = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var consumer = transport.CreateConsumer(ep, async (msg, ct) =>
        {
            Interlocked.Increment(ref attempts);
            await transport.Publisher.Publish(CreateEnvelope($"out-{msg.Envelope.MessageId}"), ct).ConfigureAwait(false);
            succeeded.TrySetResult();
        });
        await consumer.Start();
        var ch1 = conConn.LatestConsumerChannel!;

        broker.Enqueue("orders", CreateBrokerMessage("origin-race"));
        await succeeded.Task.WaitAsync(SafetyTimeout);
        await WaitUntilAsync(() => broker.QueueDepth("orders") == 0 && ch1.UnackedCount == 0, "redelivered message succeeded and acked");

        Assert.Equal(2, Volatile.Read(ref attempts));
        Assert.Empty(broker.DeadLetters);
        Assert.Contains(ch1.Nacks, n => n.Requeue);

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task PublishSlotGateWaitTimeout_DoesNotRecordConfirmTimeoutOrPauseDurableConsumer()
    {
        var (broker, created) = CreateDualConnectionHarness();
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 6, 0, 0, 0, TimeSpan.Zero));
        var hooks = CreateHooksForHarness(broker, created);

        var callAEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseCallA = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var callBEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseCallB = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var publishCallIndex = 0;

        hooks.BeforeBasicPublish = async _ =>
        {
            var idx = Interlocked.Increment(ref publishCallIndex);
            if (idx == 1)
            {
                callAEntered.TrySetResult();
                await releaseCallA.Task.ConfigureAwait(false);
                throw new AlreadyClosedException(new ShutdownEventArgs(ShutdownInitiator.Peer, 200, "trigger slot retry"));
            }

            if (idx == 2)
            {
                callBEntered.TrySetResult();
                await releaseCallB.Task.ConfigureAwait(false);
            }
        };

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
            PublisherChannelCount = 1,
            PublishTimeout = TimeSpan.FromMilliseconds(500),
            ConsumerAckBatchSize = 1,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
            TimeProvider = fakeTime,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = hooks;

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

        var handled = new ConcurrentQueue<string>();
        await using var consumer = transport.CreateConsumer(ep, (msg, _) =>
        {
            handled.Enqueue(msg.Envelope.MessageId);
            return Task.CompletedTask;
        });
        await consumer.Start();
        var conCh = conConn.LatestConsumerChannel!;

        try
        {
            // callA enters BeforeBasicPublish (holding slot.Gate) with deadline ~t+500ms.
            var callA = transport.Publisher.Publish(CreateEnvelope("call-a"));
            await callAEntered.Task.WaitAsync(SafetyTimeout);

            // Delay half the timeout so callB (queued synchronously on slot.Gate) has ~250ms more deadline than callA.
            await Task.Delay(250);
            var callB = transport.Publisher.Publish(CreateEnvelope("call-b"));

            // callA fails attempt 0 with AlreadyClosedException, releases slot.Gate so callB acquires it, then callA times out on slot.Gate.WaitAsync in attempt 1.
            releaseCallA.TrySetResult();
            await callBEntered.Task.WaitAsync(SafetyTimeout);

            var timeoutEx = await Assert.ThrowsAsync<MessagingException>(() => callA).WaitAsync(SafetyTimeout);
            Assert.IsType<TimeoutException>(timeoutEx.InnerException);

            // Release callB well before callB's deadline so callB completes normally without broker timeout.
            releaseCallB.TrySetResult();
            var callBResult = await callB.WaitAsync(SafetyTimeout);
            Assert.True(callBResult.Confirmed && callBResult.Routed);

            // Client-side slot.Gate wait timeout MUST NOT record a broker confirm timeout or pause durable consumers.
            Assert.Equal(0, transport.PublishConfirmTimeoutRecordedCount);
            Assert.Equal(TransportHealthStatus.Healthy, ((ITransportHealthProbe)transport).GetHealth().Status);
            Assert.True(conCh.IsOpen);

            broker.Enqueue("orders", CreateBrokerMessage("after-slot-wait-timeout"));
            await WaitUntilAsync(() => handled.Count == 1 && conCh.UnackedCount == 0, "consumer still active without pause");
            Assert.Single(conConn.Channels, c => c.ConsumedQueue == "orders");

            await consumer.Stop();
            await transport.Stop();
        }
        finally
        {
            releaseCallA.TrySetResult();
            releaseCallB.TrySetResult();
        }
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task PublishBatch_MultipleTimedOutItems_RecordsConfirmTimeoutOnce(bool blockInBasicPublish)
    {
        var (broker, created) = CreateDualConnectionHarness();
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 6, 0, 0, 0, TimeSpan.Zero));
        var hooks = CreateHooksForHarness(broker, created);

        if (blockInBasicPublish)
        {
            broker.BeforeBasicPublishAsync = (_, _, ct) => Task.Delay(Timeout.InfiniteTimeSpan, ct);
        }
        else
        {
            hooks.BeforeBasicPublish = ct => Task.Delay(Timeout.InfiniteTimeSpan, ct);
        }

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
            PublisherChannelCount = 1,
            PublishTimeout = TimeSpan.FromMilliseconds(100),
            ConsumerAckBatchSize = 1,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
            TimeProvider = fakeTime,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = hooks;

        await transport.Start("rmq");

        var ep = new EndpointDefinition(
            "orders",
            "rmq",
            [new MessageContractId("orders.created", 1)],
            PrefetchCount: 16,
            ConcurrentMessageLimit: 1,
            Durable: true);
        await transport.Provisioner.Provision(ep);
        await using var consumer = transport.CreateConsumer(ep, (_, _) => Task.CompletedTask);
        await consumer.Start();

        var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);
        var items = Enumerable.Range(0, 5)
            .Select(i => new TransportBatchItem(CreateEnvelope($"b-{i}"), Destination: null))
            .ToArray();

        var results = await batchPublisher.PublishBatch(items).WaitAsync(SafetyTimeout);
        Assert.Equal(5, results.Count);
        Assert.All(results, r =>
        {
            var err = Assert.IsType<TransportUnavailableException>(r.Error);
            Assert.IsType<TimeoutException>(err.InnerException);
        });

        Assert.Equal(1, transport.PublishConfirmTimeoutRecordedCount);

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task StartupBlockMode_SeparateTrue_PublishBlockedThenDropThenRecoverDuringStartup_StartsHealthyAndConsumersNotPaused()
    {
        var (broker, created) = CreateDualConnectionHarness();
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 6, 0, 0, 0, TimeSpan.Zero));
        var publishAttached = new TaskCompletionSource<FakeRabbitMqConnection>(TaskCreationOptions.RunContinuationsAsynchronously);
        var allowConsumeConnect = new TaskCompletionSource<FakeRabbitMqConnection>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
            ConnectMode = RabbitMqStartupConnectMode.Block,
            ConsumerAckBatchSize = 1,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
            TimeProvider = fakeTime,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        FakeRabbitMqConnection? capturedPubConn = null;
        transport.TestHooks = new RabbitMqTestHooks
        {
            CreateConnectionOverride = async (factory, _) =>
            {
                var conn = new FakeRabbitMqConnection(broker, factory.ClientProvidedName, factory.TopologyRecoveryFilter);
                lock (created)
                {
                    created.Add((factory, conn));
                }

                if (factory.ClientProvidedName == "svc-consume")
                {
                    publishAttached.TrySetResult(capturedPubConn!);
                    return await allowConsumeConnect.Task.ConfigureAwait(false);
                }

                capturedPubConn = conn;
                return conn;
            },
        };

        var startTask = transport.Start("rmq");
        var pubConn = await publishAttached.Task.WaitAsync(SafetyTimeout);

        // During TransportState.Starting (slow -consume connect), -publish goes Blocked -> Drop -> Auto-Recovery.
        await pubConn.SimulateConnectionBlockedAsync("memory");
        await pubConn.SimulatePeerShutdownAsync();
        await pubConn.SimulateRecoverySucceededAsync();

        var conConn = new FakeRabbitMqConnection(broker, "svc-consume", new TopologyRecoveryFilter { ConsumerFilter = static _ => false });
        allowConsumeConnect.TrySetResult(conConn);
        await startTask.WaitAsync(SafetyTimeout);

        var health = ((ITransportHealthProbe)transport).GetHealth();
        Assert.Equal(TransportHealthStatus.Healthy, health.Status);
        Assert.Equal("healthy", health.Description);

        var pubResult = await transport.Publisher.Publish(CreateEnvelope("after-startup-recovery")).WaitAsync(SafetyTimeout);
        Assert.True(pubResult.Confirmed && pubResult.Routed);

        var ep = new EndpointDefinition(
            "orders",
            "rmq",
            [new MessageContractId("orders.created", 1)],
            PrefetchCount: 16,
            ConcurrentMessageLimit: 2,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var delivered = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var consumer = transport.CreateConsumer(ep, (msg, _) =>
        {
            delivered.TrySetResult(msg.Envelope.MessageId);
            return Task.CompletedTask;
        });

        broker.Enqueue("orders", CreateBrokerMessage("m-after-startup-recovery"));
        await consumer.Start();

        Assert.Equal("m-after-startup-recovery", await delivered.Task.WaitAsync(SafetyTimeout));
        Assert.Equal(TransportHealthStatus.Healthy, ((ITransportHealthProbe)transport).GetHealth().Status);

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task StartupBlockMode_SeparateTrue_RecoveryThenBlockedDuringStartup_RetainsBlockedState()
    {
        var (broker, created) = CreateDualConnectionHarness();
        var publishAttached = new TaskCompletionSource<FakeRabbitMqConnection>(TaskCreationOptions.RunContinuationsAsynchronously);
        var allowConsumeConnect = new TaskCompletionSource<FakeRabbitMqConnection>(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
            ConnectMode = RabbitMqStartupConnectMode.Block,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");

        FakeRabbitMqConnection? capturedPubConn = null;
        transport.TestHooks = new RabbitMqTestHooks
        {
            CreateConnectionOverride = async (factory, _) =>
            {
                var conn = new FakeRabbitMqConnection(broker, factory.ClientProvidedName, factory.TopologyRecoveryFilter);
                lock (created)
                {
                    created.Add((factory, conn));
                }

                if (factory.ClientProvidedName == "svc-consume")
                {
                    publishAttached.TrySetResult(capturedPubConn!);
                    return await allowConsumeConnect.Task.ConfigureAwait(false);
                }

                capturedPubConn = conn;
                return conn;
            },
        };

        var startTask = transport.Start("rmq");
        var pubConn = await publishAttached.Task.WaitAsync(SafetyTimeout);

        // Latest event before Start finishes is ConnectionBlockedAsync -> MUST remain blocked!
        await pubConn.SimulatePeerShutdownAsync();
        await pubConn.SimulateRecoverySucceededAsync();
        await pubConn.SimulateConnectionBlockedAsync("memory-still-high");

        var conConn = new FakeRabbitMqConnection(broker, "svc-consume", new TopologyRecoveryFilter { ConsumerFilter = static _ => false });
        allowConsumeConnect.TrySetResult(conConn);
        await startTask.WaitAsync(SafetyTimeout);

        var health = ((ITransportHealthProbe)transport).GetHealth();
        Assert.Equal(TransportHealthStatus.Degraded, health.Status);
        Assert.Equal("publish-connection-blocked", health.Description);
        await Assert.ThrowsAsync<TransportUnavailableException>(() =>
            transport.Publisher.Publish(CreateEnvelope("blocked-after-startup")));

        await transport.Stop();
    }

    [Fact]
    public async Task PublishBatch_BlockedBetweenValidationAndSend_ReturnsPerItemResults()
    {
        var (broker, created) = CreateDualConnectionHarness();
        var hooks = CreateHooksForHarness(broker, created);

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = hooks;

        await transport.Start("rmq");
        var pubConn = created.Single(c => c.Factory.ClientProvidedName == "svc-publish").Connection;
        hooks.BeforeBatchAcquireSlot = () =>
            pubConn.SimulateConnectionBlockedAsync("memory-between-validation-and-send").GetAwaiter().GetResult();

        var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);
        var results = await batchPublisher.PublishBatch(
        [
            new TransportBatchItem(null!, Destination: null),
            new TransportBatchItem(CreateEnvelope("valid-item"), Destination: null),
        ]).WaitAsync(SafetyTimeout);

        Assert.Equal(2, results.Count);
        Assert.IsType<ArgumentNullException>(results[0].Error);
        Assert.IsType<TransportUnavailableException>(results[1].Error);

        await transport.Stop();
    }

    [Fact]
    public async Task SendSlotGateWaitTimeout_DoesNotRecordConfirmTimeoutOrPauseDurableConsumer()
    {
        var (broker, created) = CreateDualConnectionHarness();
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 6, 0, 0, 0, TimeSpan.Zero));
        var hooks = CreateHooksForHarness(broker, created);

        var callAEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseCallA = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var callBEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseCallB = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var callIndex = 0;

        hooks.BeforeBasicPublish = async _ =>
        {
            var idx = Interlocked.Increment(ref callIndex);
            if (idx == 1)
            {
                callAEntered.TrySetResult();
                await releaseCallA.Task.ConfigureAwait(false);
                throw new AlreadyClosedException(new ShutdownEventArgs(ShutdownInitiator.Peer, 200, "trigger send slot retry"));
            }

            if (idx == 2)
            {
                callBEntered.TrySetResult();
                await releaseCallB.Task.ConfigureAwait(false);
            }
        };

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
            PublisherChannelCount = 1,
            PublishTimeout = TimeSpan.FromMilliseconds(500),
            ConsumerAckBatchSize = 1,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
            TimeProvider = fakeTime,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = hooks;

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

        var handled = new ConcurrentQueue<string>();
        await using var consumer = transport.CreateConsumer(ep, (msg, _) =>
        {
            handled.Enqueue(msg.Envelope.MessageId);
            return Task.CompletedTask;
        });
        await consumer.Start();
        var conCh = conConn.LatestConsumerChannel!;

        try
        {
            var callA = transport.Publisher.Send(CreateEnvelope("send-a"), "orders");
            await callAEntered.Task.WaitAsync(SafetyTimeout);

            await Task.Delay(250);
            var callB = transport.Publisher.Send(CreateEnvelope("send-b"), "orders");

            releaseCallA.TrySetResult();
            await callBEntered.Task.WaitAsync(SafetyTimeout);

            var timeoutEx = await Assert.ThrowsAsync<MessagingException>(() => callA).WaitAsync(SafetyTimeout);
            Assert.IsType<TimeoutException>(timeoutEx.InnerException);

            releaseCallB.TrySetResult();
            var callBResult = await callB.WaitAsync(SafetyTimeout);
            Assert.True(callBResult.Confirmed && callBResult.Routed);

            Assert.Equal(0, transport.PublishConfirmTimeoutRecordedCount);
            Assert.Equal(TransportHealthStatus.Healthy, ((ITransportHealthProbe)transport).GetHealth().Status);
            Assert.True(conCh.IsOpen);

            broker.Enqueue("orders", CreateBrokerMessage("after-send-slot-wait-timeout"));
            await WaitUntilAsync(() => handled.Count == 1 && conCh.UnackedCount == 0, "consumer still active after send slot wait timeout");

            await consumer.Stop();
            await transport.Stop();
        }
        finally
        {
            releaseCallA.TrySetResult();
            releaseCallB.TrySetResult();
        }
    }

    [Fact]
    public async Task PublishBatch_SlotGateWaitTimeout_DoesNotRecordConfirmTimeout()
    {
        var (broker, created) = CreateDualConnectionHarness();
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 12, 6, 0, 0, 0, TimeSpan.Zero));
        var hooks = CreateHooksForHarness(broker, created);

        var holderEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseHolder = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        hooks.BeforeBasicPublish = async _ =>
        {
            if (holderEntered.TrySetResult())
            {
                await releaseHolder.Task.WaitAsync(SafetyTimeout, CancellationToken.None).ConfigureAwait(false);
            }
        };

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = "svc",
            SeparateConsumerConnection = true,
            PublisherChannelCount = 1,
            PublishTimeout = TimeSpan.FromMilliseconds(200),
            TimeProvider = fakeTime,
        }.ConnectionString("amqp://guest:guest@localhost:5672/");
        transport.TestHooks = hooks;

        await transport.Start("rmq");

        try
        {
            // Holder acquires slot.Gate and holds it inside BeforeBasicPublish until released.
            var holderTask = transport.Publisher.Publish(CreateEnvelope("holder"));
            await holderEntered.Task.WaitAsync(SafetyTimeout);

            // Batch of 5 waits on slot.Gate and times out waiting for slot.Gate (must NOT record confirm timeout).
            var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);
            var items = Enumerable.Range(0, 5)
                .Select(i => new TransportBatchItem(CreateEnvelope($"wait-{i}"), Destination: null))
                .ToArray();

            var batchResults = await batchPublisher.PublishBatch(items).WaitAsync(SafetyTimeout);
            Assert.Equal(5, batchResults.Count);
            Assert.All(batchResults, r =>
            {
                var err = Assert.IsType<TransportUnavailableException>(r.Error);
                Assert.IsType<TimeoutException>(err.InnerException);
            });
            Assert.Equal(0, transport.PublishConfirmTimeoutRecordedCount);

            releaseHolder.TrySetResult();
            await Assert.ThrowsAsync<MessagingException>(() => holderTask).WaitAsync(SafetyTimeout);
            Assert.Equal(1, transport.PublishConfirmTimeoutRecordedCount);

            await transport.Stop();
        }
        finally
        {
            releaseHolder.TrySetResult();
        }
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
