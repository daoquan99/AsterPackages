using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;
using Aster.Messaging.Transport;
using RabbitMQ.Client;

namespace Aster.Messaging.Transport.RabbitMQ.IntegrationTests;

[Collection(RabbitMqSharedFixtures.Name)]
public sealed class RabbitMqSeparateConnectionIntegrationTests(RabbitMqContainerFixture fixture)
{
    private static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(45);

    private static string UniqueName(string prefix) => $"{prefix}-{Guid.NewGuid():N}";

    private static MessageEnvelope CreateEnvelope(string messageType, string messageId, string payload = "{\"v\":1}") =>
        new(
            MessageId: messageId,
            MessageType: messageType,
            SchemaVersion: 1,
            ContentType: "application/json",
            CreatedAtUtc: DateTimeOffset.UtcNow,
            CorrelationId: null,
            CausationId: null,
            TraceParent: null,
            TenantId: null,
            PartitionKey: null,
            Headers: new Dictionary<string, string>(StringComparer.Ordinal),
            Body: Encoding.UTF8.GetBytes(payload));

    [Fact]
    public async Task SeparateConsumerConnection_TrueVsFalse_CreatesExpectedBrokerConnections()
    {
        var (uri, vhost) = await fixture.CreateIsolatedVhostAsync();
        var clientSeparate = UniqueName("sep-conn");

        await using (var separate = new RabbitMqTransport
        {
            ClientProvidedName = clientSeparate,
            SeparateConsumerConnection = true,
        }.ConnectionString(uri))
        {
            await separate.Start("rmq");

            var conns = await WaitForVhostConnectionsByPrefixAsync(vhost, clientSeparate, expectedCount: 2, SafetyTimeout);
            Assert.Contains(conns, c => c.ConnectionName == $"{clientSeparate}-publish");
            Assert.Contains(conns, c => c.ConnectionName == $"{clientSeparate}-consume");

            await separate.Stop();
        }

        var clientShared = UniqueName("shared-conn");
        await using (var shared = new RabbitMqTransport
        {
            ClientProvidedName = clientShared,
            SeparateConsumerConnection = false,
        }.ConnectionString(uri))
        {
            await shared.Start("rmq");

            var conns = await WaitForVhostConnectionsByPrefixAsync(vhost, clientShared, expectedCount: 1, SafetyTimeout);
            Assert.Single(conns);
            Assert.Equal(clientShared, conns[0].ConnectionName);

            await shared.Stop();
        }
    }

    [Fact]
    public async Task KillConsumerConnection_ViaManagementApi_ZeroLoss_Zero406_AndBatchingResumesAfterRecovery()
    {
        const int preTotal = 20;
        const int postTotal = 64;

        var (uri, vhost) = await fixture.CreateIsolatedVhostAsync();
        var logger = new CapturingLogger<RabbitMqTransport>();
        var clientName = UniqueName("kill-consume");

        await using var transport = new RabbitMqTransport(logger)
        {
            ClientProvidedName = clientName,
            SeparateConsumerConnection = true,
            ConsumerAckBatchSize = 16,
            // Long flush interval so the final 4 pre-kill messages remain unacked when consumer connection is killed.
            ConsumerAckFlushInterval = TimeSpan.FromSeconds(10),
        }.ConnectionString(uri);
        await transport.Start("rmq");

        var pubConn = transport.TryGetOpenConnection();
        var conConn = transport.TryGetOpenConsumerConnection();
        Assert.NotNull(pubConn);
        Assert.NotNull(conConn);
        Assert.NotSame(pubConn, conConn);

        var pubShutdownCount = 0;
        pubConn!.ConnectionShutdownAsync += (_, e) =>
        {
            if (e.Initiator != ShutdownInitiator.Application)
            {
                Interlocked.Increment(ref pubShutdownCount);
            }

            return Task.CompletedTask;
        };

        var conDropped = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var conRecovered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        conConn!.ConnectionShutdownAsync += (_, e) =>
        {
            if (e.Initiator != ShutdownInitiator.Application)
            {
                conDropped.TrySetResult();
            }

            return Task.CompletedTask;
        };
        conConn.RecoverySucceededAsync += (_, _) =>
        {
            conRecovered.TrySetResult();
            return Task.CompletedTask;
        };

        var contractName = UniqueName("evt.killconsume");
        var epName = UniqueName("killconsume-ep");
        var ep = new EndpointDefinition(
            epName,
            "rmq",
            [new MessageContractId(contractName, 1)],
            PrefetchCount: 64,
            ConcurrentMessageLimit: 8,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var preCounts = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        var preFirstPassDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var postReceived = new ConcurrentDictionary<string, byte>(StringComparer.Ordinal);
        var postDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var consumer = transport.CreateConsumer(ep, (msg, _) =>
        {
            var id = msg.Envelope.MessageId;
            if (id.StartsWith("pre-", StringComparison.Ordinal))
            {
                preCounts.AddOrUpdate(id, 1, (_, c) => c + 1);
                if (preCounts.Count == preTotal)
                {
                    preFirstPassDone.TrySetResult();
                }
            }
            else if (id.StartsWith("post-", StringComparison.Ordinal))
            {
                if (postReceived.TryAdd(id, 0) && postReceived.Count == postTotal)
                {
                    postDone.TrySetResult();
                }
            }

            return Task.CompletedTask;
        });
        await consumer.Start();

        var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);
        var preItems = Enumerable.Range(1, preTotal)
            .Select(i => new TransportBatchItem(CreateEnvelope(contractName, $"pre-{i}"), Destination: epName))
            .ToArray();
        var prePubResults = await batchPublisher.PublishBatch(preItems);
        Assert.All(prePubResults, r => Assert.True(r.Result is { Confirmed: true, Routed: true }));

        await preFirstPassDone.Task.WaitAsync(SafetyTimeout);
        // Wait for the first 16-message batch ack to hit the broker while 4 remain buffered.
        await WaitUntilAsync(() => transport.ConsumerBatchAckCount >= 1, "initial batch ack before kill");

        // Kill ONLY the consumer connection via Management API.
        var conns = await WaitForVhostConnectionsByPrefixAsync(vhost, clientName, expectedCount: 2, SafetyTimeout);
        var consumeBrokerConn = conns.Single(c => c.ConnectionName == $"{clientName}-consume");
        using (var req = new HttpRequestMessage(HttpMethod.Delete, $"connections/{Uri.EscapeDataString(consumeBrokerConn.BrokerName)}"))
        {
            req.Headers.Add("X-Reason", "p11-kill-consume-connection");
            using var resp = await fixture.ManagementClient.SendAsync(req);
            resp.EnsureSuccessStatusCode();
        }

        await conDropped.Task.WaitAsync(SafetyTimeout);
        await conRecovered.Task.WaitAsync(SafetyTimeout);
        await WaitUntilAsync(() => transport.ConsumerRecoveryCount >= 1, "consumer recreated channel and batcher after recovery");

        // Wait until the queue has drained any redelivered pre-* messages before measuring post-recovery batching.
        using (var drainedPre = await fixture.WaitForQueueInfoAsync(
            vhost,
            epName,
            root => root.TryGetProperty("messages_ready", out var r) && r.GetInt32() == 0
                    && root.TryGetProperty("messages_unacknowledged", out var u) && u.GetInt32() == 0,
            SafetyTimeout))
        {
            Assert.Equal(0, drainedPre.RootElement.GetProperty("messages_unacknowledged").GetInt32());
        }

        var batchAcksAtRecovery = transport.ConsumerBatchAckCount;

        // Publish 64 post-recovery messages -> new ChannelAckBatcher MUST emit cumulative multiple=true acks.
        var postItems = Enumerable.Range(1, postTotal)
            .Select(i => new TransportBatchItem(CreateEnvelope(contractName, $"post-{i}"), Destination: epName))
            .ToArray();
        var postPubResults = await batchPublisher.PublishBatch(postItems);
        Assert.All(postPubResults, r => Assert.True(r.Result is { Confirmed: true, Routed: true }));

        await postDone.Task.WaitAsync(SafetyTimeout);
        using (var drainedPost = await fixture.WaitForQueueInfoAsync(
            vhost,
            epName,
            root => root.TryGetProperty("messages_ready", out var r) && r.GetInt32() == 0
                    && root.TryGetProperty("messages_unacknowledged", out var u) && u.GetInt32() == 0,
            SafetyTimeout))
        {
            Assert.Equal(0, drainedPost.RootElement.GetProperty("messages_ready").GetInt32());
            Assert.Equal(0, drainedPost.RootElement.GetProperty("messages_unacknowledged").GetInt32());
        }

        Assert.Equal(preTotal, preCounts.Count);
        Assert.Equal(postTotal, postReceived.Count);
        Assert.True(
            transport.ConsumerBatchAckCount > batchAcksAtRecovery,
            $"Expected multiple=true ack batching after recovery (before={batchAcksAtRecovery}, after={transport.ConsumerBatchAckCount}).");
        Assert.Equal(0, Volatile.Read(ref pubShutdownCount));
        Assert.DoesNotContain(
            logger.Entries,
            e => e.Message.Contains("406", StringComparison.Ordinal)
                 || e.Message.Contains("PRECONDITION_FAILED", StringComparison.OrdinalIgnoreCase));

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task KillPublishConnection_ViaManagementApi_ConsumeContinuesUninterrupted()
    {
        const int duringKillCount = 30;
        var (uri, vhost) = await fixture.CreateIsolatedVhostAsync();
        var logger = new CapturingLogger<RabbitMqTransport>();
        var clientName = UniqueName("kill-publish");

        await using var transport = new RabbitMqTransport(logger)
        {
            ClientProvidedName = clientName,
            SeparateConsumerConnection = true,
            ConsumerAckBatchSize = 8,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(15),
        }.ConnectionString(uri);
        await transport.Start("rmq");

        var pubConn = transport.TryGetOpenConnection()!;
        var conConn = transport.TryGetOpenConsumerConnection()!;
        Assert.NotSame(pubConn, conConn);

        var pubDropped = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var pubRecovered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        pubConn.ConnectionShutdownAsync += (_, e) =>
        {
            if (e.Initiator != ShutdownInitiator.Application)
            {
                pubDropped.TrySetResult();
            }

            return Task.CompletedTask;
        };
        pubConn.RecoverySucceededAsync += (_, _) =>
        {
            pubRecovered.TrySetResult();
            return Task.CompletedTask;
        };

        var conShutdownCount = 0;
        conConn.ConnectionShutdownAsync += (_, e) =>
        {
            if (e.Initiator != ShutdownInitiator.Application)
            {
                Interlocked.Increment(ref conShutdownCount);
            }

            return Task.CompletedTask;
        };

        var contractName = UniqueName("evt.killpub");
        var epName = UniqueName("killpub-ep");
        var ep = new EndpointDefinition(
            epName,
            "rmq",
            [new MessageContractId(contractName, 1)],
            PrefetchCount: 64,
            ConcurrentMessageLimit: 8,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var receivedIds = new ConcurrentDictionary<string, byte>(StringComparer.Ordinal);
        var duringKillDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var afterRecoverDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var consumer = transport.CreateConsumer(ep, (msg, _) =>
        {
            var id = msg.Envelope.MessageId;
            if (id.StartsWith("ext-", StringComparison.Ordinal))
            {
                if (receivedIds.TryAdd(id, 0) && receivedIds.Count == duringKillCount)
                {
                    duringKillDone.TrySetResult();
                }
            }
            else if (id == "after-pub-recover")
            {
                afterRecoverDone.TrySetResult();
            }

            return Task.CompletedTask;
        });
        await consumer.Start();

        // External raw publisher connection so messages still arrive on the queue while transport's publish connection is down.
        var extFactory = new ConnectionFactory { Uri = new Uri(uri), ClientProvidedName = "external-producer" };
        await using var extConn = await extFactory.CreateConnectionAsync();
        await using var extCh = await extConn.CreateChannelAsync(new CreateChannelOptions(true, true));

        // Kill ONLY the publish connection via Management API.
        var conns = await WaitForVhostConnectionsByPrefixAsync(vhost, clientName, expectedCount: 2, SafetyTimeout);
        var publishBrokerConn = conns.Single(c => c.ConnectionName == $"{clientName}-publish");
        using (var req = new HttpRequestMessage(HttpMethod.Delete, $"connections/{Uri.EscapeDataString(publishBrokerConn.BrokerName)}"))
        {
            req.Headers.Add("X-Reason", "p11-kill-publish-connection");
            using var resp = await fixture.ManagementClient.SendAsync(req);
            resp.EnsureSuccessStatusCode();
        }

        await pubDropped.Task.WaitAsync(SafetyTimeout);

        // Immediately produce 30 messages from external connection while transport's publish connection is killed/recovering.
        for (var i = 1; i <= duringKillCount; i++)
        {
            var env = CreateEnvelope(contractName, $"ext-{i}");
            var props = RabbitMqEnvelopeMapper.ToBasicProperties(env);
            await extCh.BasicPublishAsync(string.Empty, epName, mandatory: true, props, env.Body);
        }

        await duringKillDone.Task.WaitAsync(SafetyTimeout);
        using (var info = await fixture.WaitForQueueInfoAsync(
            vhost,
            epName,
            root => root.TryGetProperty("messages_ready", out var r) && r.GetInt32() == 0
                    && root.TryGetProperty("messages_unacknowledged", out var u) && u.GetInt32() == 0,
            SafetyTimeout))
        {
            Assert.Equal(0, info.RootElement.GetProperty("messages_unacknowledged").GetInt32());
        }

        // Consumer connection never dropped or restarted.
        Assert.Equal(0, Volatile.Read(ref conShutdownCount));
        Assert.Equal(0, transport.ConsumerUnexpectedShutdownCount);
        Assert.Equal(0, transport.ConsumerRecoveryCount);

        // Publish connection recovers and works again.
        await pubRecovered.Task.WaitAsync(SafetyTimeout);
        var afterRes = await transport.Publisher.Send(CreateEnvelope(contractName, "after-pub-recover"), epName);
        Assert.True(afterRes.Confirmed && afterRes.Routed);
        await afterRecoverDone.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(TransportHealthStatus.Healthy, ((ITransportHealthProbe)transport).GetHealth().Status);

        await consumer.Stop();
        await transport.Stop();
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

            await Task.Delay(25).ConfigureAwait(false);
        }
    }

    private async Task<IReadOnlyList<(string BrokerName, string ConnectionName)>> WaitForVhostConnectionsByPrefixAsync(
        string vhostName,
        string prefix,
        int expectedCount,
        TimeSpan timeout)
    {
        using var cts = new CancellationTokenSource(timeout);
        var url = $"vhosts/{Uri.EscapeDataString(vhostName)}/connections";
        while (true)
        {
            cts.Token.ThrowIfCancellationRequested();
            try
            {
                using var resp = await fixture.ManagementClient.GetAsync(url, cts.Token);
                if (resp.IsSuccessStatusCode)
                {
                    var json = await resp.Content.ReadAsStringAsync(cts.Token);
                    using var doc = JsonDocument.Parse(json);
                    if (doc.RootElement.ValueKind == JsonValueKind.Array)
                    {
                        var matches = new List<(string, string)>();
                        foreach (var conn in doc.RootElement.EnumerateArray())
                        {
                            if (conn.TryGetProperty("name", out var nameProp)
                                && conn.TryGetProperty("client_properties", out var props)
                                && props.TryGetProperty("connection_name", out var cNameProp))
                            {
                                var brokerName = nameProp.GetString();
                                var connName = cNameProp.GetString();
                                if (!string.IsNullOrEmpty(brokerName)
                                    && !string.IsNullOrEmpty(connName)
                                    && connName.StartsWith(prefix, StringComparison.Ordinal))
                                {
                                    matches.Add((brokerName, connName));
                                }
                            }
                        }

                        if (matches.Count >= expectedCount)
                        {
                            return matches;
                        }
                    }
                }
            }
            catch (HttpRequestException) when (!cts.Token.IsCancellationRequested)
            {
            }

            await Task.Delay(150, cts.Token);
        }
    }
}
