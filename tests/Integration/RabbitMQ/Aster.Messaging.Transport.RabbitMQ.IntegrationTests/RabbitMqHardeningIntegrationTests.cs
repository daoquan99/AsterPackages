using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;
using Aster.Messaging.Transport;
using Testcontainers.RabbitMq;

namespace Aster.Messaging.Transport.RabbitMQ.IntegrationTests;

[Collection(RabbitMqDisruptiveFixtures.Name)]
public sealed class RabbitMqHardeningIntegrationTests
{
    private static readonly TimeSpan StartupTimeout = TimeSpan.FromMinutes(3);
    private static readonly TimeSpan TestTimeout = TimeSpan.FromSeconds(45);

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

    private static async Task<RabbitMqContainer> StartDedicatedContainerAsync()
    {
        using var cts = new CancellationTokenSource(StartupTimeout);
        var container = new RabbitMqBuilder(RabbitMqContainerFixture.RabbitMqImage)
            .WithUsername(RabbitMqContainerFixture.DefaultUsername)
            .WithPassword(RabbitMqContainerFixture.DefaultPassword)
            .WithPortBinding(15672, assignRandomHostPort: true)
            .Build();

        await container.StartAsync(cts.Token);

        using var mgmt = RabbitMqContainerFixture.CreateManagementClient(container.Hostname, container.GetMappedPublicPort(15672));
        await RabbitMqContainerFixture.ProbeBrokerReadyAsync(container.GetConnectionString(), mgmt, cts.Token);
        return container;
    }

    [Fact]
    public async Task PublishConnection_MemoryAlarmBlocked_PausesDurableConsumer_ZeroInfraDlq_AndResumesWhenCleared()
    {
        await using var container = await StartDedicatedContainerAsync();
        using var mgmt = RabbitMqContainerFixture.CreateManagementClient(container.Hostname, container.GetMappedPublicPort(15672));

        var clientName = UniqueName("mem-alarm");
        var logger = new CapturingLogger<RabbitMqTransport>();

        await using var transport = new RabbitMqTransport(logger)
        {
            ClientProvidedName = clientName,
            SeparateConsumerConnection = true,
            PublishTimeout = TimeSpan.FromSeconds(5),
            ConsumerAckBatchSize = 1,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
        }.ConnectionString(container.GetConnectionString());
        await transport.Start("rmq");

        var pubConn = transport.TryGetOpenConnection()!;
        var pubBlocked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var pubUnblocked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        pubConn.ConnectionBlockedAsync += (_, _) =>
        {
            pubBlocked.TrySetResult();
            return Task.CompletedTask;
        };
        pubConn.ConnectionUnblockedAsync += (_, _) =>
        {
            pubUnblocked.TrySetResult();
            return Task.CompletedTask;
        };

        var inContract = UniqueName("evt.inalarm");
        var outContract = UniqueName("evt.outalarm");
        var epName = UniqueName("alarm-ep");
        var ep = new EndpointDefinition(
            epName,
            "rmq",
            [new MessageContractId(inContract, 1)],
            PrefetchCount: 8,
            ConcurrentMessageLimit: 1,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var outEpName = UniqueName("alarm-out-ep");
        var outEp = new EndpointDefinition(
            outEpName,
            "rmq",
            [new MessageContractId(outContract, 1)],
            PrefetchCount: 8,
            ConcurrentMessageLimit: 1,
            Durable: true);
        await transport.Provisioner.Provision(outEp);

        var gateEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var succeededIds = new ConcurrentDictionary<string, byte>(StringComparer.Ordinal);
        var blockedPhaseDeliveries = 0;
        var alarmClearedPhase = 0;

        await using var consumer = transport.CreateConsumer(ep, async (msg, ct) =>
        {
            var id = msg.Envelope.MessageId;
            if (id == "gate-1")
            {
                gateEntered.TrySetResult();
                await releaseGate.Task.ConfigureAwait(false);
            }
            else if (Volatile.Read(ref alarmClearedPhase) == 0 && id.StartsWith("alarm-", StringComparison.Ordinal))
            {
                Interlocked.Increment(ref blockedPhaseDeliveries);
            }

            await transport.Publisher.Publish(CreateEnvelope(outContract, $"out-{id}"), ct);
            succeededIds.TryAdd(id, 0);
        });

        try
        {
            await consumer.Start();

            // Enqueue gate-1 + 5 additional messages while gate-1 pauses before publishing.
            await transport.Publisher.Publish(CreateEnvelope(inContract, "gate-1"));
            await gateEntered.Task.WaitAsync(TestTimeout);

            for (var i = 1; i <= 5; i++)
            {
                await transport.Publisher.Publish(CreateEnvelope(inContract, $"alarm-{i}"));
            }

            using (var queuedInfo = await RabbitMqContainerFixture.WaitForQueueInfoAsync(
                mgmt,
                "/",
                epName,
                root =>
                {
                    var ready = root.TryGetProperty("messages_ready", out var r) ? r.GetInt32() : 0;
                    var unacked = root.TryGetProperty("messages_unacknowledged", out var u) ? u.GetInt32() : 0;
                    return ready + unacked == 6;
                },
                TestTimeout))
            {
                Assert.Equal(6, queuedInfo.RootElement.GetProperty("messages").GetInt32());
            }

            // Trigger RabbitMQ broker memory alarm via rabbitmqctl set_vm_memory_high_watermark.
            var alarmOn = await container.ExecAsync(["rabbitmqctl", "set_vm_memory_high_watermark", "0.0001"]);
            Assert.Equal(0, alarmOn.ExitCode);

            // Trigger an outbound publish on pubConn so broker delivers connection.blocked immediately if not already sent.
            var probePublishTask = transport.Publisher.Publish(CreateEnvelope(outContract, "alarm-probe"));
            await pubBlocked.Task.WaitAsync(TestTimeout);

            // Release gate-1 so it fails publish under the blocked connection -> MUST NOT enter DLQ.
            releaseGate.TrySetResult();

            // Consumer must pause (0 consumers on broker queue) while publish connection is blocked.
            using (var pausedInfo = await RabbitMqContainerFixture.WaitForQueueInfoAsync(
                mgmt,
                "/",
                epName,
                root => root.TryGetProperty("consumers", out var c) && c.GetInt32() == 0,
                TimeSpan.FromSeconds(15)))
            {
                Assert.Equal(0, pausedInfo.RootElement.GetProperty("consumers").GetInt32());
            }

            var blockedHealth = ((ITransportHealthProbe)transport).GetHealth();
            Assert.Equal(TransportHealthStatus.Degraded, blockedHealth.Status);
            Assert.Equal("publish-connection-blocked", blockedHealth.Description);

            try
            {
                await probePublishTask;
            }
            catch (TransportUnavailableException)
            {
            }

            await Task.Delay(500);
            Assert.Equal(0, Volatile.Read(ref blockedPhaseDeliveries));

            // Dead-letter queue must remain completely empty during infrastructure publish block.
            using (var dlqDuringAlarm = await RabbitMqContainerFixture.WaitForQueueInfoAsync(
                mgmt,
                "/",
                epName + ".dead-letter",
                root => root.TryGetProperty("messages", out _),
                TestTimeout))
            {
                Assert.Equal(0, dlqDuringAlarm.RootElement.GetProperty("messages").GetInt32());
            }

            // Clear broker memory alarm -> publish connection unblocks and durable consumer resumes automatically.
            Volatile.Write(ref alarmClearedPhase, 1);
            var alarmOff = await container.ExecAsync(["rabbitmqctl", "set_vm_memory_high_watermark", "0.4"]);
            Assert.Equal(0, alarmOff.ExitCode);

            await pubUnblocked.Task.WaitAsync(TestTimeout);

            using (var drainedInfo = await RabbitMqContainerFixture.WaitForQueueInfoAsync(
                mgmt,
                "/",
                epName,
                root =>
                {
                    var consumers = root.TryGetProperty("consumers", out var c) ? c.GetInt32() : 0;
                    var ready = root.TryGetProperty("messages_ready", out var r) ? r.GetInt32() : -1;
                    var unacked = root.TryGetProperty("messages_unacknowledged", out var u) ? u.GetInt32() : -1;
                    return consumers == 1 && ready == 0 && unacked == 0;
                },
                TestTimeout))
            {
                Assert.Equal(1, drainedInfo.RootElement.GetProperty("consumers").GetInt32());
            }

            Assert.True(succeededIds.ContainsKey("gate-1"));
            for (var i = 1; i <= 5; i++)
            {
                Assert.True(succeededIds.ContainsKey($"alarm-{i}"), $"Missing processed message alarm-{i} after unblocking.");
            }

            using (var dlqAfter = await RabbitMqContainerFixture.WaitForQueueInfoAsync(
                mgmt,
                "/",
                epName + ".dead-letter",
                root => root.TryGetProperty("messages", out _),
                TestTimeout))
            {
                Assert.Equal(0, dlqAfter.RootElement.GetProperty("messages").GetInt32());
            }

            await consumer.Stop();
            await transport.Stop();
        }
        finally
        {
            releaseGate.TrySetResult();
        }
    }

    [Fact]
    public async Task PublishConnection_Killed_PausesDurableConsumer_ZeroInfraDlq_AndResumesWhenRecovered()
    {
        await using var container = await StartDedicatedContainerAsync();
        using var mgmt = RabbitMqContainerFixture.CreateManagementClient(container.Hostname, container.GetMappedPublicPort(15672));

        var clientName = UniqueName("kill-pub-pause");
        var logger = new CapturingLogger<RabbitMqTransport>();

        await using var transport = new RabbitMqTransport(logger)
        {
            ClientProvidedName = clientName,
            SeparateConsumerConnection = true,
            PublishTimeout = TimeSpan.FromSeconds(5),
            ConsumerAckBatchSize = 1,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
            TestHooks = new RabbitMqTestHooks
            {
                CreateConnectionOverride = (factory, ct) =>
                {
                    if (factory.ClientProvidedName?.EndsWith("-publish", StringComparison.Ordinal) == true)
                    {
                        // Keep -publish disconnected long enough for broker management stats and pause dwell assertions
                        // before RabbitMQ.Client AutomaticRecovery reconnects to the real broker.
                        factory.NetworkRecoveryInterval = TimeSpan.FromSeconds(8);
                    }

                    return factory.CreateConnectionAsync(ct);
                },
            },
        }.ConnectionString(container.GetConnectionString());
        await transport.Start("rmq");

        var pubConn = transport.TryGetOpenConnection()!;
        var pubDropped = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var pubRecovered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        pubConn.ConnectionShutdownAsync += (_, e) =>
        {
            if (e.Initiator != global::RabbitMQ.Client.ShutdownInitiator.Application)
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

        var inContract = UniqueName("evt.inkill");
        var outContract = UniqueName("evt.outkill");
        var epName = UniqueName("kill-ep");
        var ep = new EndpointDefinition(
            epName,
            "rmq",
            [new MessageContractId(inContract, 1)],
            PrefetchCount: 8,
            ConcurrentMessageLimit: 1,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var outEpName = UniqueName("kill-out-ep");
        var outEp = new EndpointDefinition(
            outEpName,
            "rmq",
            [new MessageContractId(outContract, 1)],
            PrefetchCount: 8,
            ConcurrentMessageLimit: 1,
            Durable: true);
        await transport.Provisioner.Provision(outEp);

        var gateEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var succeededIds = new ConcurrentDictionary<string, byte>(StringComparer.Ordinal);
        var downPhaseDeliveries = 0;
        var recoveredPhase = 0;

        await using var consumer = transport.CreateConsumer(ep, async (msg, ct) =>
        {
            var id = msg.Envelope.MessageId;
            if (id == "gate-1")
            {
                gateEntered.TrySetResult();
                await releaseGate.Task.ConfigureAwait(false);
            }
            else if (Volatile.Read(ref recoveredPhase) == 0 && id.StartsWith("down-", StringComparison.Ordinal))
            {
                Interlocked.Increment(ref downPhaseDeliveries);
            }

            await transport.Publisher.Publish(CreateEnvelope(outContract, $"out-{id}"), ct);
            succeededIds.TryAdd(id, 0);
        });

        try
        {
            await consumer.Start();

            await transport.Publisher.Publish(CreateEnvelope(inContract, "gate-1"));
            await gateEntered.Task.WaitAsync(TestTimeout);

            for (var i = 1; i <= 5; i++)
            {
                await transport.Publisher.Publish(CreateEnvelope(inContract, $"down-{i}"));
            }

            using (var queuedInfo = await RabbitMqContainerFixture.WaitForQueueInfoAsync(
                mgmt,
                "/",
                epName,
                root =>
                {
                    var ready = root.TryGetProperty("messages_ready", out var r) ? r.GetInt32() : 0;
                    var unacked = root.TryGetProperty("messages_unacknowledged", out var u) ? u.GetInt32() : 0;
                    return ready + unacked == 6;
                },
                TestTimeout))
            {
                Assert.Equal(6, queuedInfo.RootElement.GetProperty("messages").GetInt32());
            }

            // Kill ONLY the publish connection via Management API.
            var conns = await WaitForVhostConnectionsByPrefixAsync(
                mgmt,
                "/",
                clientName,
                expectedCount: 2,
                TestTimeout);
            var publishBrokerConn = conns.Single(c => c.ConnectionName == $"{clientName}-publish");
            using (var req = new HttpRequestMessage(HttpMethod.Delete, $"connections/{Uri.EscapeDataString(publishBrokerConn.BrokerName)}"))
            {
                req.Headers.Add("X-Reason", "p12-kill-publish-pause-test");
                using var resp = await mgmt.SendAsync(req);
                resp.EnsureSuccessStatusCode();
            }

            await pubDropped.Task.WaitAsync(TestTimeout);

            // Release gate-1 so it fails publish while publish connection is down -> MUST NOT enter DLQ.
            releaseGate.TrySetResult();

            using (var pausedInfo = await RabbitMqContainerFixture.WaitForQueueInfoAsync(
                mgmt,
                "/",
                epName,
                root => root.TryGetProperty("consumers", out var c) && c.GetInt32() == 0,
                TimeSpan.FromSeconds(15)))
            {
                Assert.Equal(0, pausedInfo.RootElement.GetProperty("consumers").GetInt32());
            }

            await Task.Delay(500);
            Assert.False(pubRecovered.Task.IsCompleted);
            Assert.Equal(0, Volatile.Read(ref downPhaseDeliveries));

            using (var dlqDuringDown = await RabbitMqContainerFixture.WaitForQueueInfoAsync(
                mgmt,
                "/",
                epName + ".dead-letter",
                root => root.TryGetProperty("messages", out _),
                TestTimeout))
            {
                Assert.Equal(0, dlqDuringDown.RootElement.GetProperty("messages").GetInt32());
            }

            Volatile.Write(ref recoveredPhase, 1);
            await pubRecovered.Task.WaitAsync(TestTimeout);

            using (var drainedInfo = await RabbitMqContainerFixture.WaitForQueueInfoAsync(
                mgmt,
                "/",
                epName,
                root =>
                {
                    var consumers = root.TryGetProperty("consumers", out var c) ? c.GetInt32() : 0;
                    var ready = root.TryGetProperty("messages_ready", out var r) ? r.GetInt32() : -1;
                    var unacked = root.TryGetProperty("messages_unacknowledged", out var u) ? u.GetInt32() : -1;
                    return consumers == 1 && ready == 0 && unacked == 0;
                },
                TestTimeout))
            {
                Assert.Equal(1, drainedInfo.RootElement.GetProperty("consumers").GetInt32());
            }

            Assert.True(succeededIds.ContainsKey("gate-1"));
            for (var i = 1; i <= 5; i++)
            {
                Assert.True(succeededIds.ContainsKey($"down-{i}"), $"Missing processed message down-{i} after publish recovery.");
            }

            using (var dlqAfter = await RabbitMqContainerFixture.WaitForQueueInfoAsync(
                mgmt,
                "/",
                epName + ".dead-letter",
                root => root.TryGetProperty("messages", out _),
                TestTimeout))
            {
                Assert.Equal(0, dlqAfter.RootElement.GetProperty("messages").GetInt32());
            }

            await consumer.Stop();
            await transport.Stop();
        }
        finally
        {
            releaseGate.TrySetResult();
        }
    }

    private static async Task<IReadOnlyList<(string BrokerName, string ConnectionName)>> WaitForVhostConnectionsByPrefixAsync(
        HttpClient managementClient,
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
                using var resp = await managementClient.GetAsync(url, cts.Token);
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
