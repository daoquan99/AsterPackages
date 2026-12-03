using System.Collections.Concurrent;
using System.Globalization;
using System.Text;
using System.Text.Json;
using Aster.Messaging.Transport;
using RabbitMQ.Client;

namespace Aster.Messaging.Transport.RabbitMQ.IntegrationTests;

[Collection(RabbitMqSharedFixtures.Name)]
public sealed class RabbitMqAckBatchingIntegrationTests(RabbitMqContainerFixture fixture)
{
    private static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(30);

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
    public async Task BatchAck_HighConcurrencyWithMixedOutcomes_ZeroLossAndProperDlq()
    {
        const int totalMessages = 200;
        var (uri, vhost) = await fixture.CreateIsolatedVhostAsync();
        var logger = new CapturingLogger<RabbitMqTransport>();

        await using var transport = new RabbitMqTransport(logger)
        {
            ConsumerAckBatchSize = 16,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(5),
        }.ConnectionString(uri);
        await transport.Start("rmq");

        var contractName = UniqueName("evt.batchack");
        var epName = UniqueName("batchack-ep");
        var ep = new EndpointDefinition(
            epName,
            "rmq",
            [new MessageContractId(contractName, 1)],
            PrefetchCount: 64,
            ConcurrentMessageLimit: 16,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var crashedOnce = new ConcurrentDictionary<string, byte>(StringComparer.Ordinal);
        var succeeded = new ConcurrentDictionary<string, byte>(StringComparer.Ordinal);
        var expectedDlqCount = totalMessages / 29;
        var expectedSuccessCount = totalMessages - expectedDlqCount;
        var allSucceeded = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var consumer = transport.CreateConsumer(ep, async (msg, ct) =>
        {
            var id = msg.Envelope.MessageId;
            var num = int.Parse(id.AsSpan(3), CultureInfo.InvariantCulture);

            if (num % 5 == 0)
            {
                await Task.Delay(2, ct).ConfigureAwait(false);
            }

            if (num % 19 == 0 && crashedOnce.TryAdd(id, 0))
            {
                throw new SimulatedCrashException("simulated crash before ack");
            }

            if (num % 29 == 0)
            {
                throw new InvalidOperationException("poison message");
            }

            if (succeeded.TryAdd(id, 0) && succeeded.Count == expectedSuccessCount)
            {
                allSucceeded.TrySetResult();
            }
        });

        await consumer.Start();

        var batchPublisher = Assert.IsAssignableFrom<ITransportBatchPublisher>(transport.Publisher);
        var items = Enumerable.Range(1, totalMessages)
            .Select(i => new TransportBatchItem(CreateEnvelope(contractName, $"id-{i}"), Destination: epName))
            .ToArray();
        var pubResults = await batchPublisher.PublishBatch(items);
        Assert.All(pubResults, r => Assert.True(r.Result is { Confirmed: true, Routed: true }));

        await allSucceeded.Task.WaitAsync(SafetyTimeout);

        // Verify broker drains to 0 ready and 0 unacked without requiring Stop().
        using (var info = await fixture.WaitForQueueInfoAsync(
            vhost,
            epName,
            root => root.TryGetProperty("messages_ready", out var r) && r.GetInt32() == 0
                    && root.TryGetProperty("messages_unacknowledged", out var u) && u.GetInt32() == 0,
            SafetyTimeout))
        {
            Assert.Equal(0, info.RootElement.GetProperty("messages_unacknowledged").GetInt32());
        }

        await consumer.Stop();
        await transport.Stop();

        Assert.Equal(expectedSuccessCount, succeeded.Count);
        Assert.Equal(0, transport.ConsumerUnexpectedShutdownCount);
        Assert.Equal(0, transport.ConsumerRecoveryCount);
        Assert.DoesNotContain(logger.Entries, e => e.EventId.Id is 4008 or 4012);

        // Verify DLQ received exactly the poisoned messages.
        var factory = new ConnectionFactory { Uri = new Uri(uri) };
        await using var conn = await factory.CreateConnectionAsync();
        await using var ch = await conn.CreateChannelAsync();
        var dlqCount = 0;
        while (await ch.BasicGetAsync($"{epName}.dead-letter", autoAck: true) is not null)
        {
            dlqCount++;
        }

        Assert.Equal(expectedDlqCount, dlqCount);
    }

    [Fact]
    public async Task BatchAck_StopFlushesPartialBatch_NoRedeliveryOnRestart()
    {
        const int totalMessages = 5;
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();

        var contractName = UniqueName("evt.stopflush");
        var epName = UniqueName("stopflush-ep");
        var ep = new EndpointDefinition(
            epName,
            "rmq",
            [new MessageContractId(contractName, 1)],
            PrefetchCount: 64,
            ConcurrentMessageLimit: 4,
            Durable: true);

        var firstPassIds = new ConcurrentBag<string>();
        var firstPassDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using (var transport1 = new RabbitMqTransport
        {
            ConsumerAckBatchSize = 64,
            // Long interval so Stop() must flush the partial batch explicitly.
            ConsumerAckFlushInterval = TimeSpan.FromSeconds(30),
        }.ConnectionString(uri))
        {
            await transport1.Start("rmq");
            await transport1.Provisioner.Provision(ep);

            await using var consumer1 = transport1.CreateConsumer(ep, (msg, _) =>
            {
                firstPassIds.Add(msg.Envelope.MessageId);
                if (firstPassIds.Count == totalMessages)
                {
                    firstPassDone.TrySetResult();
                }

                return Task.CompletedTask;
            });
            await consumer1.Start();

            for (var i = 1; i <= totalMessages; i++)
            {
                await transport1.Publisher.Send(CreateEnvelope(contractName, $"sf-{i}"), epName);
            }

            await firstPassDone.Task.WaitAsync(SafetyTimeout);
            await consumer1.Stop();
            await transport1.Stop();
        }

        Assert.Equal(totalMessages, firstPassIds.Count);

        // Start a second consumer: none of the 5 messages may be redelivered; only sentinel arrives.
        await using var transport2 = new RabbitMqTransport().ConnectionString(uri);
        await transport2.Start("rmq");
        await transport2.Provisioner.Provision(ep);

        var secondPassUnexpected = 0;
        var sentinelDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var consumer2 = transport2.CreateConsumer(ep, (msg, _) =>
        {
            if (msg.Envelope.MessageId == "sentinel")
            {
                sentinelDone.TrySetResult();
            }
            else
            {
                Interlocked.Increment(ref secondPassUnexpected);
            }

            return Task.CompletedTask;
        });
        await consumer2.Start();

        await transport2.Publisher.Send(CreateEnvelope(contractName, "sentinel"), epName);
        await sentinelDone.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(0, Volatile.Read(ref secondPassUnexpected));

        await consumer2.Stop();
        await transport2.Stop();
    }

    [Fact]
    public async Task BatchAck_ConnectionKilledMidBatch_ViaManagementApi_ZeroLossAndZero406()
    {
        const int totalMessages = 12;
        var (uri, vhost) = await fixture.CreateIsolatedVhostAsync();
        var logger = new CapturingLogger<RabbitMqTransport>();
        var clientName = UniqueName("kill-midbatch");

        await using var transport = new RabbitMqTransport(logger)
        {
            ConsumerAckBatchSize = 32,
            // Long flush interval so the partial batch remains buffered when the broker kills the connection.
            ConsumerAckFlushInterval = TimeSpan.FromSeconds(15),
            ClientProvidedName = clientName,
        }.ConnectionString(uri);
        await transport.Start("rmq");

        var contractName = UniqueName("evt.killmidbatch");
        var epName = UniqueName("killmidbatch-ep");
        var ep = new EndpointDefinition(
            epName,
            "rmq",
            [new MessageContractId(contractName, 1)],
            PrefetchCount: 64,
            ConcurrentMessageLimit: 8,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var connection = transport.TryGetOpenConsumerConnection();
        Assert.NotNull(connection);
        var connectionDropped = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var connectionRecovered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        connection.ConnectionShutdownAsync += (_, e) =>
        {
            if (e.Initiator != ShutdownInitiator.Application)
            {
                connectionDropped.TrySetResult();
            }

            return Task.CompletedTask;
        };
        connection.RecoverySucceededAsync += (_, _) =>
        {
            connectionRecovered.TrySetResult();
            return Task.CompletedTask;
        };

        var deliveryCounts = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        var completedOnFirstPass = 0;
        var firstPassCompleted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var allTwelveCompletedTwice = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var sentinelDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var consumer = transport.CreateConsumer(ep, (msg, _) =>
        {
            var id = msg.Envelope.MessageId;
            if (id == "sentinel")
            {
                sentinelDone.TrySetResult();
                return Task.CompletedTask;
            }

            var attempt = deliveryCounts.AddOrUpdate(id, 1, (_, c) => c + 1);
            if (attempt == 1)
            {
                if (Interlocked.Increment(ref completedOnFirstPass) == totalMessages)
                {
                    firstPassCompleted.TrySetResult();
                }
            }
            else if (deliveryCounts.Count == totalMessages && deliveryCounts.Values.All(c => c >= 2))
            {
                allTwelveCompletedTwice.TrySetResult();
            }

            return Task.CompletedTask;
        });

        await consumer.Start();

        for (var i = 1; i <= totalMessages; i++)
        {
            await transport.Publisher.Send(CreateEnvelope(contractName, $"id-{i}"), epName);
        }

        await firstPassCompleted.Task.WaitAsync(SafetyTimeout);

        // Locate our isolated vhost consumer connection via RabbitMQ Management API and close it while the partial batch sits unflushed.
        var connNames = await WaitForVhostConnectionNamesAsync(vhost, $"{clientName}-consume", SafetyTimeout);
        foreach (var connName in connNames)
        {
            using var req = new HttpRequestMessage(HttpMethod.Delete, $"connections/{Uri.EscapeDataString(connName)}");
            req.Headers.Add("X-Reason", "integration-test-mid-batch-kill");
            using var resp = await fixture.ManagementClient.SendAsync(req);
            resp.EnsureSuccessStatusCode();
        }

        await connectionDropped.Task.WaitAsync(SafetyTimeout);
        await connectionRecovered.Task.WaitAsync(SafetyTimeout);
        await allTwelveCompletedTwice.Task.WaitAsync(SafetyTimeout);

        var sentinelRes = await transport.Publisher.Send(CreateEnvelope(contractName, "sentinel"), epName);
        Assert.True(sentinelRes.Confirmed && sentinelRes.Routed);
        await sentinelDone.Task.WaitAsync(SafetyTimeout);

        await consumer.Stop();

        using (var info = await fixture.WaitForQueueInfoAsync(
            vhost,
            epName,
            root => root.TryGetProperty("messages_ready", out var r) && r.GetInt32() == 0
                    && root.TryGetProperty("messages_unacknowledged", out var u) && u.GetInt32() == 0,
            SafetyTimeout))
        {
            Assert.Equal(0, info.RootElement.GetProperty("messages_ready").GetInt32());
            Assert.Equal(0, info.RootElement.GetProperty("messages_unacknowledged").GetInt32());
        }

        Assert.Equal(totalMessages, deliveryCounts.Count);
        Assert.All(deliveryCounts.Values, count => Assert.True(count >= 2));
        Assert.DoesNotContain(
            logger.Entries,
            e => e.Message.Contains("406", StringComparison.Ordinal)
                 || e.Message.Contains("PRECONDITION_FAILED", StringComparison.OrdinalIgnoreCase));

        await transport.Stop();
    }

    [Fact]
    public async Task BatchAck_SlowHeadOfLineHandler_RealBrokerDrainsLaterMessagesWithoutPrefetchDeadlock()
    {
        const int extraMessages = 24;
        var (uri, vhost) = await fixture.CreateIsolatedVhostAsync();
        var logger = new CapturingLogger<RabbitMqTransport>();

        await using var transport = new RabbitMqTransport(logger)
        {
            ConsumerAckBatchSize = 4,
            ConsumerAckFlushInterval = TimeSpan.FromMilliseconds(10),
        }.ConnectionString(uri);
        await transport.Start("rmq");

        var contractName = UniqueName("evt.hol");
        var epName = UniqueName("hol-ep");
        var ep = new EndpointDefinition(
            epName,
            "rmq",
            [new MessageContractId(contractName, 1)],
            PrefetchCount: 8,
            ConcurrentMessageLimit: 4,
            Durable: true);
        await transport.Provisioner.Provision(ep);

        var tag1Entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseTag1 = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var laterCount = 0;
        var allLaterDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var consumer = transport.CreateConsumer(ep, async (msg, ct) =>
        {
            if (msg.Envelope.MessageId == "hol-1")
            {
                tag1Entered.TrySetResult();
                await releaseTag1.Task.WaitAsync(ct).ConfigureAwait(false);
            }
            else if (Interlocked.Increment(ref laterCount) == extraMessages)
            {
                allLaterDone.TrySetResult();
            }
        });

        try
        {
            await consumer.Start();
            await transport.Publisher.Send(CreateEnvelope(contractName, "hol-1"), epName);
            await tag1Entered.Task.WaitAsync(SafetyTimeout);

            for (var i = 2; i <= extraMessages + 1; i++)
            {
                await transport.Publisher.Send(CreateEnvelope(contractName, $"hol-{i}"), epName);
            }

            // With PrefetchCount = 8 and 24 extra messages, completion proves P1-B drained acks past stuck hol-1.
            await allLaterDone.Task.WaitAsync(SafetyTimeout);

            releaseTag1.TrySetResult();

            using (var info = await fixture.WaitForQueueInfoAsync(
                vhost,
                epName,
                root => root.TryGetProperty("messages_ready", out var r) && r.GetInt32() == 0
                        && root.TryGetProperty("messages_unacknowledged", out var u) && u.GetInt32() == 0,
                SafetyTimeout))
            {
                Assert.Equal(0, info.RootElement.GetProperty("messages_unacknowledged").GetInt32());
            }

            Assert.Equal(0, transport.ConsumerUnexpectedShutdownCount);
            Assert.Equal(0, transport.ConsumerRecoveryCount);
            await consumer.Stop();
            await transport.Stop();
        }
        finally
        {
            releaseTag1.TrySetResult();
        }
    }

    private async Task<IReadOnlyList<string>> WaitForVhostConnectionNamesAsync(
        string vhostName,
        string clientProvidedName,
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
                    if (doc.RootElement.ValueKind == JsonValueKind.Array && doc.RootElement.GetArrayLength() > 0)
                    {
                        var names = new List<string>();
                        foreach (var conn in doc.RootElement.EnumerateArray())
                        {
                            if (conn.TryGetProperty("name", out var nameProp))
                            {
                                var name = nameProp.GetString();
                                if (!string.IsNullOrEmpty(name)
                                    && (!conn.TryGetProperty("client_properties", out var props)
                                        || !props.TryGetProperty("connection_name", out var cName)
                                        || string.Equals(cName.GetString(), clientProvidedName, StringComparison.Ordinal)))
                                {
                                    names.Add(name);
                                }
                            }
                        }

                        if (names.Count > 0)
                        {
                            return names;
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
