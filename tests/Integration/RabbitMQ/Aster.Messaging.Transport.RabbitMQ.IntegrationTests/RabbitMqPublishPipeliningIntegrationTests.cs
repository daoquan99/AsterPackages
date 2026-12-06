using System.Collections.Concurrent;
using System.Text;
using System.Text.Json;
using Aster.Messaging.Transport;
using RabbitMQ.Client;
using RabbitMQ.Client.Events;

namespace Aster.Messaging.Transport.RabbitMQ.IntegrationTests;

[Collection(RabbitMqSharedFixtures.Name)]
public sealed class RabbitMqPublishPipeliningIntegrationTests(RabbitMqContainerFixture fixture)
{
    private static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(45);

    private static string UniqueName(string prefix) => $"{prefix}-{Guid.NewGuid():N}";

    private static MessageEnvelope CreateEnvelope(
        string messageType,
        string messageId,
        int payloadBytes = 256)
    {
        var payload = new byte[payloadBytes];
        Array.Fill(payload, (byte)'a');
        return new MessageEnvelope(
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
            Body: payload);
    }

    [Fact]
    public async Task Publish_Concurrent200OnSingleChannel_AllConfirmedAndDelivered_MaxObservedWriterIsOne()
    {
        const int total = 200;
        var (uri, vhost) = await fixture.CreateIsolatedVhostAsync();
        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            MaxInFlightPublishesPerChannel = 128,
        }.ConnectionString(uri);
        await transport.Start("rmq");

        var contractName = UniqueName("evt.pipe200");
        var epName = UniqueName("pipe200-ep");
        var ep = new EndpointDefinition(epName, "rmq", [new MessageContractId(contractName, 1)], PrefetchCount: 64, ConcurrentMessageLimit: 8, Durable: true);
        await transport.Provisioner.Provision(ep);

        var received = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        var allDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var consumer = transport.CreateConsumer(ep, (msg, _) =>
        {
            received.AddOrUpdate(msg.Envelope.MessageId, 1, (_, c) => c + 1);
            if (received.Count == total)
            {
                allDone.TrySetResult();
            }

            return Task.CompletedTask;
        });
        await consumer.Start();

        var tasks = Enumerable.Range(0, total)
            .Select(i => transport.Publisher.Publish(CreateEnvelope(contractName, $"p-{i}")))
            .ToArray();
        var results = await Task.WhenAll(tasks).WaitAsync(SafetyTimeout);

        Assert.All(results, r => Assert.True(r is { Confirmed: true, Routed: true }));
        Assert.Equal(1, transport.MaxObservedConcurrentChannelUsage);
        Assert.Equal(128, transport.AvailablePublisherInFlightPermitsForTesting);

        await allDone.Task.WaitAsync(SafetyTimeout);
        using (var drained = await fixture.WaitForQueueInfoAsync(
            vhost,
            epName,
            root => root.TryGetProperty("messages_ready", out var r) && r.GetInt32() == 0
                    && root.TryGetProperty("messages_unacknowledged", out var u) && u.GetInt32() == 0,
            SafetyTimeout))
        {
            Assert.Equal(0, drained.RootElement.GetProperty("messages_unacknowledged").GetInt32());
        }

        Assert.Equal(total, received.Count);
        Assert.All(received, kvp => Assert.Equal(1, kvp.Value));

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task Send_ConcurrentOnSingleChannel_OneBrokerNackAndOneReturn_OnlyThoseFail_ChannelStaysOpen()
    {
        const int total = 24;
        var (uri, _) = await fixture.CreateIsolatedVhostAsync();
        var okQueue = UniqueName("pipe-ok-q");
        var fullQueue = UniqueName("pipe-full-q");
        var missingQueue = UniqueName("pipe-missing-q");

        var factory = new ConnectionFactory { Uri = new Uri(uri) };
        await using (var conn = await factory.CreateConnectionAsync())
        await using (var ch = await conn.CreateChannelAsync())
        {
            await ch.QueueDeclareAsync(okQueue, durable: true, exclusive: false, autoDelete: false);
            await ch.QueueDeclareAsync(
                fullQueue,
                durable: true,
                exclusive: false,
                autoDelete: false,
                arguments: new Dictionary<string, object?>
                {
                    ["x-max-length"] = 0,
                    ["x-overflow"] = "reject-publish",
                });
        }

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            MaxInFlightPublishesPerChannel = 64,
        }.ConnectionString(uri);
        await transport.Start("rmq");

        var contractName = UniqueName("cmd.pipenack");
        // Warm up channel 1 so reset counter stays 0.
        Assert.True((await transport.Publisher.Send(CreateEnvelope(contractName, "warm"), okQueue)).Confirmed);
        var resetsBefore = transport.PublisherChannelResetCount;

        var tasks = new Task<TransportPublishResult>[total];
        for (var i = 0; i < total; i++)
        {
            var dest = i is 3 or 11 ? fullQueue : (i == 17 ? missingQueue : okQueue);
            tasks[i] = transport.Publisher.Send(CreateEnvelope(contractName, $"s-{i}"), dest);
        }

        var results = await Task.WhenAll(tasks).WaitAsync(SafetyTimeout);
        for (var i = 0; i < total; i++)
        {
            if (i is 3 or 11)
            {
                Assert.False(results[i].Confirmed, $"Expected nack (Confirmed=false) at index {i}.");
                Assert.True(results[i].Routed);
            }
            else if (i == 17)
            {
                Assert.True(results[i].Confirmed);
                Assert.False(results[i].Routed, "Expected basic.return (Routed=false) at index 17.");
            }
            else
            {
                Assert.True(results[i] is { Confirmed: true, Routed: true }, $"Expected confirmed send at index {i}.");
            }
        }

        Assert.Equal(resetsBefore, transport.PublisherChannelResetCount);
        Assert.Equal(64, transport.AvailablePublisherInFlightPermitsForTesting);

        await transport.Stop();
    }

    [Fact]
    public async Task KillPublishConnection_ViaManagementApi_While64PlusPublishesInFlightOnSingleChannel_ZeroLossOfConfirmed_ZeroDuplicates()
    {
        const int concurrentWorkers = 96;
        var (uri, vhost) = await fixture.CreateIsolatedVhostAsync();
        var clientName = UniqueName("pipe-kill-conn");

        await using var transport = new RabbitMqTransport
        {
            ClientProvidedName = clientName,
            SeparateConsumerConnection = true,
            PublisherChannelCount = 1,
            MaxInFlightPublishesPerChannel = 128,
            PublishTimeout = TimeSpan.FromSeconds(10),
        }.ConnectionString(uri);
        await transport.Start("rmq");

        var pubConn = transport.TryGetOpenConnection()!;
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

        var contractName = UniqueName("evt.killpipe");
        var epName = UniqueName("killpipe-ep");
        var ep = new EndpointDefinition(epName, "rmq", [new MessageContractId(contractName, 1)], PrefetchCount: 256, ConcurrentMessageLimit: 16, Durable: true);
        await transport.Provisioner.Provision(ep);

        var receivedCounts = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        await using var consumer = transport.CreateConsumer(ep, (msg, _) =>
        {
            receivedCounts.AddOrUpdate(msg.Envelope.MessageId, 1, (_, c) => c + 1);
            return Task.CompletedTask;
        });
        await consumer.Start();

        // Warm up exchange cache on channel 1 so workers pipeline directly onto the broker.
        Assert.True((await transport.Publisher.Publish(CreateEnvelope(contractName, "warm-0"))).Confirmed);

        var confirmedIds = new ConcurrentDictionary<string, byte>(StringComparer.Ordinal);
        var failedIds = new ConcurrentDictionary<string, byte>(StringComparer.Ordinal);
        var unexpectedErrors = new ConcurrentQueue<Exception>();
        var inFlight = 0;
        var confirmedCount = 0;
        var stopProducing = 0;
        var seq = 0;
        var enoughInFlight = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var workerTasks = Enumerable.Range(0, concurrentWorkers).Select(async _ =>
        {
            while (Volatile.Read(ref stopProducing) == 0)
            {
                var id = $"m-{Interlocked.Increment(ref seq)}";
                var currentInFlight = Interlocked.Increment(ref inFlight);
                if (currentInFlight >= 64 && Volatile.Read(ref confirmedCount) >= 16)
                {
                    enoughInFlight.TrySetResult();
                }

                try
                {
                    var res = await transport.Publisher.Publish(CreateEnvelope(contractName, id, payloadBytes: 2048)).ConfigureAwait(false);
                    if (res is { Confirmed: true, Routed: true })
                    {
                        confirmedIds.TryAdd(id, 0);
                        if (Interlocked.Increment(ref confirmedCount) >= 16 && Volatile.Read(ref inFlight) >= 64)
                        {
                            enoughInFlight.TrySetResult();
                        }
                    }
                    else
                    {
                        failedIds.TryAdd(id, 0);
                    }
                }
                catch (TransportUnavailableException)
                {
                    failedIds.TryAdd(id, 0);
                    // Wait until kill signal has stopped workers rather than hammering recovery loop.
                    break;
                }
                catch (MessagingException)
                {
                    failedIds.TryAdd(id, 0);
                    break;
                }
                catch (Exception ex)
                {
                    unexpectedErrors.Enqueue(ex);
                    break;
                }
                finally
                {
                    Interlocked.Decrement(ref inFlight);
                }
            }
        }).ToArray();

        await enoughInFlight.Task.WaitAsync(SafetyTimeout);

        var conns = await WaitForVhostConnectionsByPrefixAsync(vhost, clientName, expectedCount: 2, SafetyTimeout);
        var publishBrokerConn = conns.Single(c => c.ConnectionName == $"{clientName}-publish");
        using (var req = new HttpRequestMessage(HttpMethod.Delete, $"connections/{Uri.EscapeDataString(publishBrokerConn.BrokerName)}"))
        {
            req.Headers.Add("X-Reason", "p12-pipelining-kill-connection");
            using var resp = await fixture.ManagementClient.SendAsync(req);
            resp.EnsureSuccessStatusCode();
        }

        await pubDropped.Task.WaitAsync(SafetyTimeout);
        Volatile.Write(ref stopProducing, 1);

        await Task.WhenAll(workerTasks).WaitAsync(SafetyTimeout);
        Assert.Empty(unexpectedErrors);
        Assert.NotEmpty(confirmedIds);
        Assert.NotEmpty(failedIds);

        // Wait for -publish recovery and verify full pipeline capacity is usable afterwards.
        await pubRecovered.Task.WaitAsync(SafetyTimeout);
        var postRecoverRes = await transport.Publisher.Publish(CreateEnvelope(contractName, "post-recover")).WaitAsync(SafetyTimeout);
        Assert.True(postRecoverRes is { Confirmed: true, Routed: true });
        confirmedIds.TryAdd("post-recover", 0);
        confirmedIds.TryAdd("warm-0", 0);

        // Drain queue on consumer side.
        using (var drained = await fixture.WaitForQueueInfoAsync(
            vhost,
            epName,
            root => root.TryGetProperty("messages_ready", out var r) && r.GetInt32() == 0
                    && root.TryGetProperty("messages_unacknowledged", out var u) && u.GetInt32() == 0,
            SafetyTimeout))
        {
            Assert.Equal(0, drained.RootElement.GetProperty("messages_ready").GetInt32());
            Assert.Equal(0, drained.RootElement.GetProperty("messages_unacknowledged").GetInt32());
        }

        // Wait briefly for consumer delivery callbacks of drained messages to finish updating receivedCounts.
        var deadline = DateTime.UtcNow + SafetyTimeout;
        while (confirmedIds.Keys.Any(id => !receivedCounts.ContainsKey(id)) && DateTime.UtcNow < deadline)
        {
            await Task.Delay(25);
        }

        // 0 missing of confirmed.
        foreach (var confirmedId in confirmedIds.Keys)
        {
            Assert.True(receivedCounts.ContainsKey(confirmedId), $"Confirmed message '{confirmedId}' was missing on consumer.");
        }

        // 0 library-caused duplicates (caller never retried any id).
        var duplicates = receivedCounts
            .Where(kvp => kvp.Value != 1)
            .OrderBy(kvp => kvp.Key, StringComparer.Ordinal)
            .ToArray();
        Assert.True(
            duplicates.Length == 0,
            $"Observed {duplicates.Length} duplicate/non-once deliveries (confirmed={confirmedIds.Count}, failed={failedIds.Count}, totalReceivedUnique={receivedCounts.Count}). First: "
            + string.Join(", ", duplicates.Take(10).Select(kvp => $"{kvp.Key}={kvp.Value}")));

        Assert.Equal(128, transport.AvailablePublisherInFlightPermitsForTesting);

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task ClosePublisherChannel_While64PlusPublishesInFlightOnSingleChannel_ConnectionStaysOpen_ZeroLoss_ZeroDuplicates_CapacityRestored()
    {
        const int concurrentWorkers = 96;
        var (uri, vhost) = await fixture.CreateIsolatedVhostAsync();

        await using var transport = new RabbitMqTransport
        {
            SeparateConsumerConnection = true,
            PublisherChannelCount = 1,
            MaxInFlightPublishesPerChannel = 128,
            PublishTimeout = TimeSpan.FromSeconds(10),
        }.ConnectionString(uri);
        await transport.Start("rmq");

        var contractName = UniqueName("evt.killchan");
        var epName = UniqueName("killchan-ep");
        var ep = new EndpointDefinition(epName, "rmq", [new MessageContractId(contractName, 1)], PrefetchCount: 256, ConcurrentMessageLimit: 16, Durable: true);
        await transport.Provisioner.Provision(ep);

        var receivedCounts = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        await using var consumer = transport.CreateConsumer(ep, (msg, _) =>
        {
            receivedCounts.AddOrUpdate(msg.Envelope.MessageId, 1, (_, c) => c + 1);
            return Task.CompletedTask;
        });
        await consumer.Start();

        Assert.True((await transport.Publisher.Publish(CreateEnvelope(contractName, "warm-0"))).Confirmed);
        var ch1 = transport.TryGetFirstOpenPublisherChannelForTesting()!;
        Assert.NotNull(ch1);

        var confirmedIds = new ConcurrentDictionary<string, byte>(StringComparer.Ordinal);
        var failedIds = new ConcurrentDictionary<string, byte>(StringComparer.Ordinal);
        var unexpectedErrors = new ConcurrentQueue<Exception>();
        var inFlight = 0;
        var confirmedCount = 0;
        var stopProducing = 0;
        var seq = 0;
        var enoughInFlight = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var workerTasks = Enumerable.Range(0, concurrentWorkers).Select(async _ =>
        {
            while (Volatile.Read(ref stopProducing) == 0)
            {
                var id = $"c-{Interlocked.Increment(ref seq)}";
                var currentInFlight = Interlocked.Increment(ref inFlight);
                if (currentInFlight >= 64 && Volatile.Read(ref confirmedCount) >= 16)
                {
                    enoughInFlight.TrySetResult();
                }

                try
                {
                    var res = await transport.Publisher.Publish(CreateEnvelope(contractName, id, payloadBytes: 2048)).ConfigureAwait(false);
                    if (res is { Confirmed: true, Routed: true })
                    {
                        confirmedIds.TryAdd(id, 0);
                        if (Interlocked.Increment(ref confirmedCount) >= 16 && Volatile.Read(ref inFlight) >= 64)
                        {
                            enoughInFlight.TrySetResult();
                        }
                    }
                    else
                    {
                        failedIds.TryAdd(id, 0);
                    }
                }
                catch (TransportUnavailableException)
                {
                    failedIds.TryAdd(id, 0);
                    break;
                }
                catch (Exception ex)
                {
                    unexpectedErrors.Enqueue(ex);
                    break;
                }
                finally
                {
                    Interlocked.Decrement(ref inFlight);
                }
            }
        }).ToArray();

        await enoughInFlight.Task.WaitAsync(SafetyTimeout);

        // Close ONLY the active publisher AMQP channel (using non-Application initiator via ShutdownEventArgs) while connection remains open.
        await ch1.CloseAsync(new ShutdownEventArgs(ShutdownInitiator.Peer, 504, "simulated-channel-kill"), abort: false);
        Volatile.Write(ref stopProducing, 1);

        await Task.WhenAll(workerTasks).WaitAsync(SafetyTimeout);
        Assert.Empty(unexpectedErrors);
        Assert.NotEmpty(confirmedIds);
        Assert.NotEmpty(failedIds);
        Assert.True(transport.TryGetOpenConnection() is { IsOpen: true });
        Assert.Equal(128, transport.AvailablePublisherInFlightPermitsForTesting);

        // Recreated channel handles full concurrency immediately.
        var followUp = await Task.WhenAll(Enumerable.Range(0, 64)
            .Select(i => transport.Publisher.Publish(CreateEnvelope(contractName, $"after-{i}")))).WaitAsync(SafetyTimeout);
        Assert.All(followUp, r => Assert.True(r is { Confirmed: true, Routed: true }));
        for (var i = 0; i < 64; i++)
        {
            confirmedIds.TryAdd($"after-{i}", 0);
        }

        confirmedIds.TryAdd("warm-0", 0);

        using (var drained = await fixture.WaitForQueueInfoAsync(
            vhost,
            epName,
            root => root.TryGetProperty("messages_ready", out var r) && r.GetInt32() == 0
                    && root.TryGetProperty("messages_unacknowledged", out var u) && u.GetInt32() == 0,
            SafetyTimeout))
        {
            Assert.Equal(0, drained.RootElement.GetProperty("messages_unacknowledged").GetInt32());
        }

        var deadline = DateTime.UtcNow + SafetyTimeout;
        while (confirmedIds.Keys.Any(id => !receivedCounts.ContainsKey(id)) && DateTime.UtcNow < deadline)
        {
            await Task.Delay(25);
        }

        foreach (var confirmedId in confirmedIds.Keys)
        {
            Assert.True(receivedCounts.ContainsKey(confirmedId), $"Confirmed message '{confirmedId}' was missing on consumer.");
        }

        var duplicates = receivedCounts
            .Where(kvp => kvp.Value != 1)
            .OrderBy(kvp => kvp.Key, StringComparer.Ordinal)
            .ToArray();
        Assert.True(
            duplicates.Length == 0,
            $"Observed {duplicates.Length} duplicate/non-once deliveries (confirmed={confirmedIds.Count}, failed={failedIds.Count}, totalReceivedUnique={receivedCounts.Count}). First: "
            + string.Join(", ", duplicates.Take(10).Select(kvp => $"{kvp.Key}={kvp.Value}")));

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task Publish_PipelinedWaveAfterOutOfBandExchangeDelete_RealBroker_AllRecoveredAndDelivered()
    {
        const int waveSize = 32;
        var (uri, vhost) = await fixture.CreateIsolatedVhostAsync();

        await using var transport = new RabbitMqTransport
        {
            PublisherChannelCount = 1,
            MaxInFlightPublishesPerChannel = 64,
        }.ConnectionString(uri);
        await transport.Start("rmq");

        var contractName = UniqueName("evt.pipeoob");
        var exchangeName = $"aster.{contractName}.v1";
        var epName = UniqueName("pipeoob-ep");
        var ep = new EndpointDefinition(epName, "rmq", [new MessageContractId(contractName, 1)], PrefetchCount: 64, ConcurrentMessageLimit: 8, Durable: true);
        await transport.Provisioner.Provision(ep);

        var received = new ConcurrentDictionary<string, byte>(StringComparer.Ordinal);
        var seedReceived = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var waveDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using var consumer = transport.CreateConsumer(ep, (msg, _) =>
        {
            var id = msg.Envelope.MessageId;
            if (id == "seed-1")
            {
                seedReceived.TrySetResult();
            }
            else if (id.StartsWith("wave-", StringComparison.Ordinal))
            {
                if (received.TryAdd(id, 0) && received.Count == waveSize)
                {
                    waveDone.TrySetResult();
                }
            }

            return Task.CompletedTask;
        });
        await consumer.Start();

        var seedRes = await transport.Publisher.Publish(CreateEnvelope(contractName, "seed-1")).WaitAsync(SafetyTimeout);
        Assert.True(seedRes is { Confirmed: true, Routed: true });
        await seedReceived.Task.WaitAsync(SafetyTimeout);

        // Delete the exchange out-of-band on the broker while transport caches it in _declaredExchanges.
        var factory = new ConnectionFactory { Uri = new Uri(uri) };
        await using (var extConn = await factory.CreateConnectionAsync())
        await using (var extCh = await extConn.CreateChannelAsync())
        {
            await extCh.ExchangeDeleteAsync(exchangeName);
        }

        // Launch 32 concurrent pipelined publishes against the now-deleted exchange.
        var waveTasks = Enumerable.Range(0, waveSize)
            .Select(i => transport.Publisher.Publish(CreateEnvelope(contractName, $"wave-{i}")))
            .ToArray();
        var waveResults = await Task.WhenAll(waveTasks).WaitAsync(SafetyTimeout);

        Assert.All(waveResults, r => Assert.True(r is { Confirmed: true, Routed: true }));
        await waveDone.Task.WaitAsync(SafetyTimeout);

        using (var drained = await fixture.WaitForQueueInfoAsync(
            vhost,
            epName,
            root => root.TryGetProperty("messages_ready", out var r) && r.GetInt32() == 0
                    && root.TryGetProperty("messages_unacknowledged", out var u) && u.GetInt32() == 0,
            SafetyTimeout))
        {
            Assert.Equal(0, drained.RootElement.GetProperty("messages_unacknowledged").GetInt32());
        }

        Assert.Equal(waveSize, received.Count);
        Assert.Equal(64, transport.AvailablePublisherInFlightPermitsForTesting);

        await consumer.Stop();
        await transport.Stop();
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
