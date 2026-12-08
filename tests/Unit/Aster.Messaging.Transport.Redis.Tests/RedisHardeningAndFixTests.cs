using System.Collections.Concurrent;
using System.Globalization;
using System.Reflection;
using System.Text;
using Aster.Messaging;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.Redis;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using StackExchange.Redis;

namespace Aster.Messaging.Transport.Redis.Tests;

public sealed class RedisHardeningAndFixTests
{
    private static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(5);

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

    private static RedisServerException ServerException(RedisErrorKind kind, string message) =>
        new(kind, CommandFlags.None, message);

    private static RedisConnectionException ConnectionException(string message) =>
        new(ConnectionFailureType.UnableToConnect, CommandFlags.None, message, null, CommandStatus.Unknown);

    private static MessageEnvelope CreateEnvelope(string messageId = "m-1", byte[]? body = null) =>
        new(
            MessageId: messageId,
            MessageType: "orders.created",
            SchemaVersion: 1,
            ContentType: "application/json",
            CreatedAtUtc: new DateTimeOffset(2026, 12, 1, 0, 0, 0, TimeSpan.Zero),
            CorrelationId: "corr-1",
            CausationId: null,
            TraceParent: null,
            TenantId: null,
            PartitionKey: null,
            Headers: new Dictionary<string, string>(StringComparer.Ordinal),
            Body: body ?? Encoding.UTF8.GetBytes("{\"ok\":true}"));

    private static StreamEntry CreateStreamEntry(string streamId, string messageId, byte[]? body = null)
    {
        var env = CreateEnvelope(messageId, body);
        return new StreamEntry(streamId, RedisEnvelopeMapper.ToStreamEntries(env));
    }

    [Fact]
    public async Task P1_1_BackgroundSteps_SurviveRedisServerException_AndReflectHealth_AndStopCleansUp()
    {
        var time = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var logger = new CapturingLogger<RedisTransport>();
        var db = new ProgrammableDatabasePort();
        var factory = new ProgrammablePortFactory(db);

        await using var transport = new RedisTransport(logger, time, factory)
            .EndPoints("127.0.0.1:6379");
        transport.ClaimIdleTime = TimeSpan.FromSeconds(5);
        transport.ClaimInterval = TimeSpan.FromSeconds(1);
        transport.TrimInterval = TimeSpan.FromSeconds(5);
        transport.HealthInterval = TimeSpan.FromSeconds(30);

        await transport.Start("redis");

        var c1 = new MessageContractId("orders.created", 1);
        var ep = new EndpointDefinition("ep-p1", "redis", [c1], PrefetchCount: 4, ConcurrentMessageLimit: 2, Durable: true);
        await transport.Provisioner.Provision(ep);

        var epStream = RedisValidation.FormatEndpointStreamKey("aster", "ep-p1");
        var contractStream = RedisValidation.FormatContractStreamKey("aster", c1);

        // Deliver two messages into handler hold so both streams have owned pending IDs.
        var holdBoth = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = 0;
        var bothEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        db.EnqueueRead(epStream, CreateStreamEntry("100-1", "msg-ep"));
        db.EnqueueRead(contractStream, CreateStreamEntry("200-1", "msg-contract"));

        var consumer = transport.CreateConsumer(ep, async (_, ct) =>
        {
            if (Interlocked.Increment(ref entered) >= 2)
            {
                bothEntered.TrySetResult();
            }

            await holdBoth.Task.WaitAsync(ct);
        });
        await consumer.Start();
        await bothEntered.Task.WaitAsync(SafetyTimeout);

        // 1. Heartbeat throws LOADING on epStream twice, while contractStream MUST still be heartbeated.
        db.OnStreamPendingMessages = (key, _, _, cName, _, _) =>
        {
            var k = key.ToString();
            if (k == epStream)
            {
                return Task.FromResult(new[] { new RedisPendingMessage("100-1", cName.ToString(), 0, 1) });
            }

            if (k == contractStream)
            {
                return Task.FromResult(new[] { new RedisPendingMessage("200-1", cName.ToString(), 0, 1) });
            }

            return Task.FromResult(Array.Empty<RedisPendingMessage>());
        };

        var loadingFailuresLeft = 2;
        var contractHeartbeats = 0;
        db.OnStreamClaimIdsOnly = (key, groupName, consumerName, _, ids) =>
        {
            if (key.ToString() == epStream && Volatile.Read(ref loadingFailuresLeft) > 0)
            {
                Interlocked.Decrement(ref loadingFailuresLeft);
                throw ServerException(RedisErrorKind.Loading, "LOADING Redis is loading the dataset in memory");
            }

            if (key.ToString() == contractStream)
            {
                Interlocked.Increment(ref contractHeartbeats);
            }

            return Task.FromResult(ids);
        };

        // Trigger two heartbeat cycles via FakeTimeProvider (ClaimIdleTime / 3 = 1.66s) and wait for cycle completion.
        time.Advance(TimeSpan.FromSeconds(2));
        await WaitUntilAsync(
            () => Volatile.Read(ref contractHeartbeats) >= 1
                && Volatile.Read(ref loadingFailuresLeft) == 1
                && logger.Entries.Any(e => e.Level == LogLevel.Warning && e.EventId.Id is >= 2800 and <= 2999),
            "first heartbeat cycle completed with LOADING warning");

        time.Advance(TimeSpan.FromSeconds(2));
        await WaitUntilAsync(
            () => Volatile.Read(ref contractHeartbeats) >= 2
                && Volatile.Read(ref loadingFailuresLeft) == 0
                && transport.GetHealth().Status == TransportHealthStatus.Degraded,
            "second heartbeat cycle completed and degraded transport health");

        Assert.True(Volatile.Read(ref contractHeartbeats) >= 2, $"Expected >= 2 heartbeats on healthy stream, got {contractHeartbeats}.");
        Assert.Equal(TransportHealthStatus.Degraded, transport.GetHealth().Status);

        // Warning logged with exception type name only (never host or raw LOADING message).
        Assert.Contains(logger.Entries, e =>
            e.Level == LogLevel.Warning
            && e.EventId.Id is >= 2800 and <= 2999
            && e.Message.Contains("RedisServerException", StringComparison.Ordinal)
            && !e.Message.Contains("127.0.0.1", StringComparison.Ordinal)
            && !e.Message.Contains("loading the dataset", StringComparison.OrdinalIgnoreCase));

        // Subsequent heartbeat succeeds and health recovers.
        time.Advance(TimeSpan.FromSeconds(2));
        await WaitUntilAsync(
            () => Volatile.Read(ref contractHeartbeats) >= 3
                && transport.GetHealth().Status == TransportHealthStatus.Healthy,
            "third heartbeat cycle completed and recovered transport health");
        Assert.Equal(TransportHealthStatus.Healthy, transport.GetHealth().Status);

        // 2. Claim throws LOADING on StreamAutoClaimAsync for epStream, and on LookupDeliveryCountsAsync for contractStream.
        db.OnStreamAutoClaim = (key, _, _, _, _, _) =>
        {
            if (key.ToString() == epStream)
            {
                throw ServerException(RedisErrorKind.Loading, "LOADING Redis is loading the dataset in memory");
            }

            return Task.FromResult(new RedisAutoClaimBatch("0-0", [CreateStreamEntry("200-9", "claimed-9")], []));
        };
        db.OnStreamPendingMessages = (key, _, _, _, _, _) =>
        {
            if (key.ToString() == contractStream)
            {
                throw ServerException(RedisErrorKind.Loading, "LOADING Redis is loading the dataset in memory");
            }

            return Task.FromResult(Array.Empty<RedisPendingMessage>());
        };

        // Must NOT throw on either failure, and second run must still execute.
        await transport.RunClaimOnceAsync();
        await transport.RunClaimOnceAsync();
        Assert.Equal(TransportHealthStatus.Degraded, transport.GetHealth().Status);

        db.OnStreamAutoClaim = null;
        db.OnStreamPendingMessages = null;
        await transport.RunClaimOnceAsync();
        Assert.Equal(TransportHealthStatus.Healthy, transport.GetHealth().Status);

        // 3. Trim + Lua DELCONSUMER throw LOADING on first stream/consumer, second still proceeds, next run succeeds.
        var trimmedStreams = new ConcurrentQueue<string>();
        db.KnownGroupsByStream[epStream] = ["ep-p1"];
        db.KnownGroupsByStream[contractStream] = ["ep-p1"];
        db.OnStreamGroupInfo = key =>
        {
            if (key.ToString() == epStream)
            {
                throw ServerException(RedisErrorKind.Loading, "LOADING Redis is loading the dataset in memory");
            }

            trimmedStreams.Enqueue(key.ToString());
            return Task.FromResult(new[] { new RedisStreamGroupMetadata("ep-p1", 1, 0, "10-0") });
        };

        await transport.RunTrimOnceAsync();
        Assert.Contains(contractStream, trimmedStreams);

        db.OnStreamGroupInfo = key => Task.FromResult(new[] { new RedisStreamGroupMetadata("ep-p1", 2, 0, "10-0") });
        db.OnStreamConsumerInfo = (key, _) => Task.FromResult(new[]
        {
            new RedisStreamConsumerMetadata("dead-1", 0, 10_000_000),
            new RedisStreamConsumerMetadata("dead-2", 0, 10_000_000),
        });
        var luaCalls = 0;
        db.OnScriptEvaluate = (_, _, values) =>
        {
            luaCalls++;
            if (values.Length >= 2 && values[1].ToString() == "dead-1")
            {
                throw ServerException(RedisErrorKind.Loading, "LOADING Redis is loading the dataset in memory");
            }

            return Task.FromResult(RedisResult.Create(1));
        };

        var deleted = await transport.RunConsumerCleanupOnceAsync(TimeSpan.Zero);
        Assert.True(luaCalls >= 2);
        Assert.True(deleted >= 1);

        // Clear errors & release handlers -> Stop & DisposeAsync must succeed cleanly.
        db.OnStreamGroupInfo = null;
        db.OnStreamConsumerInfo = null;
        db.OnScriptEvaluate = null;
        db.OnStreamClaimIdsOnly = null;

        holdBoth.TrySetResult();
        await transport.Stop().WaitAsync(SafetyTimeout);
        await transport.DisposeAsync().AsTask().WaitAsync(SafetyTimeout);
    }

    [Fact]
    public async Task P1_1_StopAndDisposeAsync_CleanUpAllConsumersAndConnectGate_WhenConnectOrConsumerFails()
    {
        var db = new ProgrammableDatabasePort();
        var factory = new ProgrammablePortFactory(db);
        var connectEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var connectCancelled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        factory.OnConnectAsync = async (_, ct) =>
        {
            connectEntered.TrySetResult();
            try
            {
                await Task.Delay(Timeout.InfiniteTimeSpan, ct);
            }
            catch (OperationCanceledException)
            {
                connectCancelled.TrySetResult();
                throw;
            }
        };

        var transport = new RedisTransport(null, null, factory)
            .EndPoints("127.0.0.1:6379");
        transport.StartupConnectMode = RedisStartupConnectMode.Background;
        await transport.Start("redis");

        // Wait until background maintenance holds _connectGate inside ConnectAsync.
        await connectEntered.Task.WaitAsync(SafetyTimeout);

        var ep1 = new EndpointDefinition("ep-cleanup-1", "redis", [new MessageContractId("orders.c1", 1)], 4, 1, true);
        var ep2 = new EndpointDefinition("ep-cleanup-2", "redis", [new MessageContractId("orders.c2", 1)], 4, 1, true);
        var c1 = transport.CreateConsumer(ep1, (_, _) => Task.CompletedTask);
        var c2 = transport.CreateConsumer(ep2, (_, _) => Task.CompletedTask);

        // Stop & DisposeAsync must cancel background connect, release _connectGate, and clean up both consumers without throwing.
        await transport.Stop().WaitAsync(SafetyTimeout);
        await connectCancelled.Task.WaitAsync(SafetyTimeout);
        await transport.DisposeAsync().AsTask().WaitAsync(SafetyTimeout);

        // Calling Stop/DisposeAsync again remains safe and idempotent.
        await c1.DisposeAsync().AsTask().WaitAsync(SafetyTimeout);
        await c2.DisposeAsync().AsTask().WaitAsync(SafetyTimeout);
        await transport.DisposeAsync().AsTask().WaitAsync(SafetyTimeout);
    }

    [Fact]
    public async Task P1_2_DeliveryLimitExceeded_DoesNotBlockOtherEndpointHeartbeat_AndStaysOwned()
    {
        var time = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var db = new ProgrammableDatabasePort();
        var factory = new ProgrammablePortFactory(db);

        await using var transport = new RedisTransport(null, time, factory)
            .EndPoints("127.0.0.1:6379");
        transport.MaxDeliveryCount = 2;
        transport.ClaimIdleTime = TimeSpan.FromSeconds(5);
        transport.ClaimInterval = TimeSpan.FromSeconds(1);
        await transport.Start("redis");

        var epBlocked = new EndpointDefinition("ep-blocked", "redis", [new MessageContractId("orders.blocked", 1)], 4, 1, true);
        var epHealthy = new EndpointDefinition("ep-healthy", "redis", [new MessageContractId("orders.healthy", 1)], 4, 1, true);
        await transport.Provisioner.Provision(epBlocked);
        await transport.Provisioner.Provision(epHealthy);

        var blockedStream = RedisValidation.FormatEndpointStreamKey("aster", "ep-blocked");
        var blockedDlq = RedisValidation.FormatDeadLetterStreamKey("aster", "ep-blocked");
        var healthyStream = RedisValidation.FormatEndpointStreamKey("aster", "ep-healthy");

        // Healthy endpoint holds one in-flight item needing heartbeats.
        var healthyStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var healthyHold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        db.EnqueueRead(healthyStream, CreateStreamEntry("500-1", "healthy-msg"));
        var healthyConsumer = (RedisTransportConsumer)transport.CreateConsumer(epHealthy, async (_, ct) =>
        {
            healthyStarted.TrySetResult();
            await healthyHold.Task.WaitAsync(ct);
        });
        await healthyConsumer.Start();
        await healthyStarted.Task.WaitAsync(SafetyTimeout);

        var blockedHandlerCount = 0;
        var blockedConsumer = (RedisTransportConsumer)transport.CreateConsumer(epBlocked, (_, _) =>
        {
            Interlocked.Increment(ref blockedHandlerCount);
            return Task.CompletedTask;
        });
        await blockedConsumer.Start();

        // DLQ XADD always fails with OOM.
        var dlqAddAttempted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        db.OnStreamAdd = (key, _) =>
        {
            if (key.ToString() == blockedDlq)
            {
                dlqAddAttempted.TrySetResult();
                throw ServerException(RedisErrorKind.OutOfMemory, "OOM command not allowed when used memory > 'maxmemory'");
            }

            return Task.FromResult<RedisValue>("999-1");
        };

        // XAUTOCLAIM on blockedStream returns entry exceeding MaxDeliveryCount (3 > 2).
        var limitEntry = CreateStreamEntry("100-1", "limit-msg");
        db.OnStreamAutoClaim = (key, _, _, _, _, _) =>
        {
            if (key.ToString() == blockedStream)
            {
                return Task.FromResult(new RedisAutoClaimBatch("0-0", [limitEntry], []));
            }

            return Task.FromResult(new RedisAutoClaimBatch("0-0", [], []));
        };
        db.OnStreamPendingMessages = (key, _, _, _, _, _) =>
        {
            if (key.ToString() == blockedStream)
            {
                return Task.FromResult(new[] { new RedisPendingMessage("100-1", blockedConsumer.ConsumerName, 0, 3) });
            }

            if (key.ToString() == healthyStream)
            {
                return Task.FromResult(new[] { new RedisPendingMessage("500-1", healthyConsumer.ConsumerName, 0, 1) });
            }

            return Task.FromResult(Array.Empty<RedisPendingMessage>());
        };

        // RunClaimOnceAsync must return immediately without awaiting DLQ backoff.
        await transport.RunClaimOnceAsync().WaitAsync(SafetyTimeout);
        await dlqAddAttempted.Task.WaitAsync(SafetyTimeout);

        // Delivery-limit entry MUST be tracked in owned pending IDs while DLQ retry runs on worker.
        var ownedBlocked = blockedConsumer.SnapshotOwnedIdsByStream();
        Assert.True(ownedBlocked.TryGetValue(blockedStream, out var ownedIds));
        Assert.Contains((RedisValue)"100-1", ownedIds);
        Assert.Equal(0, Volatile.Read(ref blockedHandlerCount));

        // Heartbeat of healthy endpoint STILL fires promptly without being blocked by ep-blocked's DLQ retry!
        var healthyHeartbeated = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var blockedHeartbeated = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        db.OnStreamClaimIdsOnly = (key, _, _, _, ids) =>
        {
            if (key.ToString() == healthyStream && ids.Contains((RedisValue)"500-1"))
            {
                healthyHeartbeated.TrySetResult();
            }

            if (key.ToString() == blockedStream && ids.Contains((RedisValue)"100-1"))
            {
                blockedHeartbeated.TrySetResult();
            }

            return Task.FromResult(ids);
        };

        time.Advance(TimeSpan.FromSeconds(2));
        await healthyHeartbeated.Task.WaitAsync(SafetyTimeout);
        await blockedHeartbeated.Task.WaitAsync(SafetyTimeout);

        // Stop must cancel worker DLQ retry cleanly without hanging.
        healthyHold.TrySetResult();
        await transport.Stop().WaitAsync(SafetyTimeout);
    }

    [Fact]
    public async Task P1_3_TrimNoGroups_ConcurrentGroupCreateAndXAdd_PreservesMessage()
    {
        var db = new ProgrammableDatabasePort();
        var factory = new ProgrammablePortFactory(db);

        await using var transport = new RedisTransport(null, new FakeTimeProvider(DateTimeOffset.UtcNow), factory)
            .EndPoints("127.0.0.1:6379");
        await transport.Start("redis");

        var contract = new MessageContractId("orders.toctou", 1);
        var streamKey = RedisValidation.FormatContractStreamKey("aster", contract);
        var streams = new Dictionary<string, List<(string Id, string MsgId)>>(StringComparer.Ordinal)
        {
            [streamKey] = [("100-0", "old-msg")],
        };
        var groups = new Dictionary<string, HashSet<string>>(StringComparer.Ordinal);

        var envToctou = CreateEnvelope("toctou-0") with { MessageType = contract.Name };
        await transport.Publisher.Publish(envToctou);

        // T0: StreamGroupInfoAsync observes 0 groups, then concurrent peer creates group + XADD before trim runs.
        db.OnStreamGroupInfo = key =>
        {
            var k = key.ToString();
            var snapshot = groups.TryGetValue(k, out var set)
                ? set.Select(g => new RedisStreamGroupMetadata(g, 0, 0, "100-0")).ToArray()
                : [];

            if (k == streamKey && !groups.ContainsKey(k))
            {
                groups[k] = ["late-group"];
                streams[k].Add(("101-0", "fresh-msg"));
            }

            return Task.FromResult(snapshot);
        };

        db.OnStreamTrim = (key, maxLen, _) =>
        {
            var k = key.ToString();
            if (maxLen == 0 && streams.TryGetValue(k, out var list))
            {
                var removed = list.Count;
                list.Clear();
                return Task.FromResult((long)removed);
            }

            return Task.FromResult(0L);
        };

        db.OnScriptEvaluate = (script, keys, _) =>
        {
            if (script.Contains("XINFO", StringComparison.Ordinal) && script.Contains("XTRIM", StringComparison.Ordinal))
            {
                var k = keys[0].ToString();
                if (!streams.TryGetValue(k, out var list))
                {
                    return Task.FromResult(RedisResult.Create(0));
                }

                if (!groups.TryGetValue(k, out var set) || set.Count == 0)
                {
                    var removed = list.Count;
                    list.Clear();
                    return Task.FromResult(RedisResult.Create(removed));
                }

                return Task.FromResult(RedisResult.Create(0));
            }

            return Task.FromResult(RedisResult.Create(0));
        };

        await transport.RunTrimOnceAsync();

        // Atomic Lua check sees 'late-group' and MUST NOT trim 'fresh-msg'.
        Assert.Contains(streams[streamKey], x => x.MsgId == "fresh-msg");
        await transport.Stop();
    }

    [Fact]
    public async Task R10_23_DefaultMaxMessageBytes_CompatibleWithDefaultAsterMessagingBuilder()
    {
        var transport = new RedisTransport();
        Assert.Equal(4_202_496, transport.MaxMessageBytes);
        Assert.Equal(4_194_304, transport.Capabilities.MaxPayloadBytes);

        // Registering RedisTransport with default AddAsterMessaging (4 MiB MaxMessageBodyBytes) MUST start cleanly without overrides.
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<RedisTransport>("redis", t =>
            {
                t.EndPoints("127.0.0.1:6379");
                t.StartupConnectMode = RedisStartupConnectMode.Background;
            });
            m.UseDefaultTransport("redis");
        });

        await using var sp = services.BuildServiceProvider();
        var hosted = sp.GetServices<IHostedService>().ToArray();
        foreach (var h in hosted)
        {
            await h.StartAsync(CancellationToken.None);
        }

        foreach (var h in hosted.Reverse())
        {
            await h.StopAsync(CancellationToken.None);
        }
    }

    [Fact]
    public async Task P2_1_LookupDeliveryCounts_RetriesByIdWhenRangeTruncated_AndMissingUsesHighestKnownNot2()
    {
        var logger = new CapturingLogger<RedisTransport>();
        var db = new ProgrammableDatabasePort();
        var factory = new ProgrammablePortFactory(db);

        await using var transport = new RedisTransport(logger, null, factory)
            .EndPoints("127.0.0.1:6379");
        transport.MaxDeliveryCount = 5;
        await transport.Start("redis");

        var ep = new EndpointDefinition("ep-dc", "redis", [new MessageContractId("orders.dc", 1)], 4, 2, true);
        await transport.Provisioner.Provision(ep);
        var streamKey = RedisValidation.FormatEndpointStreamKey("aster", "ep-dc");

        var delivered = new ConcurrentDictionary<string, int>(StringComparer.Ordinal);
        var dlqWritten = new ConcurrentQueue<(string MsgId, string? Reason)>();
        var firstDelivered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var dlqSignal = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        db.OnStreamAdd = (key, entries) =>
        {
            if (key.ToString().EndsWith(":dlq", StringComparison.Ordinal))
            {
                var idVal = entries.First(x => x.Name == "id").Value.ToString();
                var reasonVal = entries.FirstOrDefault(x => x.Name == AsterHeaders.DeadLetterReason).Value.ToString();
                dlqWritten.Enqueue((idVal, reasonVal));
                dlqSignal.TrySetResult();
            }

            return Task.FromResult<RedisValue>("900-1");
        };

        var consumer = transport.CreateConsumer(ep, (msg, _) =>
        {
            delivered[msg.Envelope.MessageId] = msg.DeliveryCount;
            firstDelivered.TrySetResult();
            return Task.CompletedTask;
        });
        await consumer.Start();

        // Part A: Range XPENDING omits "200-0" due to intervening pending IDs, while min=max="200-0" returns dc=6 (> MaxDeliveryCount=5).
        db.OnStreamAutoClaim = (_, _, _, _, _, _) => Task.FromResult(new RedisAutoClaimBatch(
            "0-0",
            [CreateStreamEntry("100-0", "msg-100"), CreateStreamEntry("200-0", "msg-200")],
            []));

        db.OnStreamPendingMessages = (_, _, _, cName, minId, maxId) =>
        {
            if (minId == "100-0" && maxId == "200-0")
            {
                // Truncated range: missing 200-0!
                return Task.FromResult(new[]
                {
                    new RedisPendingMessage("100-0", cName.ToString(), 0, 3),
                    new RedisPendingMessage("150-0", cName.ToString(), 0, 1),
                });
            }

            if (minId == "200-0" && maxId == "200-0")
            {
                return Task.FromResult(new[]
                {
                    new RedisPendingMessage("200-0", cName.ToString(), 0, 6),
                });
            }

            return Task.FromResult(Array.Empty<RedisPendingMessage>());
        };

        await transport.RunClaimOnceAsync();
        await firstDelivered.Task.WaitAsync(SafetyTimeout);
        await dlqSignal.Task.WaitAsync(SafetyTimeout);

        Assert.Equal(3, delivered["msg-100"]);
        Assert.False(delivered.ContainsKey("msg-200"), "msg-200 with dc=6 (>5) must be dead-lettered, not delivered with fallback 2.");
        Assert.Contains(dlqWritten, x => x.MsgId == "msg-200" && x.Reason == "delivery-limit");

        // Part B: Missing even after per-id retry -> logs Warning and uses highest known (4), NOT 2!
        var partBDelivered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        db.OnStreamAutoClaim = (_, _, _, _, _, _) => Task.FromResult(new RedisAutoClaimBatch(
            "0-0",
            [CreateStreamEntry("300-0", "msg-300"), CreateStreamEntry("400-0", "msg-400")],
            []));
        db.OnStreamPendingMessages = (_, _, _, cName, minId, maxId) =>
        {
            if (minId == "300-0" && maxId == "400-0")
            {
                return Task.FromResult(new[] { new RedisPendingMessage("300-0", cName.ToString(), 0, 4) });
            }

            return Task.FromResult(Array.Empty<RedisPendingMessage>());
        };

        await transport.RunClaimOnceAsync();
        var waitUntil = DateTime.UtcNow + SafetyTimeout;
        while (!delivered.ContainsKey("msg-400") && DateTime.UtcNow < waitUntil)
        {
            await Task.Delay(25);
        }

        Assert.True(delivered.TryGetValue("msg-400", out var dc400));
        Assert.Equal(4, dc400);
        Assert.Contains(logger.Entries, e => e.Level == LogLevel.Warning && e.EventId.Id == 2831);

        // Part C: All counts missing -> logs Warning and treats as exceeding MaxDeliveryCount (dead-letters, NOT fallback 2).
        var partCDlq = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        db.OnStreamAdd = (key, entries) =>
        {
            if (key.ToString().EndsWith(":dlq", StringComparison.Ordinal))
            {
                var idVal = entries.First(x => x.Name == "id").Value.ToString();
                if (idVal == "msg-500")
                {
                    partCDlq.TrySetResult();
                }
            }

            return Task.FromResult<RedisValue>("900-2");
        };
        db.OnStreamAutoClaim = (_, _, _, _, _, _) => Task.FromResult(new RedisAutoClaimBatch(
            "0-0",
            [CreateStreamEntry("500-0", "msg-500")],
            []));
        db.OnStreamPendingMessages = (_, _, _, _, _, _) => Task.FromResult(Array.Empty<RedisPendingMessage>());

        await transport.RunClaimOnceAsync();
        await partCDlq.Task.WaitAsync(SafetyTimeout);
        Assert.False(delivered.ContainsKey("msg-500"));

        await transport.Stop().WaitAsync(SafetyTimeout);
    }

    [Fact]
    public async Task P2_2_Stop_CancelsRejectedDlqRetry_AndRespectsStopCancellationToken()
    {
        var db = new ProgrammableDatabasePort();
        var factory = new ProgrammablePortFactory(db);

        // Subtest A: Malformed entry (MessageRejectedException) when DLQ XADD always fails -> Stop() must not hang.
        await using (var t1 = new RedisTransport(null, null, factory)
            .EndPoints("127.0.0.1:6379"))
        {
            await t1.Start("redis");
            var ep = new EndpointDefinition("ep-reject-stop", "redis", [new MessageContractId("orders.rej", 1)], 4, 1, true);
            await t1.Provisioner.Provision(ep);
            var streamKey = RedisValidation.FormatEndpointStreamKey("aster", "ep-reject-stop");

            var dlqAttempted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            db.OnStreamAdd = (key, _) =>
            {
                if (key.ToString().EndsWith(":dlq", StringComparison.Ordinal))
                {
                    dlqAttempted.TrySetResult();
                    throw ConnectionException("down");
                }

                return Task.FromResult<RedisValue>("1-1");
            };

            // Malformed entry missing required 'id' triggers MessageRejectedException in FromStreamEntry.
            db.EnqueueRead(streamKey, new StreamEntry("100-1", [new NameValueEntry("type", "orders.rej")]));

            var consumer = t1.CreateConsumer(ep, (_, _) => Task.CompletedTask);
            await consumer.Start();
            await dlqAttempted.Task.WaitAsync(SafetyTimeout);

            await t1.Stop().WaitAsync(SafetyTimeout);
        }

        // Subtest B: Uncooperative handler ignoring ct -> Stop(stopCts.Token) must unblock when stopCts cancels.
        var db2 = new ProgrammableDatabasePort();
        var factory2 = new ProgrammablePortFactory(db2);
        var transport2 = new RedisTransport(null, null, factory2)
            .EndPoints("127.0.0.1:6379");
        await transport2.Start("redis");

        var ep2 = new EndpointDefinition("ep-hang-stop", "redis", [new MessageContractId("orders.hang", 1)], 4, 1, true);
        await transport2.Provisioner.Provision(ep2);
        var streamKey2 = RedisValidation.FormatEndpointStreamKey("aster", "ep-hang-stop");

        var handlerEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseHandler = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        db2.EnqueueRead(streamKey2, CreateStreamEntry("100-1", "hang-msg"));

        var consumer2 = transport2.CreateConsumer(ep2, async (_, _) =>
        {
            handlerEntered.TrySetResult();
            await releaseHandler.Task; // Deliberately ignores ct!
        });
        await consumer2.Start();
        await handlerEntered.Task.WaitAsync(SafetyTimeout);

        using var stopCts = new CancellationTokenSource();
        var stopTask = consumer2.Stop(stopCts.Token);
        Assert.False(stopTask.IsCompleted);

        stopCts.Cancel();
        await stopTask.WaitAsync(SafetyTimeout);

        releaseHandler.TrySetResult();
        await transport2.DisposeAsync().AsTask().WaitAsync(SafetyTimeout);
    }

    [Fact]
    public async Task P2_3_PublishBatch_PartialWriteFailure_ReportsPerIndexOnly()
    {
        var db = new ProgrammableDatabasePort();
        var factory = new ProgrammablePortFactory(db);

        await using var transport = new RedisTransport(null, new FakeTimeProvider(DateTimeOffset.UtcNow), factory)
            .EndPoints("127.0.0.1:6379");
        await transport.Start("redis");

        // Index 0 succeeds, index 1 fails with RedisServerException, index 2 succeeds.
        db.OnStreamAddBatchPerIndex = (index, _, _) =>
        {
            if (index == 1)
            {
                return Task.FromException<RedisValue>(
                    ServerException(RedisErrorKind.WrongType, "WRONGTYPE Operation against a key holding the wrong kind of value"));
            }

            return Task.FromResult<RedisValue>($"1000-{index + 1}");
        };

        var batchPublisher = (ITransportBatchPublisher)transport.Publisher;
        var results = await batchPublisher.PublishBatch(
        [
            new TransportBatchItem(CreateEnvelope("m-0"), null),
            new TransportBatchItem(CreateEnvelope("m-1"), null),
            new TransportBatchItem(CreateEnvelope("m-2"), null),
        ]);

        Assert.Equal(3, results.Count);
        Assert.Null(results[0].Error);
        Assert.NotNull(results[0].Result);
        Assert.True(results[0].Result!.Confirmed);
        Assert.True(results[0].Result!.Routed);

        Assert.Null(results[1].Result);
        Assert.IsType<RedisServerException>(results[1].Error);

        Assert.Null(results[2].Error);
        Assert.NotNull(results[2].Result);
        Assert.True(results[2].Result!.Confirmed);
        Assert.True(results[2].Result!.Routed);

        await transport.Stop();
    }

    [Fact]
    public async Task P2_4_Heartbeat_OnlyClaimsIdsInOwnPel_DropsStolenAndCancelsUnstarted()
    {
        var time = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var db = new ProgrammableDatabasePort();
        var factory = new ProgrammablePortFactory(db);

        await using var transport = new RedisTransport(null, time, factory)
            .EndPoints("127.0.0.1:6379");
        transport.ClaimIdleTime = TimeSpan.FromSeconds(5);
        transport.ClaimInterval = TimeSpan.FromSeconds(1);
        await transport.Start("redis");

        var ep = new EndpointDefinition("ep-hb-pel", "redis", [new MessageContractId("orders.hb", 1)], PrefetchCount: 4, ConcurrentMessageLimit: 1, Durable: true);
        await transport.Provisioner.Provision(ep);
        var streamKey = RedisValidation.FormatEndpointStreamKey("aster", "ep-hb-pel");

        var firstEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var sentinelHandled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var handledMessages = new ConcurrentQueue<string>();
        var ackedIds = new ConcurrentQueue<string>();

        db.OnStreamAck = (_, _, id) =>
        {
            ackedIds.Enqueue(id.ToString());
            return Task.FromResult(1L);
        };

        // Preload 100-1 (will run first and hold concurrency=1) and 100-2 (buffered unstarted in prefetch channel).
        db.EnqueueRead(streamKey, CreateStreamEntry("100-1", "msg-1"));
        db.EnqueueRead(streamKey, CreateStreamEntry("100-2", "msg-2"));

        var consumer = (RedisTransportConsumer)transport.CreateConsumer(ep, async (msg, ct) =>
        {
            handledMessages.Enqueue(msg.Envelope.MessageId);
            if (msg.Envelope.MessageId == "msg-1")
            {
                firstEntered.TrySetResult();
                await releaseFirst.Task.WaitAsync(ct);
            }
            else if (msg.Envelope.MessageId == "msg-3")
            {
                sentinelHandled.TrySetResult();
            }
        });
        await consumer.Start();
        await firstEntered.Task.WaitAsync(SafetyTimeout);

        // Wait until PollLoop has queued 100-2 into _ownedPendingIds.
        var waitOwnedDeadline = DateTime.UtcNow + SafetyTimeout;
        while (DateTime.UtcNow < waitOwnedDeadline)
        {
            var snap = consumer.SnapshotOwnedIdsByStream();
            if (snap.TryGetValue(streamKey, out var list) && list.Contains((RedisValue)"100-2"))
            {
                break;
            }

            await Task.Delay(10);
        }

        // Simulate peer consumer stealing 100-2 so only 100-1 remains in consumer's PEL on Redis!
        db.OnStreamPendingMessages = (key, _, _, cName, _, _) =>
        {
            if (key.ToString() == streamKey && cName.ToString() == consumer.ConsumerName)
            {
                return Task.FromResult(new[] { new RedisPendingMessage("100-1", consumer.ConsumerName, 0, 1) });
            }

            return Task.FromResult(Array.Empty<RedisPendingMessage>());
        };

        var claimedBatches = new ConcurrentQueue<string[]>();
        var heartbeatDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        db.OnStreamClaimIdsOnly = (key, _, _, _, ids) =>
        {
            if (key.ToString() == streamKey)
            {
                claimedBatches.Enqueue(ids.Select(x => x.ToString()).ToArray());
                heartbeatDone.TrySetResult();
            }

            return Task.FromResult(ids);
        };

        time.Advance(TimeSpan.FromSeconds(2));
        await heartbeatDone.Task.WaitAsync(SafetyTimeout);

        // XCLAIM 0 MUST only claim 100-1, NOT stolen 100-2!
        var claimedIds = Assert.Single(claimedBatches);
        Assert.Equal(["100-1"], claimedIds);

        // 100-2 MUST be removed from owned pending IDs.
        var ownedAfterHeartbeat = consumer.SnapshotOwnedIdsByStream();
        if (ownedAfterHeartbeat.TryGetValue(streamKey, out var remainingOwned))
        {
            Assert.DoesNotContain((RedisValue)"100-2", remainingOwned);
        }

        // Release msg-1 and enqueue sentinel msg-3 to drain dispatch loop; msg-2 MUST NOT be processed or ACKed!
        db.EnqueueRead(streamKey, CreateStreamEntry("100-3", "msg-3"));
        releaseFirst.TrySetResult();
        var sentinelDeadline = DateTime.UtcNow + SafetyTimeout;
        while (!sentinelHandled.Task.IsCompleted && DateTime.UtcNow < sentinelDeadline)
        {
            time.Advance(TimeSpan.FromMilliseconds(150));
            await Task.Delay(15);
        }

        await sentinelHandled.Task.WaitAsync(SafetyTimeout);
        await Task.Delay(50);

        Assert.DoesNotContain("msg-2", handledMessages);
        Assert.DoesNotContain("100-2", ackedIds);
        Assert.Contains("msg-1", handledMessages);
        Assert.Contains("msg-3", handledMessages);

        await transport.Stop().WaitAsync(SafetyTimeout);
    }

    [Fact]
    public async Task P2_5_AutoClaim_AlreadyOwnedId_Deduplicated()
    {
        var db = new ProgrammableDatabasePort();
        var factory = new ProgrammablePortFactory(db);

        await using var transport = new RedisTransport(null, null, factory)
            .EndPoints("127.0.0.1:6379");
        await transport.Start("redis");

        var ep = new EndpointDefinition("ep-dedup", "redis", [new MessageContractId("orders.dedup", 1)], 4, 1, true);
        await transport.Provisioner.Provision(ep);
        var streamKey = RedisValidation.FormatEndpointStreamKey("aster", "ep-dedup");

        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var sentinelDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var msg1Runs = 0;

        var entry1 = CreateStreamEntry("100-1", "dup-1");
        db.EnqueueRead(streamKey, entry1);

        var consumer = transport.CreateConsumer(ep, async (msg, ct) =>
        {
            if (msg.Envelope.MessageId == "dup-1")
            {
                Interlocked.Increment(ref msg1Runs);
                entered.TrySetResult();
                await release.Task.WaitAsync(ct);
            }
            else if (msg.Envelope.MessageId == "sentinel")
            {
                sentinelDone.TrySetResult();
            }
        });
        await consumer.Start();
        await entered.Task.WaitAsync(SafetyTimeout);

        // XAUTOCLAIM returns 100-1 while consumer STILL owns 100-1.
        db.OnStreamAutoClaim = (key, _, _, _, _, _) =>
        {
            if (key.ToString() == streamKey)
            {
                return Task.FromResult(new RedisAutoClaimBatch("0-0", [entry1], []));
            }

            return Task.FromResult(new RedisAutoClaimBatch("0-0", [], []));
        };
        db.OnStreamPendingMessages = (key, _, _, cName, _, _) =>
        {
            if (key.ToString() == streamKey)
            {
                return Task.FromResult(new[] { new RedisPendingMessage("100-1", cName.ToString(), 0, 2) });
            }

            return Task.FromResult(Array.Empty<RedisPendingMessage>());
        };

        await transport.RunClaimOnceAsync();

        db.OnStreamAutoClaim = null;
        db.EnqueueRead(streamKey, CreateStreamEntry("100-2", "sentinel"));
        release.TrySetResult();
        await sentinelDone.Task.WaitAsync(SafetyTimeout);
        await Task.Delay(50);

        Assert.Equal(1, Volatile.Read(ref msg1Runs));

        await transport.Stop().WaitAsync(SafetyTimeout);
    }

    [Fact]
    public async Task P2_6_ReadGroup_NoGroup_LogsWarning_DegradesHealth_AndRecreatesGroup()
    {
        var logger = new CapturingLogger<RedisTransport>();
        var db = new ProgrammableDatabasePort();
        var factory = new ProgrammablePortFactory(db);

        await using var transport = new RedisTransport(logger, null, factory)
            .EndPoints("127.0.0.1:6379");
        await transport.Start("redis");

        var ep = new EndpointDefinition("ep-nogroup", "redis", [new MessageContractId("orders.nogroup", 1)], 4, 1, true);
        await transport.Provisioner.Provision(ep);
        var streamKey = RedisValidation.FormatEndpointStreamKey("aster", "ep-nogroup");

        var missingGroupSimulated = 1;
        var recreatedEvent = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        TransportHealth? healthDuringRecreate = null;
        var deliveredAfterRecover = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

        db.OnStreamReadGroup = (key, _, _, _, _) =>
        {
            if (key.ToString() == streamKey && Volatile.Read(ref missingGroupSimulated) == 1)
            {
                throw ServerException(RedisErrorKind.Unknown, "NOGROUP No such key 'stream' or consumer group 'ep-nogroup'");
            }

            return null; // Fall back to read queue.
        };

        db.OnStreamCreateConsumerGroup = (key, groupName, _, _) =>
        {
            if (key.ToString() == streamKey && groupName.ToString() == "ep-nogroup"
                && Volatile.Read(ref missingGroupSimulated) == 1)
            {
                healthDuringRecreate = transport.GetHealth();
                Interlocked.Exchange(ref missingGroupSimulated, 0);
                db.EnqueueRead(streamKey, CreateStreamEntry("100-1", "recovered-msg"));
                recreatedEvent.TrySetResult();
            }

            return Task.CompletedTask;
        };

        var consumer = transport.CreateConsumer(ep, (msg, _) =>
        {
            deliveredAfterRecover.TrySetResult(msg.Envelope.MessageId);
            return Task.CompletedTask;
        });
        await consumer.Start();

        await recreatedEvent.Task.WaitAsync(SafetyTimeout);
        var msgId = await deliveredAfterRecover.Task.WaitAsync(SafetyTimeout);
        Assert.Equal("recovered-msg", msgId);

        Assert.NotNull(healthDuringRecreate);
        Assert.Equal(TransportHealthStatus.Degraded, healthDuringRecreate!.Value.Status);
        Assert.Equal("consumer-group-missing", healthDuringRecreate.Value.Description);

        Assert.Contains(logger.Entries, e => e.Level == LogLevel.Warning && e.EventId.Id == 2812);

        // Once StreamReadGroupAsync succeeds again, health recovers to Healthy.
        await WaitUntilAsync(
            () => transport.GetHealth().Status == TransportHealthStatus.Healthy,
            "health recovered to Healthy after StreamReadGroupAsync succeeded");
        Assert.Equal(TransportHealthStatus.Healthy, transport.GetHealth().Status);

        await transport.Stop().WaitAsync(SafetyTimeout);
    }

    [Fact]
    public async Task P2_10_ConsumerGroupMissing_RateLimitsConsecutiveWarnings_AndResetsOnRecovery()
    {
        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2026, 6, 15, 12, 0, 0, TimeSpan.Zero));
        var logger = new CapturingLogger<RedisTransport>();
        var db = new ProgrammableDatabasePort();
        var factory = new ProgrammablePortFactory(db);

        await using var transport = new RedisTransport(logger, fakeTime, factory)
            .EndPoints("127.0.0.1:6379");
        await transport.Start("redis").WaitAsync(SafetyTimeout);

        var ep = new EndpointDefinition(
            "ep-nogroup-throttle",
            "redis",
            [new MessageContractId("orders.nogroup.throttle", 1)],
            4,
            1,
            true);
        await transport.Provisioner.Provision(ep);
        var streamKey = RedisValidation.FormatEndpointStreamKey("aster", ep.Name);

        var mode = 0; // 0 = throw NOGROUP, 1 = healthy empty read
        var noGroupPolls = 0;
        var healthyPollSeen = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        db.OnStreamReadGroup = (key, _, _, _, _) =>
        {
            if (key.ToString() != streamKey)
            {
                return Task.FromResult(Array.Empty<StreamEntry>());
            }

            if (Volatile.Read(ref mode) == 0)
            {
                Interlocked.Increment(ref noGroupPolls);
                throw ServerException(RedisErrorKind.Unknown, "NOGROUP No such key or consumer group");
            }

            healthyPollSeen.TrySetResult();
            return Task.FromResult(Array.Empty<StreamEntry>());
        };

        var consumer = transport.CreateConsumer(ep, (_, _) => Task.CompletedTask);
        await consumer.Start().WaitAsync(SafetyTimeout);

        // Advance FakeTimeProvider in 150ms steps so DelaySafeAsync(100ms) yields >= 3 polls without elapsing the 30s log cooldown.
        var deadline = DateTime.UtcNow.Add(SafetyTimeout);
        while (Volatile.Read(ref noGroupPolls) < 3 && DateTime.UtcNow < deadline)
        {
            fakeTime.Advance(TimeSpan.FromMilliseconds(150));
            await Task.Delay(10);
        }

        Assert.True(Volatile.Read(ref noGroupPolls) >= 3);
        Assert.Equal(1, logger.Entries.Count(e => e.Level == LogLevel.Warning && e.EventId.Id == 2812));

        // Advancing FakeTimeProvider past cooldown permits the next throttled warning.
        fakeTime.Advance(TimeSpan.FromSeconds(35));
        var targetPollsAfterCooldown = Volatile.Read(ref noGroupPolls) + 2;
        while (Volatile.Read(ref noGroupPolls) < targetPollsAfterCooldown && DateTime.UtcNow < deadline)
        {
            fakeTime.Advance(TimeSpan.FromMilliseconds(150));
            await Task.Delay(10);
        }

        Assert.Equal(2, logger.Entries.Count(e => e.Level == LogLevel.Warning && e.EventId.Id == 2812));

        // Recover once (ClearConsumerGroupMissing resets throttle) then fail again immediately -> logs without waiting for cooldown.
        Volatile.Write(ref mode, 1);
        while (!healthyPollSeen.Task.IsCompleted && DateTime.UtcNow < deadline)
        {
            fakeTime.Advance(TimeSpan.FromMilliseconds(150));
            await Task.Delay(10);
        }

        await healthyPollSeen.Task.WaitAsync(SafetyTimeout);
        await WaitUntilAsync(
            () => transport.GetHealth().Status == TransportHealthStatus.Healthy,
            "consumer group missing state cleared after healthy poll");
        Volatile.Write(ref mode, 0);

        var pollsBeforeSecondOutage = Volatile.Read(ref noGroupPolls);
        while (Volatile.Read(ref noGroupPolls) < pollsBeforeSecondOutage + 2 && DateTime.UtcNow < deadline)
        {
            fakeTime.Advance(TimeSpan.FromMilliseconds(150));
            await Task.Delay(10);
        }

        Assert.True(logger.Entries.Count(e => e.Level == LogLevel.Warning && e.EventId.Id == 2812) >= 3);

        await transport.Stop().WaitAsync(SafetyTimeout);
    }

    [Fact]
    public async Task P2_7_PasswordProvider_InvokedOnceAtStart_AndCachedAcrossReconnectAndAdminProbe()
    {
        var passwordCalls = 0;
        const string sentinel = "ASTER-SECRET-SENTINEL";
        var logger = new CapturingLogger<RedisTransport>();
        var time = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var db = new ProgrammableDatabasePort();
        var factory = new ProgrammablePortFactory(db);

        // Fail initial non-admin ConnectAsync once so Background loop must reconnect (attempt #2) + run Admin probe.
        var nonAdminAttempts = 0;
        var reconnected = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var adminProbed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var observedConnects = new ConcurrentQueue<(bool AllowAdmin, string? Password)>();
        factory.OnConnect = options =>
        {
            observedConnects.Enqueue((options.AllowAdmin, options.Password));
            if (!options.AllowAdmin)
            {
                if (Interlocked.Increment(ref nonAdminAttempts) == 1)
                {
                    Assert.Equal(sentinel, options.Password);
                    throw ConnectionException("transient startup outage");
                }

                try
                {
                    Assert.Equal(sentinel, options.Password);
                    reconnected.TrySetResult();
                }
                catch (Exception ex)
                {
                    reconnected.TrySetException(ex);
                    throw;
                }
            }
            else if (Volatile.Read(ref nonAdminAttempts) >= 2)
            {
                try
                {
                    Assert.Equal(sentinel, options.Password);
                    adminProbed.TrySetResult();
                }
                catch (Exception ex)
                {
                    adminProbed.TrySetException(ex);
                    throw;
                }
            }
        };

        await using var transport = new RedisTransport(logger, time, factory)
            .EndPoints("127.0.0.1:6379")
            .ConfigureSecurity(sec =>
            {
                sec.PasswordProvider = () =>
                {
                    Interlocked.Increment(ref passwordCalls);
                    return sentinel;
                };
                sec.AllowPlaintextCredentials = true;
            });
        transport.StartupConnectMode = RedisStartupConnectMode.Background;

        await transport.Start("redis");
        var reconnectDeadline = DateTime.UtcNow + SafetyTimeout;
        while (!reconnected.Task.IsCompleted && DateTime.UtcNow < reconnectDeadline)
        {
            time.Advance(TimeSpan.FromMilliseconds(500));
            await Task.Delay(20);
        }

        await reconnected.Task.WaitAsync(SafetyTimeout);
        await adminProbed.Task.WaitAsync(SafetyTimeout);

        var connects = observedConnects.ToArray();
        Assert.Equal(3, connects.Length);
        Assert.All(connects, c => Assert.Equal(sentinel, c.Password));
        Assert.Contains(connects, c => !c.AllowAdmin);
        Assert.Contains(connects, c => c.AllowAdmin);
        Assert.Equal(1, Volatile.Read(ref passwordCalls));
        Assert.DoesNotContain(logger.Entries, e => e.Message.Contains(sentinel, StringComparison.Ordinal));

        await transport.Stop().WaitAsync(SafetyTimeout);
    }

    [Fact]
    public async Task NIT_1_DeadLetterTrimFailure_DoesNotDuplicateDlqEntry()
    {
        var logger = new CapturingLogger<RedisTransport>();
        var db = new ProgrammableDatabasePort();
        var factory = new ProgrammablePortFactory(db);

        await using var transport = new RedisTransport(logger, null, factory)
            .EndPoints("127.0.0.1:6379");
        transport.DeadLetterMaxLength = 1000;
        await transport.Start("redis");

        var ep = new EndpointDefinition("ep-dlq-trim", "redis", [new MessageContractId("orders.dlqtrim", 1)], 4, 1, true);
        await transport.Provisioner.Provision(ep);
        var streamKey = RedisValidation.FormatEndpointStreamKey("aster", "ep-dlq-trim");
        var dlqKey = RedisValidation.FormatDeadLetterStreamKey("aster", "ep-dlq-trim");

        var dlqAddCalls = 0;
        var acked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        db.OnStreamAdd = (key, _) =>
        {
            if (key.ToString() == dlqKey)
            {
                Interlocked.Increment(ref dlqAddCalls);
            }

            return Task.FromResult<RedisValue>("700-1");
        };
        db.OnStreamTrim = (key, _, _) =>
        {
            if (key.ToString() == dlqKey)
            {
                throw ServerException(RedisErrorKind.Loading, "LOADING Redis is loading the dataset in memory");
            }

            return Task.FromResult(0L);
        };
        db.OnStreamAck = (key, _, id) =>
        {
            if (key.ToString() == streamKey && id == "100-1")
            {
                acked.TrySetResult();
            }

            return Task.FromResult(1L);
        };

        db.EnqueueRead(streamKey, CreateStreamEntry("100-1", "dlq-trim-1"));
        var consumer = transport.CreateConsumer(ep, (_, _) => throw new InvalidOperationException("poison"));
        await consumer.Start();

        await acked.Task.WaitAsync(SafetyTimeout);
        await Task.Delay(50);

        Assert.Equal(1, Volatile.Read(ref dlqAddCalls));
        Assert.Equal(TransportHealthStatus.Healthy, transport.GetHealth().Status);
        Assert.Contains(logger.Entries, e => e.Level == LogLevel.Warning && e.EventId.Id == 2821);

        await transport.Stop().WaitAsync(SafetyTimeout);
    }

    [Fact]
    public async Task NIT_2_Consume_OversizedEntry_RejectedAndDeadLettered()
    {
        var db = new ProgrammableDatabasePort();
        var factory = new ProgrammablePortFactory(db);

        await using var transport = new RedisTransport(null, null, factory)
            .EndPoints("127.0.0.1:6379");
        transport.MaxMessageBytes = 1024;
        await transport.Start("redis");

        var ep = new EndpointDefinition("ep-oversize", "redis", [new MessageContractId("orders.oversize", 1)], 4, 1, true);
        await transport.Provisioner.Provision(ep);
        var streamKey = RedisValidation.FormatEndpointStreamKey("aster", "ep-oversize");
        var dlqKey = RedisValidation.FormatDeadLetterStreamKey("aster", "ep-oversize");

        var handlerRuns = 0;
        var dlqReason = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

        db.OnStreamAdd = (key, entries) =>
        {
            if (key.ToString() == dlqKey)
            {
                var reason = entries.FirstOrDefault(x => x.Name == AsterHeaders.DeadLetterReason).Value.ToString();
                dlqReason.TrySetResult(reason);
            }

            return Task.FromResult<RedisValue>("800-1");
        };

        db.EnqueueRead(streamKey, CreateStreamEntry("100-1", "huge-msg", new byte[2048]));

        var consumer = transport.CreateConsumer(ep, (_, _) =>
        {
            Interlocked.Increment(ref handlerRuns);
            return Task.CompletedTask;
        });
        await consumer.Start();

        var reasonObserved = await dlqReason.Task.WaitAsync(SafetyTimeout);
        Assert.Equal("rejected", reasonObserved);
        Assert.Equal(0, Volatile.Read(ref handlerRuns));

        await transport.Stop().WaitAsync(SafetyTimeout);
    }

    [Fact]
    public async Task GetHealth_AuthFatal_TakesPrecedenceOverPingFailedAndStale()
    {
        var time = new FakeTimeProvider(new DateTimeOffset(2026, 12, 3, 12, 0, 0, TimeSpan.Zero));
        var db = new ProgrammableDatabasePort();
        var factory = new ProgrammablePortFactory(db);

        await using var transport = new RedisTransport(null, time, factory)
            .EndPoints("127.0.0.1:6379");
        transport.HealthInterval = TimeSpan.FromSeconds(10);
        await transport.Start("redis").WaitAsync(SafetyTimeout);

        const BindingFlags PrivateInstance = BindingFlags.Instance | BindingFlags.NonPublic;
        typeof(RedisTransport).GetField("_authFatalError", PrivateInstance)!.SetValue(transport, 1);
        typeof(RedisTransport).GetField("_pingHealthy", PrivateInstance)!.SetValue(transport, 0);
        var staleTicks = time.GetUtcNow().UtcTicks - (transport.HealthInterval.Ticks * 3);
        typeof(RedisTransport).GetField("_lastSuccessfulPingTicks", PrivateInstance)!.SetValue(transport, staleTicks);

        var health = transport.GetHealth();
        Assert.Equal(TransportHealthStatus.Unhealthy, health.Status);
        Assert.Equal("auth-failed", health.Description);

        await transport.Stop().WaitAsync(SafetyTimeout);
    }

    private sealed class ProgrammablePortFactory(ProgrammableDatabasePort mainDb) : IRedisPortFactory
    {
        public Action<ConfigurationOptions>? OnConnect { get; set; }
        public Func<ConfigurationOptions, CancellationToken, Task>? OnConnectAsync { get; set; }

        public async Task<IRedisConnectionPort> ConnectAsync(ConfigurationOptions options, CancellationToken cancellationToken)
        {
            OnConnect?.Invoke(options);
            if (OnConnectAsync is not null)
            {
                await OnConnectAsync(options, cancellationToken).ConfigureAwait(false);
            }

            var db = options.AllowAdmin ? new ProgrammableDatabasePort() : mainDb;
            return new FakeConnectionPort(options.AllowAdmin, db);
        }
    }

    private sealed class FakeConnectionPort(bool isAdmin, ProgrammableDatabasePort db) : IRedisConnectionPort
    {
        public bool IsConnected { get; set; } = true;
        public IRedisDatabasePort GetDatabase(int database) => db;
        public IEnumerable<IRedisServerPort> GetServers() => [new FakeServerPort(this, isAdmin)];
        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class FakeServerPort(FakeConnectionPort owner, bool isAdmin) : IRedisServerPort
    {
        public bool IsConnected => owner.IsConnected;

        public Task<IGrouping<string, KeyValuePair<string, string>>[]> InfoAsync(RedisValue section)
        {
            if (!isAdmin)
            {
                throw new RedisCommandException("Admin operations require AllowAdmin=true.");
            }

            IGrouping<string, KeyValuePair<string, string>>[] result =
            [
                new MemoryGrouping([new KeyValuePair<string, string>("maxmemory_policy", "noeviction")]),
            ];
            return Task.FromResult(result);
        }

        private sealed class MemoryGrouping(IEnumerable<KeyValuePair<string, string>> items)
            : IGrouping<string, KeyValuePair<string, string>>
        {
            public string Key => "Memory";
            public IEnumerator<KeyValuePair<string, string>> GetEnumerator() => items.GetEnumerator();
            System.Collections.IEnumerator System.Collections.IEnumerable.GetEnumerator() => items.GetEnumerator();
        }
    }

    private sealed class ProgrammableDatabasePort : IRedisDatabasePort
    {
        private readonly ConcurrentDictionary<string, ConcurrentQueue<StreamEntry>> _readQueues = new(StringComparer.Ordinal);
        private long _seq;

        public Dictionary<string, List<string>> KnownGroupsByStream { get; } = new(StringComparer.Ordinal);

        public Func<RedisKey, NameValueEntry[], Task<RedisValue>>? OnStreamAdd { get; set; }
        public Func<int, RedisKey, NameValueEntry[], Task<RedisValue>>? OnStreamAddBatchPerIndex { get; set; }
        public Func<RedisKey, RedisValue, RedisValue, bool, Task>? OnStreamCreateConsumerGroup { get; set; }
        public Func<RedisKey, RedisValue, RedisValue, RedisValue, int, Task<StreamEntry[]>?>? OnStreamReadGroup { get; set; }
        public Func<RedisKey, RedisValue, RedisValue, Task<long>>? OnStreamAck { get; set; }
        public Func<RedisKey, RedisValue, RedisValue, long, RedisValue, int, Task<RedisAutoClaimBatch>>? OnStreamAutoClaim { get; set; }
        public Func<RedisKey, RedisValue, RedisValue, long, RedisValue[], Task<RedisValue[]>>? OnStreamClaimIdsOnly { get; set; }
        public Func<RedisKey, RedisValue, int, RedisValue, RedisValue, RedisValue, Task<RedisPendingMessage[]>>? OnStreamPendingMessages { get; set; }
        public Func<RedisKey, long, bool, Task<long>>? OnStreamTrim { get; set; }
        public Func<RedisKey, Task<RedisStreamGroupMetadata[]>>? OnStreamGroupInfo { get; set; }
        public Func<RedisKey, RedisValue, Task<RedisStreamConsumerMetadata[]>>? OnStreamConsumerInfo { get; set; }
        public Func<string, RedisKey[], RedisValue[], Task<RedisResult>>? OnScriptEvaluate { get; set; }

        public void EnqueueRead(string streamKey, StreamEntry entry)
        {
            var queue = _readQueues.GetOrAdd(streamKey, static _ => new ConcurrentQueue<StreamEntry>());
            queue.Enqueue(entry);
        }

        public Task<RedisValue> StreamAddAsync(RedisKey key, NameValueEntry[] entries)
        {
            if (OnStreamAdd is not null)
            {
                return OnStreamAdd(key, entries);
            }

            var id = Interlocked.Increment(ref _seq);
            return Task.FromResult<RedisValue>($"1000-{id}");
        }

        public async Task<IReadOnlyList<RedisBatchWriteResult>> StreamAddBatchAsync(IReadOnlyList<(RedisKey Key, NameValueEntry[] Entries)> items)
        {
            if (OnStreamAddBatchPerIndex is not null)
            {
                var tasks = new Task<RedisValue>[items.Count];
                for (var i = 0; i < items.Count; i++)
                {
                    tasks[i] = OnStreamAddBatchPerIndex(i, items[i].Key, items[i].Entries);
                }

                try
                {
                    await Task.WhenAll(tasks).ConfigureAwait(false);
                }
                catch
                {
                    // Per-task outcomes mapped below, matching StackExchangeRedisDatabasePort.
                }

                var batchResults = new RedisBatchWriteResult[items.Count];
                for (var i = 0; i < tasks.Length; i++)
                {
                    batchResults[i] = tasks[i].IsCompletedSuccessfully
                        ? new RedisBatchWriteResult(tasks[i].Result, null)
                        : new RedisBatchWriteResult(RedisValue.Null, tasks[i].Exception?.InnerException ?? tasks[i].Exception);
                }

                return batchResults;
            }

            var results = new RedisBatchWriteResult[items.Count];
            for (var i = 0; i < items.Count; i++)
            {
                var id = Interlocked.Increment(ref _seq);
                results[i] = new RedisBatchWriteResult($"1000-{id}", null);
            }

            return results;
        }

        public Task StreamCreateConsumerGroupAsync(RedisKey key, RedisValue groupName, RedisValue position, bool createStream) =>
            OnStreamCreateConsumerGroup is not null
                ? OnStreamCreateConsumerGroup(key, groupName, position, createStream)
                : Task.CompletedTask;

        public Task<StreamEntry[]> StreamReadGroupAsync(RedisKey key, RedisValue groupName, RedisValue consumerName, RedisValue position, int count)
        {
            if (OnStreamReadGroup?.Invoke(key, groupName, consumerName, position, count) is { } customTask)
            {
                return customTask;
            }

            if (_readQueues.TryGetValue(key.ToString(), out var queue))
            {
                var list = new List<StreamEntry>();
                while (list.Count < count && queue.TryDequeue(out var entry))
                {
                    list.Add(entry);
                }

                return Task.FromResult(list.ToArray());
            }

            return Task.FromResult(Array.Empty<StreamEntry>());
        }

        public Task<long> StreamAcknowledgeAsync(RedisKey key, RedisValue groupName, RedisValue messageId) =>
            OnStreamAck is not null ? OnStreamAck(key, groupName, messageId) : Task.FromResult(1L);

        public Task<RedisAutoClaimBatch> StreamAutoClaimAsync(RedisKey key, RedisValue groupName, RedisValue consumerName, long minIdleTimeInMs, RedisValue startAtId, int count) =>
            OnStreamAutoClaim is not null
                ? OnStreamAutoClaim(key, groupName, consumerName, minIdleTimeInMs, startAtId, count)
                : Task.FromResult(new RedisAutoClaimBatch("0-0", [], []));

        public Task<RedisValue[]> StreamClaimIdsOnlyAsync(RedisKey key, RedisValue groupName, RedisValue consumerName, long minIdleTimeInMs, RedisValue[] messageIds) =>
            OnStreamClaimIdsOnly is not null
                ? OnStreamClaimIdsOnly(key, groupName, consumerName, minIdleTimeInMs, messageIds)
                : Task.FromResult(messageIds);

        public Task<RedisPendingSummary> StreamPendingAsync(RedisKey key, RedisValue groupName) =>
            Task.FromResult(new RedisPendingSummary(0, RedisValue.Null, RedisValue.Null));

        public Task<RedisPendingMessage[]> StreamPendingMessagesAsync(RedisKey key, RedisValue groupName, int count, RedisValue consumerName, RedisValue minId, RedisValue maxId) =>
            OnStreamPendingMessages is not null
                ? OnStreamPendingMessages(key, groupName, count, consumerName, minId, maxId)
                : Task.FromResult(Array.Empty<RedisPendingMessage>());

        public Task<long> StreamTrimByMinIdAsync(RedisKey key, RedisValue minId, bool useApproximateMaxLength) =>
            Task.FromResult(0L);

        public Task<long> StreamTrimAsync(RedisKey key, long maxLength, bool useApproximateMaxLength) =>
            OnStreamTrim is not null ? OnStreamTrim(key, maxLength, useApproximateMaxLength) : Task.FromResult(0L);

        public Task<RedisStreamMetadata> StreamInfoAsync(RedisKey key) =>
            Task.FromResult(new RedisStreamMetadata(0, "0-0"));

        public Task<RedisStreamGroupMetadata[]> StreamGroupInfoAsync(RedisKey key)
        {
            if (OnStreamGroupInfo is not null)
            {
                return OnStreamGroupInfo(key);
            }

            var keyStr = key.ToString();
            if (KnownGroupsByStream.TryGetValue(keyStr, out var groups))
            {
                return Task.FromResult(groups.Select(g => new RedisStreamGroupMetadata(g, 0, 0, "0-0")).ToArray());
            }

            return Task.FromResult(Array.Empty<RedisStreamGroupMetadata>());
        }

        public Task<RedisStreamConsumerMetadata[]> StreamConsumerInfoAsync(RedisKey key, RedisValue groupName) =>
            OnStreamConsumerInfo is not null
                ? OnStreamConsumerInfo(key, groupName)
                : Task.FromResult(Array.Empty<RedisStreamConsumerMetadata>());

        public Task<StreamEntry[]> StreamRangeAsync(RedisKey key, RedisValue minId, RedisValue maxId, int count) =>
            Task.FromResult(Array.Empty<StreamEntry>());

        public Task<long> StreamDeleteAsync(RedisKey key, RedisValue[] messageIds) =>
            Task.FromResult(0L);

        public Task<RedisResult> ScriptEvaluateAsync(string script, RedisKey[] keys, RedisValue[] values) =>
            OnScriptEvaluate is not null ? OnScriptEvaluate(script, keys, values) : Task.FromResult(RedisResult.Create(0));

        public Task<TimeSpan> PingAsync() =>
            Task.FromResult(TimeSpan.FromMilliseconds(1));
    }
}
