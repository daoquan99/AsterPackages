using System.Collections.Concurrent;
using System.Text;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.Redis;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using StackExchange.Redis;
using Testcontainers.MsSql;
using Testcontainers.Redis;

namespace Aster.Messaging.Transport.Redis.IntegrationTests;

[Collection(RedisTestGroup.Name)]
public sealed class RedisTransportTests(RedisSharedContainerFixture fixture)
{
    private static readonly TimeSpan SafetyTimeout = TimeSpan.FromSeconds(60);

    private static MessageEnvelope CreateEnvelope(
        string messageType,
        int version = 1,
        string? messageId = null,
        string? tenantId = null,
        IReadOnlyDictionary<string, string>? headers = null,
        byte[]? body = null)
    {
        return new MessageEnvelope(
            MessageId: messageId ?? Guid.NewGuid().ToString("N"),
            MessageType: messageType,
            SchemaVersion: version,
            ContentType: "application/octet-stream",
            CreatedAtUtc: DateTimeOffset.UtcNow,
            CorrelationId: "corr-1",
            CausationId: null,
            TraceParent: null,
            TenantId: tenantId,
            PartitionKey: null,
            Headers: headers ?? new Dictionary<string, string>(),
            Body: body ?? Encoding.UTF8.GetBytes("payload"));
    }

    [Fact]
    public async Task Redis_CrashedConsumer_AutoClaimed_DeliveryCountIncremented()
    {
        var prefix = RedisSharedContainerFixture.NewPrefix();
        var contract = new MessageContractId("orders.autoclaim", 1);
        const string epName = "ep-autoclaim";
        var endpoint = new EndpointDefinition(epName, "redis", [contract], 4, 1, true);
        var endpointStream = RedisValidation.FormatEndpointStreamKey(prefix, epName);

        var handlerCrash = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        // 1. Consumer A receives the message and simulates a crash without ACK.
        await using (var t1 = fixture.CreateTransport(prefix))
        {
            t1.ClaimIdleTime = TimeSpan.FromSeconds(5);
            t1.ClaimInterval = TimeSpan.FromSeconds(1);
            await t1.Start("redis");
            await t1.Provisioner.Provision(endpoint);

            var c1 = t1.CreateConsumer(endpoint, (_, _) =>
            {
                handlerCrash.TrySetResult();
                throw new SimulatedCrashException("crashed before ack");
            });

            await c1.Start();
            await t1.Publisher.Send(CreateEnvelope(contract.Name, messageId: "crash-1"), epName);
            await handlerCrash.Task.WaitAsync(SafetyTimeout);
            await Task.Delay(200);
            await c1.Stop();
            await t1.Stop();
        }

        // 2. Advance pending entry idle time beyond ClaimIdleTime using XCLAIM IDLE (R10-15).
        await using (var admin = await fixture.ConnectAdminAsync())
        {
            var db = admin.GetDatabase();
            var pending = await db.StreamPendingMessagesAsync(endpointStream, epName, 10, RedisValue.Null);
            Assert.Single(pending);
            var id = pending[0].MessageId;
            await db.ExecuteAsync("XCLAIM", endpointStream, epName, "dead-consumer", 0, id, "IDLE", 10_000);
        }

        // 3. Consumer B auto-claims and processes with incremented DeliveryCount >= 2.
        var autoClaimedIds = new ConcurrentQueue<string>();
        var delivered = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var hooks = new RedisTestHooks
        {
            OnAutoClaim = id => autoClaimedIds.Enqueue(id),
        };

        await using var t2 = fixture.CreateTransport(prefix, hooks: hooks);
        t2.ClaimIdleTime = TimeSpan.FromSeconds(5);
        t2.ClaimInterval = TimeSpan.FromSeconds(1);
        await t2.Start("redis");
        await t2.Provisioner.Provision(endpoint);

        var c2 = t2.CreateConsumer(endpoint, (msg, _) =>
        {
            delivered.TrySetResult(msg.DeliveryCount);
            return Task.CompletedTask;
        });

        await c2.Start();
        await t2.RunClaimOnceAsync();
        var deliveryCount = await delivered.Task.WaitAsync(SafetyTimeout);

        Assert.True(deliveryCount >= 2, $"Expected DeliveryCount >= 2 after auto-claim, got {deliveryCount}.");
        Assert.NotEmpty(autoClaimedIds);

        await Task.Delay(200);
        await using (var admin = await fixture.ConnectAdminAsync())
        {
            var pendingAfter = await admin.GetDatabase().StreamPendingAsync(endpointStream, epName);
            Assert.Equal(0, pendingAfter.PendingMessageCount);
        }

        await c2.Stop();
        await t2.Stop();
    }

    [Fact]
    public async Task Redis_LongHandler_HeartbeatPreventsSteal()
    {
        var prefix = RedisSharedContainerFixture.NewPrefix();
        var contract = new MessageContractId("orders.heartbeat", 1);
        const string epName = "ep-heartbeat";
        var endpoint = new EndpointDefinition(epName, "redis", [contract], 4, 1, true);

        var heartbeatsA = new ConcurrentQueue<string>();
        var startedA = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseA = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var completedA = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var countA = 0;
        var countB = 0;

        await using var tA = fixture.CreateTransport(prefix, hooks: new RedisTestHooks
        {
            OnHeartbeat = s => heartbeatsA.Enqueue(s),
        });
        tA.ClaimIdleTime = TimeSpan.FromSeconds(5);
        tA.ClaimInterval = TimeSpan.FromSeconds(1);

        await using var tB = fixture.CreateTransport(prefix);
        tB.ClaimIdleTime = TimeSpan.FromSeconds(5);
        tB.ClaimInterval = TimeSpan.FromSeconds(1);

        await tA.Start("redis");
        await tB.Start("redis");
        await tA.Provisioner.Provision(endpoint);
        await tB.Provisioner.Provision(endpoint);

        var cA = tA.CreateConsumer(endpoint, async (_, ct) =>
        {
            Interlocked.Increment(ref countA);
            startedA.TrySetResult();
            await releaseA.Task.WaitAsync(ct);
            completedA.TrySetResult();
        });
        var cB = tB.CreateConsumer(endpoint, (_, _) =>
        {
            Interlocked.Increment(ref countB);
            return Task.CompletedTask;
        });

        await cA.Start();
        await tA.Publisher.Send(CreateEnvelope(contract.Name, messageId: "hb-1"), epName);
        await startedA.Task.WaitAsync(SafetyTimeout);
        await cB.Start();

        // Hold handler beyond ClaimIdleTime (5s) while Heartbeat (every 5s/3 ≈ 1.66s) keeps PEL idle < 5s.
        await Task.Delay(TimeSpan.FromSeconds(6));
        await tB.RunClaimOnceAsync();
        await Task.Delay(300);

        Assert.Equal(0, Volatile.Read(ref countB));
        Assert.True(heartbeatsA.Count >= 2, $"Expected >= 2 heartbeat cycles during 6s handler, observed {heartbeatsA.Count}.");

        releaseA.TrySetResult();
        await completedA.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(1, Volatile.Read(ref countA));
        Assert.Equal(0, Volatile.Read(ref countB));

        await cA.Stop();
        await cB.Stop();
        await tA.Stop();
        await tB.Stop();
    }

    [Fact]
    public async Task Redis_PrefetchedNotStarted_NotStolen()
    {
        var prefix = RedisSharedContainerFixture.NewPrefix();
        var contract = new MessageContractId("orders.prefetch-hb", 1);
        const string epName = "ep-prefetch-hb";
        var endpoint = new EndpointDefinition(epName, "redis", [contract], PrefetchCount: 4, ConcurrentMessageLimit: 1, Durable: true);

        var firstStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var processedByA = new ConcurrentQueue<string>();
        var allDoneByA = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var countB = 0;

        await using var tA = fixture.CreateTransport(prefix);
        tA.ClaimIdleTime = TimeSpan.FromSeconds(5);
        tA.ClaimInterval = TimeSpan.FromSeconds(1);

        await using var tB = fixture.CreateTransport(prefix);
        tB.ClaimIdleTime = TimeSpan.FromSeconds(5);
        tB.ClaimInterval = TimeSpan.FromSeconds(1);

        await tA.Start("redis");
        await tB.Start("redis");
        await tA.Provisioner.Provision(endpoint);
        await tB.Provisioner.Provision(endpoint);

        // Preload 3 messages before Consumer A starts so XREADGROUP fetches them into prefetch buffer together.
        await tA.Publisher.Send(CreateEnvelope(contract.Name, messageId: "pf-1"), epName);
        await tA.Publisher.Send(CreateEnvelope(contract.Name, messageId: "pf-2"), epName);
        await tA.Publisher.Send(CreateEnvelope(contract.Name, messageId: "pf-3"), epName);

        var cA = tA.CreateConsumer(endpoint, async (msg, ct) =>
        {
            if (msg.Envelope.MessageId == "pf-1")
            {
                firstStarted.TrySetResult();
                await releaseFirst.Task.WaitAsync(ct);
            }

            processedByA.Enqueue(msg.Envelope.MessageId);
            if (processedByA.Count >= 3)
            {
                allDoneByA.TrySetResult();
            }
        });
        var cB = tB.CreateConsumer(endpoint, (_, _) =>
        {
            Interlocked.Increment(ref countB);
            return Task.CompletedTask;
        });

        await cA.Start();
        await firstStarted.Task.WaitAsync(SafetyTimeout);
        await cB.Start();

        // While pf-1 blocks concurrency slot (1) for > ClaimIdleTime (5s), pf-2 & pf-3 wait in prefetch buffer.
        // Heartbeat must refresh all owned IDs (pf-1, pf-2, pf-3) so B steals none of them.
        await Task.Delay(TimeSpan.FromSeconds(6));
        await tB.RunClaimOnceAsync();
        await Task.Delay(300);

        Assert.Equal(0, Volatile.Read(ref countB));

        releaseFirst.TrySetResult();
        await allDoneByA.Task.WaitAsync(SafetyTimeout);

        Assert.Equal(["pf-1", "pf-2", "pf-3"], processedByA.ToArray());
        Assert.Equal(0, Volatile.Read(ref countB));

        await cA.Stop();
        await cB.Stop();
        await tA.Stop();
        await tB.Stop();
    }

    [Fact]
    public async Task Redis_DelConsumer_AtomicWithPendingCheck()
    {
        var prefix = RedisSharedContainerFixture.NewPrefix();
        var contract = new MessageContractId("orders.delconsumer", 1);
        const string epName = "ep-delconsumer";
        var endpoint = new EndpointDefinition(epName, "redis", [contract], 4, 1, true);
        var streamKey = RedisValidation.FormatEndpointStreamKey(prefix, epName);

        await using var transport = fixture.CreateTransport(prefix);
        await transport.Start("redis");
        await transport.Provisioner.Provision(endpoint);

        await using var admin = await fixture.ConnectAdminAsync();
        var db = admin.GetDatabase();

        await transport.Publisher.Send(CreateEnvelope(contract.Name, messageId: "dc-1"), epName);
        await transport.Publisher.Send(CreateEnvelope(contract.Name, messageId: "dc-2"), epName);

        // "busy-consumer" reads 1 pending message without ACK; "empty-consumer" reads & ACKs its message.
        var busyRead = await db.StreamReadGroupAsync(streamKey, epName, "busy-consumer", ">", count: 1);
        Assert.Single(busyRead);
        var emptyRead = await db.StreamReadGroupAsync(streamKey, epName, "empty-consumer", ">", count: 1);
        Assert.Single(emptyRead);
        await db.StreamAcknowledgeAsync(streamKey, epName, emptyRead[0].Id);

        // Direct Lua execution against consumer WITH pending entry MUST refuse deletion (0) and keep consumer;
        // if Lua omitted XPENDING, this assertion fails even without C# filtering.
        var busyLuaResult = await db.ScriptEvaluateAsync(
            RedisStreamMath.DelConsumerLuaScript,
            [(RedisKey)streamKey],
            [epName, "busy-consumer"]);
        Assert.Equal(0L, (long)busyLuaResult);
        var consumersBeforeCleanup = await db.StreamConsumerInfoAsync(streamKey, epName);
        Assert.Contains(consumersBeforeCleanup, c => c.Name == "busy-consumer" && c.PendingMessageCount == 1);

        // Execute consumer cleanup via transport trim seam with minIdle override (production default is 1 hour).
        var deleted = await transport.RunConsumerCleanupOnceAsync(TimeSpan.Zero);
        Assert.Equal(1, deleted);

        var consumers = await db.StreamConsumerInfoAsync(streamKey, epName);
        Assert.Single(consumers);
        Assert.Equal("busy-consumer", consumers[0].Name);
        Assert.Equal(1, consumers[0].PendingMessageCount);

        await transport.Stop();
    }

    [Fact]
    public async Task Redis_EvictionPolicy_NotNoEviction_Warns()
    {
        var loggerProvider = new CapturingLoggerProvider();
        var logger = loggerProvider.For<RedisTransport>();

        await using var container = new RedisBuilder(RedisSharedContainerFixture.RedisImage).Build();
        using var cts = new CancellationTokenSource(SafetyTimeout);
        await container.StartAsync(cts.Token);

        var endpoint = $"{container.Hostname}:{container.GetMappedPublicPort(6379)}";
        await RedisSharedContainerFixture.WaitForRedisReadyAsync(endpoint, password: null, cts.Token);

        await using (var admin = await RedisSharedContainerFixture.ConnectAdminAsync(endpoint))
        {
            await admin.GetDatabase().ExecuteAsync("CONFIG", "SET", "maxmemory-policy", "allkeys-lru");
        }

        await using var transport = new RedisTransport(logger)
            .EndPoints(endpoint);
        transport.KeyPrefix = RedisSharedContainerFixture.NewPrefix();

        await transport.Start("redis", cts.Token);

        var health = transport.GetHealth();
        Assert.Equal(TransportHealthStatus.Degraded, health.Status);
        Assert.Contains("eviction-policy-unsafe", health.Description, StringComparison.Ordinal);

        Assert.Contains(
            loggerProvider.Entries,
            e => e.Level == LogLevel.Warning && e.EventId.Id == 2802);

        await transport.Stop(cts.Token);
    }

    [Fact]
    public async Task Redis_MaxDeliveryCount_DeadLetteredDeliveryLimit()
    {
        var prefix = RedisSharedContainerFixture.NewPrefix();
        var contract = new MessageContractId("orders.maxdel", 1);
        const string epName = "ep-maxdel";
        var endpoint = new EndpointDefinition(epName, "redis", [contract], 4, 1, true);
        var streamKey = RedisValidation.FormatEndpointStreamKey(prefix, epName);

        var crash = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using (var t1 = fixture.CreateTransport(prefix))
        {
            t1.MaxDeliveryCount = 3;
            t1.ClaimIdleTime = TimeSpan.FromSeconds(5);
            t1.ClaimInterval = TimeSpan.FromSeconds(1);
            await t1.Start("redis");
            await t1.Provisioner.Provision(endpoint);

            var c1 = t1.CreateConsumer(endpoint, (_, _) =>
            {
                crash.TrySetResult();
                throw new SimulatedCrashException("abandon");
            });

            await c1.Start();
            await t1.Publisher.Send(CreateEnvelope(contract.Name, messageId: "maxdel-1"), epName);
            await crash.Task.WaitAsync(SafetyTimeout);
            await Task.Delay(200);
            await c1.Stop();
            await t1.Stop();
        }

        // Fast-forward PEL delivery count to MaxDeliveryCount (3) & idle > ClaimIdleTime so next XAUTOCLAIM hits 4 (> 3).
        await using (var admin = await fixture.ConnectAdminAsync())
        {
            var db = admin.GetDatabase();
            var pending = await db.StreamPendingMessagesAsync(streamKey, epName, 10, RedisValue.Null);
            Assert.Single(pending);
            await db.ExecuteAsync(
                "XCLAIM",
                streamKey,
                epName,
                "dead-consumer",
                0,
                pending[0].MessageId,
                "IDLE",
                10_000,
                "RETRYCOUNT",
                3);
        }

        var handlerInvokedOnT2 = 0;
        await using var t2 = fixture.CreateTransport(prefix);
        t2.MaxDeliveryCount = 3;
        t2.ClaimIdleTime = TimeSpan.FromSeconds(5);
        t2.ClaimInterval = TimeSpan.FromSeconds(1);
        await t2.Start("redis");
        await t2.Provisioner.Provision(endpoint);

        var c2 = t2.CreateConsumer(endpoint, (_, _) =>
        {
            Interlocked.Increment(ref handlerInvokedOnT2);
            return Task.CompletedTask;
        });

        await c2.Start();
        await t2.RunClaimOnceAsync();
        await Task.Delay(300);

        Assert.Equal(0, Volatile.Read(ref handlerInvokedOnT2));

        var dlq = await t2.Inspect(epName, 10);
        var entry = Assert.Single(dlq);
        Assert.Equal("maxdel-1", entry.MessageId);
        Assert.Equal("delivery-limit", entry.Reason);
        Assert.Null(entry.ExceptionType);

        await c2.Stop();
        await t2.Stop();
    }

    [Fact]
    public async Task Redis_DeadLetter_AddThenAck_CrashBetween_DuplicateInDlqNotLoss()
    {
        var prefix = RedisSharedContainerFixture.NewPrefix();
        var contract = new MessageContractId("orders.dlqcrash", 1);
        const string epName = "ep-dlqcrash";
        var endpoint = new EndpointDefinition(epName, "redis", [contract], 4, 1, true);
        var streamKey = RedisValidation.FormatEndpointStreamKey(prefix, epName);

        var dlqAddAttempted = false;
        var crashedBetween = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        await using (var t1 = fixture.CreateTransport(prefix, hooks: new RedisTestHooks
        {
            BeforeDeadLetterAdd = () =>
            {
                dlqAddAttempted = true;
                return Task.CompletedTask;
            },
            BeforeAck = id =>
            {
                if (dlqAddAttempted && id == "dlq-crash-1")
                {
                    crashedBetween.TrySetResult();
                    throw new SimulatedCrashException("crash after XADD :dlq before XACK");
                }

                return Task.CompletedTask;
            },
        }))
        {
            t1.ClaimIdleTime = TimeSpan.FromSeconds(5);
            t1.ClaimInterval = TimeSpan.FromSeconds(1);
            await t1.Start("redis");
            await t1.Provisioner.Provision(endpoint);

            var c1 = t1.CreateConsumer(endpoint, (_, _) => throw new InvalidOperationException("poison"));
            await c1.Start();
            await t1.Publisher.Send(CreateEnvelope(contract.Name, messageId: "dlq-crash-1"), epName);
            await crashedBetween.Task.WaitAsync(SafetyTimeout);
            await Task.Delay(200);
            await c1.Stop();
            await t1.Stop();
        }

        // Verify DLQ already holds first copy while original stream still has pending entry.
        await using (var admin = await fixture.ConnectAdminAsync())
        {
            var db = admin.GetDatabase();
            var dlqInfo = await db.StreamInfoAsync(RedisValidation.FormatDeadLetterStreamKey(prefix, epName));
            Assert.Equal(1, dlqInfo.Length);

            var pending = await db.StreamPendingMessagesAsync(streamKey, epName, 10, RedisValue.Null);
            Assert.Single(pending);
            await db.ExecuteAsync("XCLAIM", streamKey, epName, "dead-consumer", 0, pending[0].MessageId, "IDLE", 10_000);
        }

        // Recovery consumer claims, dead-letters cleanly, and ACKs -> duplicate in DLQ (2 entries), zero loss, empty PEL.
        await using var t2 = fixture.CreateTransport(prefix);
        t2.ClaimIdleTime = TimeSpan.FromSeconds(5);
        t2.ClaimInterval = TimeSpan.FromSeconds(1);
        await t2.Start("redis");
        await t2.Provisioner.Provision(endpoint);

        var secondFault = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var c2 = t2.CreateConsumer(endpoint, (_, _) =>
        {
            secondFault.TrySetResult();
            throw new InvalidOperationException("poison");
        });
        await c2.Start();
        await t2.RunClaimOnceAsync();
        await secondFault.Task.WaitAsync(SafetyTimeout);

        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(10);
        IReadOnlyList<DeadLetterMessageInfo> dlq = [];
        while (DateTime.UtcNow < deadline)
        {
            dlq = await t2.Inspect(epName, 10);
            if (dlq.Count >= 2)
            {
                break;
            }

            await Task.Delay(100);
        }

        Assert.Equal(2, dlq.Count);
        Assert.All(dlq, item => Assert.Equal("dlq-crash-1", item.MessageId));

        await using (var admin = await fixture.ConnectAdminAsync())
        {
            var pendingAfter = await admin.GetDatabase().StreamPendingAsync(streamKey, epName);
            Assert.Equal(0, pendingAfter.PendingMessageCount);
        }

        await c2.Stop();
        await t2.Stop();
    }

    [Fact]
    public async Task Redis_Trim_NeverRemovesPendingOrUnread()
    {
        var prefix = RedisSharedContainerFixture.NewPrefix();
        var contract = new MessageContractId("orders.trim-safe", 1);
        var streamKey = RedisValidation.FormatContractStreamKey(prefix, contract);

        await using var transport = fixture.CreateTransport(prefix);
        await transport.Start("redis");

        var epFast = new EndpointDefinition("ep-fast", "redis", [contract], 4, 1, true);
        var epSlow = new EndpointDefinition("ep-slow", "redis", [contract], 4, 1, true);
        await transport.Provisioner.Provision(epFast);
        await transport.Provisioner.Provision(epSlow);

        // Publish enough messages to span multiple Redis Stream radix-tree listpack nodes (> 100 entries)
        // so XTRIM MINID ~ drops completed leading nodes while preserving all pending & unread tail entries.
        const int total = 250;
        var batch = Enumerable.Range(1, total)
            .Select(i => new TransportBatchItem(CreateEnvelope(contract.Name, messageId: $"m{i}"), null))
            .ToArray();
        var results = await ((ITransportBatchPublisher)transport.Publisher).PublishBatch(batch);
        Assert.Equal(total, results.Count);

        await using var admin = await fixture.ConnectAdminAsync();
        var db = admin.GetDatabase();

        // Fast consumer reads and ACKs all 250 messages.
        var fastEntries = await db.StreamReadGroupAsync(streamKey, "ep-fast", "fast-1", ">", count: total);
        Assert.Equal(total, fastEntries.Length);
        foreach (var e in fastEntries)
        {
            await db.StreamAcknowledgeAsync(streamKey, "ep-fast", e.Id);
        }

        // Slow consumer reads only m1 (leaves pending) and hasn't read m2..m250.
        var slowFirst = await db.StreamReadGroupAsync(streamKey, "ep-slow", "slow-1", ">", count: 1);
        Assert.Single(slowFirst);

        await transport.RunTrimOnceAsync();

        var info1 = await db.StreamInfoAsync(streamKey);
        Assert.Equal(total, info1.Length);

        // Slow consumer ACKs m1, reads & ACKs m2..m150, then leaves m151 pending and m152..m250 unread.
        await db.StreamAcknowledgeAsync(streamKey, "ep-slow", slowFirst[0].Id);
        var slowMid = await db.StreamReadGroupAsync(streamKey, "ep-slow", "slow-1", ">", count: 149);
        Assert.Equal(149, slowMid.Length);
        foreach (var e in slowMid)
        {
            await db.StreamAcknowledgeAsync(streamKey, "ep-slow", e.Id);
        }

        var slowPending151 = await db.StreamReadGroupAsync(streamKey, "ep-slow", "slow-1", ">", count: 1);
        Assert.Single(slowPending151);

        await transport.RunTrimOnceAsync();

        var remaining = await db.StreamRangeAsync(streamKey, "-", "+", count: total);
        Assert.True(remaining.Length < total, $"Expected leading macro-node entries to be trimmed (< {total}), got {remaining.Length}.");

        var remainingIds = remaining.Select(x => x.Values.First(v => v.Name == "id").Value.ToString()).ToHashSet(StringComparer.Ordinal);
        // Pending m151 and unread tail m152..m250 MUST all survive trim.
        for (var i = 151; i <= total; i++)
        {
            Assert.Contains($"m{i}", remainingIds);
        }

        await transport.Stop();
    }

    [Fact]
    public async Task Redis_Trim_NoGroups_StreamEmptied()
    {
        var prefix = RedisSharedContainerFixture.NewPrefix();
        var contract = new MessageContractId("orders.orphan", 1);
        var streamKey = RedisValidation.FormatContractStreamKey(prefix, contract);

        var trimCounts = new ConcurrentQueue<int>();
        await using var transport = fixture.CreateTransport(prefix, hooks: new RedisTestHooks
        {
            OnTrim = count => trimCounts.Enqueue(count),
        });
        await transport.Start("redis");

        var r1 = await transport.Publisher.Publish(CreateEnvelope(contract.Name, messageId: "o1"));
        var r2 = await transport.Publisher.Publish(CreateEnvelope(contract.Name, messageId: "o2"));
        Assert.True(r1.Confirmed);
        Assert.True(r1.Routed);
        Assert.True(r2.Confirmed);

        await transport.RunTrimOnceAsync();

        await using var admin = await fixture.ConnectAdminAsync();
        var info = await admin.GetDatabase().StreamInfoAsync(streamKey);
        Assert.Equal(0, info.Length);
        Assert.Contains(2, trimCounts);

        await transport.Stop();
    }

    [Fact]
    public async Task Redis_TrimIfNoGroupsLua_PreservesMessagesWhenGroupExists()
    {
        var prefix = RedisSharedContainerFixture.NewPrefix();
        var contract = new MessageContractId("orders.trim-lua", 1);
        var streamKey = RedisValidation.FormatContractStreamKey(prefix, contract);
        const string groupName = "lua-ep";

        await using var transport = fixture.CreateTransport(prefix);
        await transport.Start("redis");

        await using var admin = await fixture.ConnectAdminAsync();
        var db = admin.GetDatabase();

        // Missing stream key returns 0 cleanly without ERR no such key.
        var missingResult = await db.ScriptEvaluateAsync(
            RedisStreamMath.TrimIfNoGroupsLuaScript,
            [(RedisKey)streamKey],
            []);
        Assert.Equal(0L, (long)missingResult);

        // Stream WITH a group must return 0 and preserve messages.
        await db.StreamCreateConsumerGroupAsync(streamKey, groupName, StreamPosition.NewMessages, createStream: true);
        await transport.Publisher.Publish(CreateEnvelope(contract.Name, messageId: "lua-keep"));

        var withGroupResult = await db.ScriptEvaluateAsync(
            RedisStreamMath.TrimIfNoGroupsLuaScript,
            [(RedisKey)streamKey],
            []);
        Assert.Equal(0L, (long)withGroupResult);
        Assert.Equal(1, (await db.StreamInfoAsync(streamKey)).Length);

        // After destroying the only group, Lua trim empties the stream cleanly.
        await db.StreamDeleteConsumerGroupAsync(streamKey, groupName);
        await transport.RunTrimOnceAsync();
        Assert.Equal(0, (await db.StreamInfoAsync(streamKey)).Length);

        await transport.Stop();
    }

    [Fact]
    public async Task Redis_ReadGroup_NoGroup_RecreatesGroupAndRecovers()
    {
        var prefix = RedisSharedContainerFixture.NewPrefix();
        var contract = new MessageContractId("orders.nogroup-it", 1);
        const string epName = "ep-nogroup-it";
        var endpoint = new EndpointDefinition(epName, "redis", [contract], 4, 1, true);
        var endpointStream = RedisValidation.FormatEndpointStreamKey(prefix, epName);

        var loggerProvider = new CapturingLoggerProvider();
        await using var transport = fixture.CreateTransport(prefix, loggerProvider.For<RedisTransport>());
        await transport.Start("redis");
        await transport.Provisioner.Provision(endpoint);

        var firstDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var consumer = transport.CreateConsumer(endpoint, (msg, _) =>
        {
            if (msg.Envelope.MessageId == "ng-1")
            {
                firstDone.TrySetResult();
            }
            else if (msg.Envelope.MessageId == "ng-2")
            {
                secondDone.TrySetResult();
            }

            return Task.CompletedTask;
        });
        await consumer.Start();

        await transport.Publisher.Send(CreateEnvelope(contract.Name, messageId: "ng-1"), epName);
        await firstDone.Task.WaitAsync(SafetyTimeout);

        // Destroy the consumer group on Redis while consumer is actively polling.
        await using (var admin = await fixture.ConnectAdminAsync())
        {
            var destroyed = await admin.GetDatabase().StreamDeleteConsumerGroupAsync(endpointStream, epName);
            Assert.True(destroyed);
        }

        // Wait until Warning 2812 is logged and group is recreated on Redis.
        var deadline = DateTime.UtcNow + SafetyTimeout;
        var recreated = false;
        while (DateTime.UtcNow < deadline)
        {
            var hasWarn = loggerProvider.Entries.Any(e => e.Level == LogLevel.Warning && e.EventId.Id == 2812);
            if (hasWarn)
            {
                await using var admin = await fixture.ConnectAdminAsync();
                try
                {
                    var groups = await admin.GetDatabase().StreamGroupInfoAsync(endpointStream);
                    if (groups.Any(g => g.Name == epName))
                    {
                        recreated = true;
                        break;
                    }
                }
                catch
                {
                    // Stream/group not yet recreated.
                }
            }

            await Task.Delay(50);
        }

        Assert.True(recreated, "Expected Warning 2812 and automatic consumer group recreation after NOGROUP.");

        await transport.Publisher.Send(CreateEnvelope(contract.Name, messageId: "ng-2"), epName);
        await secondDone.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(TransportHealthStatus.Healthy, transport.GetHealth().Status);

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task Redis_Send_UnknownEndpoint_RoutedFalse_NegativeCache1s()
    {
        var prefix = RedisSharedContainerFixture.NewPrefix();
        var contract = new MessageContractId("orders.negcache", 1);
        const string lateEp = "ep-late";

        await using var sender = fixture.CreateTransport(prefix);
        await sender.Start("redis");

        var r1 = await sender.Publisher.Send(CreateEnvelope(contract.Name, messageId: "nc-1"), lateEp);
        Assert.True(r1.Confirmed);
        Assert.False(r1.Routed);

        // Another transport provisions the endpoint externally; sender's negative cache (1s) hides it briefly.
        await using var provisioner = fixture.CreateTransport(prefix);
        await provisioner.Start("redis");
        await provisioner.Provisioner.Provision(new EndpointDefinition(lateEp, "redis", [contract], 4, 1, true));
        var rCached = await sender.Publisher.Send(CreateEnvelope(contract.Name, messageId: "nc-2"), lateEp);
        Assert.True(rCached.Confirmed);
        Assert.False(rCached.Routed);

        // Wait past negative cache TTL (1s) -> now routed == true.
        await Task.Delay(TimeSpan.FromMilliseconds(1200));
        var rRouted = await sender.Publisher.Send(CreateEnvelope(contract.Name, messageId: "nc-3"), lateEp);
        Assert.True(rRouted.Confirmed);
        Assert.True(rRouted.Routed);

        await provisioner.Stop();
        await sender.Stop();
    }

    [Fact]
    public async Task Redis_DlqAdmin_Inspect_NoBody()
    {
        var prefix = RedisSharedContainerFixture.NewPrefix();
        var contract = new MessageContractId("orders.dlq-inspect", 1);
        const string epName = "ep-dlq-inspect";
        var endpoint = new EndpointDefinition(epName, "redis", [contract], 4, 1, true);

        await using var transport = fixture.CreateTransport(prefix);
        await transport.Start("redis");
        await transport.Provisioner.Provision(endpoint);

        var deadLettered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var consumer = transport.CreateConsumer(endpoint, (_, _) => throw new InvalidOperationException("bad message"));
        await consumer.Start();

        await transport.Publisher.Send(
            CreateEnvelope(contract.Name, messageId: "ins-1", body: "ASTER-SECRET-SENTINEL"u8.ToArray()),
            epName);

        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(15);
        IReadOnlyList<DeadLetterMessageInfo> dlq = [];
        while (DateTime.UtcNow < deadline)
        {
            dlq = await transport.Inspect(epName, 10);
            if (dlq.Count == 1)
            {
                deadLettered.TrySetResult();
                break;
            }

            await Task.Delay(100);
        }

        await deadLettered.Task.WaitAsync(SafetyTimeout);
        var item = Assert.Single(dlq);
        Assert.Equal("ins-1", item.MessageId);
        Assert.Equal(contract.Name, item.MessageType);
        Assert.Equal(1, item.SchemaVersion);
        Assert.Equal("consumer-faulted", item.Reason);
        Assert.Equal(typeof(InvalidOperationException).FullName, item.ExceptionType);
        Assert.Equal("corr-1", item.CorrelationId);
        Assert.DoesNotContain("ASTER-SECRET-SENTINEL", item.ToString(), StringComparison.Ordinal);

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task Redis_DlqAdmin_Requeue_Delivered()
    {
        var prefix = RedisSharedContainerFixture.NewPrefix();
        var contract = new MessageContractId("orders.dlq-requeue", 1);
        const string epName = "ep-dlq-requeue";
        var endpoint = new EndpointDefinition(epName, "redis", [contract], 4, 1, true);

        await using var transport = fixture.CreateTransport(prefix);
        await transport.Start("redis");
        await transport.Provisioner.Provision(endpoint);

        var failFirst = 1;
        var deliveredAfterRequeue = new TaskCompletionSource<byte[]>(TaskCreationOptions.RunContinuationsAsynchronously);

        var consumer = transport.CreateConsumer(endpoint, (msg, _) =>
        {
            if (Interlocked.Exchange(ref failFirst, 0) == 1)
            {
                throw new InvalidOperationException("transient fail into dlq");
            }

            deliveredAfterRequeue.TrySetResult(msg.Envelope.Body.ToArray());
            return Task.CompletedTask;
        });

        await consumer.Start();
        await transport.Publisher.Send(CreateEnvelope(contract.Name, messageId: "req-1", body: "keep-body"u8.ToArray()), epName);

        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(15);
        while (DateTime.UtcNow < deadline)
        {
            if ((await transport.Inspect(epName, 10)).Count == 1)
            {
                break;
            }

            await Task.Delay(100);
        }

        var requeued = await transport.Requeue(epName, 10);
        Assert.Equal(1, requeued);
        Assert.Empty(await transport.Inspect(epName, 10));

        var body = await deliveredAfterRequeue.Task.WaitAsync(SafetyTimeout);
        Assert.Equal("keep-body"u8.ToArray(), body);

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task Redis_PublishBatch_AllConfirmed()
    {
        var prefix = RedisSharedContainerFixture.NewPrefix();
        var contract = new MessageContractId("orders.batch", 1);
        const string epName = "ep-batch";
        var endpoint = new EndpointDefinition(epName, "redis", [contract], 32, 4, true);

        await using var transport = fixture.CreateTransport(prefix);
        await transport.Start("redis");
        await transport.Provisioner.Provision(endpoint);

        var received = new ConcurrentBag<string>();
        var allDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var consumer = transport.CreateConsumer(endpoint, (msg, _) =>
        {
            received.Add(msg.Envelope.MessageId);
            if (received.Count >= 25)
            {
                allDone.TrySetResult();
            }

            return Task.CompletedTask;
        });

        await consumer.Start();

        var batch = Enumerable.Range(0, 25)
            .Select(i => new TransportBatchItem(CreateEnvelope(contract.Name, messageId: $"b-{i}"), Destination: null))
            .ToArray();

        var batchPublisher = (ITransportBatchPublisher)transport.Publisher;
        var results = await batchPublisher.PublishBatch(batch);

        Assert.Equal(25, results.Count);
        Assert.All(results, r =>
        {
            Assert.Null(r.Error);
            Assert.NotNull(r.Result);
            Assert.True(r.Result!.Confirmed);
            Assert.True(r.Result!.Routed);
        });

        await allDone.Task.WaitAsync(SafetyTimeout);
        Assert.Equal(25, received.Distinct(StringComparer.Ordinal).Count());

        await consumer.Stop();
        await transport.Stop();
    }

    [Fact]
    public async Task Redis_Capabilities_RedeliveryOrTemporary_StartFails()
    {
        // 1. Delayed redelivery configured on Redis endpoint fails validation at StartAsync.
        var hostRedelivery = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<RedisTransport>("redis", t =>
                    {
                        t.EndPoints(fixture.EndPoint);
                        t.KeyPrefix = RedisSharedContainerFixture.NewPrefix();
                    });
                    m.UseDefaultTransport("redis");
                    m.AddConsumer<SampleOrderHandler>();
                    m.ConfigureEndpoint<SampleOrderHandler>(ep =>
                    {
                        ep.Name = "ep-redelivery";
                        ep.Transport = "redis";
                        ep.Redelivery = new RedeliveryPolicyOptions
                        {
                            Intervals = { TimeSpan.FromSeconds(5) },
                        };
                    });
                });
            })
            .Build();

        using (hostRedelivery)
        {
            await Assert.ThrowsAsync<UnsupportedTransportCapabilityException>(() => hostRedelivery.StartAsync());
        }

        // 2. Request client requires TemporaryEndpoints capability -> fails validation at StartAsync on Redis.
        var hostTemp = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<RedisTransport>("redis", t =>
                    {
                        t.EndPoints(fixture.EndPoint);
                        t.KeyPrefix = RedisSharedContainerFixture.NewPrefix();
                    });
                    m.UseDefaultTransport("redis");
                    m.AddConsumer<SampleOrderHandler>();
                    m.ConfigureEndpoint<SampleOrderHandler>(ep =>
                    {
                        ep.Name = "ep-svc";
                        ep.Transport = "redis";
                    });
                    m.AddRequestClient<SampleOrderEvent, SampleOrderResponse>(o =>
                    {
                        o.Destination = "ep-svc";
                    });
                });
            })
            .Build();

        using (hostTemp)
        {
            await Assert.ThrowsAsync<UnsupportedTransportCapabilityException>(() => hostTemp.StartAsync());
        }
    }

    [Fact]
    public async Task Redis_Health_ReconnectDegraded()
    {
        var hostPort = RedisSharedContainerFixture.AllocateFreeTcpPort();
        var container = new RedisBuilder(RedisSharedContainerFixture.RedisImage)
            .WithPortBinding(hostPort, 6379)
            .Build();

        try
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromMinutes(2));
            await container.StartAsync(cts.Token);
            var endpoint = $"127.0.0.1:{hostPort}";
            await RedisSharedContainerFixture.WaitForRedisReadyAsync(endpoint, password: null, cts.Token);

            await using var transport = new RedisTransport()
                .EndPoints(endpoint);
            transport.KeyPrefix = RedisSharedContainerFixture.NewPrefix();
            transport.HealthInterval = TimeSpan.FromSeconds(1);
            transport.PublishTimeout = TimeSpan.FromSeconds(1);

            await transport.Start("redis", cts.Token);
            Assert.Equal(TransportHealthStatus.Healthy, transport.GetHealth().Status);

            // Stop container -> health degrades cleanly without throwing.
            await container.StopAsync(cts.Token);

            var degradedDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(20);
            while (DateTime.UtcNow < degradedDeadline &&
                   transport.GetHealth().Status != TransportHealthStatus.Degraded)
            {
                await Task.Delay(150, cts.Token);
            }

            Assert.Equal(TransportHealthStatus.Degraded, transport.GetHealth().Status);

            // Restart container on the same bound port -> health recovers to Healthy.
            await container.StartAsync(cts.Token);
            var healthyDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(30);
            while (DateTime.UtcNow < healthyDeadline &&
                   transport.GetHealth().Status != TransportHealthStatus.Healthy)
            {
                await Task.Delay(200, cts.Token);
            }

            Assert.Equal(TransportHealthStatus.Healthy, transport.GetHealth().Status);
            await transport.Stop(cts.Token);
        }
        finally
        {
            await container.DisposeAsync();
        }
    }

    [Fact]
    public async Task LogPrivacy_Redis_PasswordAndPayload_NoSentinel()
    {
        const string sentinel = "ASTER-SECRET-SENTINEL";
        var container = new RedisBuilder(RedisSharedContainerFixture.RedisImage)
            .WithCommand("redis-server", "--requirepass", sentinel)
            .Build();

        await using var _ = container;
        using var cts = new CancellationTokenSource(TimeSpan.FromMinutes(2));
        await container.StartAsync(cts.Token);

        var endpoint = $"{container.Hostname}:{container.GetMappedPublicPort(6379)}";
        await RedisSharedContainerFixture.WaitForRedisReadyAsync(endpoint, sentinel, cts.Token);

        var loggerProvider = new CapturingLoggerProvider();
        await using var transport = new RedisTransport(loggerProvider.For<RedisTransport>())
            .EndPoints(endpoint)
            .ConfigureSecurity(sec =>
            {
                sec.PasswordProvider = () => sentinel;
                sec.AllowPlaintextCredentials = true;
            });
        transport.KeyPrefix = RedisSharedContainerFixture.NewPrefix();

        var contract = new MessageContractId("orders.privacy", 1);
        const string epName = "ep-privacy";
        var endpointDef = new EndpointDefinition(epName, "redis", [contract], 4, 1, true);

        await transport.Start("redis", cts.Token);
        await transport.Provisioner.Provision(endpointDef, cts.Token);

        var dlqReady = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var consumer = transport.CreateConsumer(endpointDef, (_, _) =>
            throw new InvalidOperationException($"failure containing {sentinel}"));
        await consumer.Start(cts.Token);

        var sensitiveEnvelope = CreateEnvelope(
            contract.Name,
            messageId: "priv-1",
            tenantId: sentinel,
            headers: new Dictionary<string, string> { ["x-secret"] = sentinel },
            body: Encoding.UTF8.GetBytes(sentinel));

        await transport.Publisher.Send(sensitiveEnvelope, epName, cts.Token);

        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(15);
        IReadOnlyList<DeadLetterMessageInfo> inspected = [];
        while (DateTime.UtcNow < deadline)
        {
            inspected = await transport.Inspect(epName, 10, cts.Token);
            if (inspected.Count >= 1)
            {
                dlqReady.TrySetResult();
                break;
            }

            await Task.Delay(100, cts.Token);
        }

        await dlqReady.Task.WaitAsync(SafetyTimeout);
        await consumer.Stop(cts.Token);
        await transport.Stop(cts.Token);

        var healthText = transport.GetHealth().ToString();
        Assert.DoesNotContain(sentinel, healthText, StringComparison.Ordinal);

        foreach (var item in inspected)
        {
            Assert.DoesNotContain(sentinel, item.ToString(), StringComparison.Ordinal);
        }

        foreach (var entry in loggerProvider.Entries)
        {
            Assert.DoesNotContain(sentinel, entry.Message, StringComparison.Ordinal);
            if (entry.StateString is not null)
            {
                Assert.DoesNotContain(sentinel, entry.StateString, StringComparison.Ordinal);
            }

            if (entry.ExceptionString is not null)
            {
                Assert.DoesNotContain(sentinel, entry.ExceptionString, StringComparison.Ordinal);
            }
        }
    }

    [Fact]
    public async Task Redis_Outbox_Dispatcher_EndToEnd()
    {
        await using var sqlContainer = new MsSqlBuilder("mcr.microsoft.com/mssql/server:2022-CU20-ubuntu-22.04")
            .WithPassword("AsterTest!Passw0rd2026")
            .Build();

        using var cts = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        await sqlContainer.StartAsync(cts.Token);

        var masterConn = sqlContainer.GetConnectionString();
        var dbName = $"aster_redis_{Guid.NewGuid():N}";
        await using (var conn = new SqlConnection(masterConn))
        {
            await conn.OpenAsync(cts.Token);
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = $"CREATE DATABASE [{dbName}];";
            await cmd.ExecuteNonQueryAsync(cts.Token);
        }

        var dbConn = new SqlConnectionStringBuilder(masterConn) { InitialCatalog = dbName }.ConnectionString;

        var migrationServices = new ServiceCollection();
        migrationServices.AddAsterSqlServerMessagingSchema(dbConn);
        await using (var sp = migrationServices.BuildServiceProvider())
        {
            await AsterSqlServerMessagingSchemaMigrator.MigrateAsync(sp, cts.Token);
        }

        await using (var conn = new SqlConnection(dbConn))
        {
            await conn.OpenAsync(cts.Token);
            string[] ddlStatements =
            [
                "CREATE SCHEMA [orders];",
                "CREATE SCHEMA [inventory];",
                """
                CREATE TABLE [orders].[OrderRecords](
                    [Id] uniqueidentifier NOT NULL PRIMARY KEY,
                    [OrderNumber] nvarchar(100) NOT NULL UNIQUE
                );
                """,
                """
                CREATE TABLE [inventory].[StockReservations](
                    [Id] uniqueidentifier NOT NULL PRIMARY KEY,
                    [OrderNumber] nvarchar(100) NOT NULL UNIQUE
                );
                """,
            ];

            foreach (var sql in ddlStatements)
            {
                await using var cmd = conn.CreateCommand();
                cmd.CommandText = sql;
                await cmd.ExecuteNonQueryAsync(cts.Token);
            }
        }

        var prefix = RedisSharedContainerFixture.NewPrefix();
        var firstConsumed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var consumerRuns = 0;

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<E2EOrdersDbContext>(o => o.UseSqlServer(dbConn));
                services.AddDbContext<E2EInventoryDbContext>(o => o.UseSqlServer(dbConn));
                services.AddSingleton(new E2ESignal(firstConsumed, () => Interlocked.Increment(ref consumerRuns)));

                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<RedisTransport>("redis", t =>
                    {
                        t.EndPoints(fixture.EndPoint);
                        t.KeyPrefix = prefix;
                    });

                    m.UseDefaultTransport("redis");
                    m.AddConsumer<E2EInventoryConsumer>();
                    m.ConfigureEndpoint<E2EInventoryConsumer>(ep =>
                    {
                        ep.Name = "inventory-redis";
                        ep.Transport = "redis";
                    });
                });

                services.AddAsterOutbox<E2EOrdersDbContext>(o => o.DefaultTransport = "redis");
                services.AddAsterSqlServerOutboxStore(dbConn);
                services.AddAsterInbox<E2EInventoryDbContext>(o => o.Consumers.Add(typeof(E2EInventoryConsumer)));
                services.AddAsterOutboxDispatcher(o =>
                {
                    o.PollInterval = TimeSpan.FromMilliseconds(100);
                    o.BatchSize = 10;
                });
            })
            .Build();

        await host.StartAsync(cts.Token);

        var msgId = Guid.NewGuid().ToString("N");
        await using (var scope = host.Services.CreateAsyncScope())
        {
            var ordersDb = scope.ServiceProvider.GetRequiredService<E2EOrdersDbContext>();
            var outbox = scope.ServiceProvider.GetRequiredService<IOutboxPublisher<E2EOrdersDbContext>>();

            ordersDb.Orders.Add(new E2EOrderRecord { Id = Guid.NewGuid(), OrderNumber = "ORD-REDIS-1" });
            await outbox.EnqueueAsync(new E2EOrderCreated("ORD-REDIS-1"), new OutboxPublishOptions { MessageId = msgId }, cts.Token);
            await ordersDb.SaveChangesAsync(cts.Token);
        }

        await firstConsumed.Task.WaitAsync(TimeSpan.FromSeconds(30), cts.Token);

        // Wait for outbox row status = Published (2).
        var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(15);
        while (DateTime.UtcNow < deadline)
        {
            await using var conn = new SqlConnection(dbConn);
            await conn.OpenAsync(cts.Token);
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = "SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] WHERE Status = 2;";
            if ((int)(await cmd.ExecuteScalarAsync(cts.Token) ?? 0) == 1)
            {
                break;
            }

            await Task.Delay(100, cts.Token);
        }

        // Duplicate publish with identical MessageId must be deduplicated by Inbox.
        var directPublisher = host.Services.GetRequiredService<IPublishEndpoint>();
        await directPublisher.Publish(new E2EOrderCreated("ORD-REDIS-1"), new PublishOptions { MessageId = msgId }, cts.Token);

        await Task.Delay(500, cts.Token);

        await using (var conn = new SqlConnection(dbConn))
        {
            await conn.OpenAsync(cts.Token);
            Assert.Equal(1, await ExecuteCountAsync(conn, "SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] WHERE Status = 2;", cts.Token));
            Assert.Equal(1, await ExecuteCountAsync(conn, "SELECT COUNT(*) FROM [orders].[OrderRecords];", cts.Token));
            Assert.Equal(1, await ExecuteCountAsync(conn, "SELECT COUNT(*) FROM [inventory].[StockReservations];", cts.Token));
            Assert.Equal(1, await ExecuteCountAsync(conn, "SELECT COUNT(*) FROM [messaging].[InboxMessages];", cts.Token));
        }

        Assert.Equal(1, Volatile.Read(ref consumerRuns));

        await host.StopAsync(cts.Token);
    }

    private static async Task<int> ExecuteCountAsync(SqlConnection conn, string sql, CancellationToken ct)
    {
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        return (int)(await cmd.ExecuteScalarAsync(ct) ?? 0);
    }

    [AsterMessage("orders.e2e-sample", 1)]
    public sealed record SampleOrderEvent(string Id);

    [AsterMessage("orders.e2e-sample-reply", 1)]
    public sealed record SampleOrderResponse(string Id);

    private sealed class SampleOrderHandler : IConsumer<SampleOrderEvent>
    {
        public Task Consume(ConsumeContext<SampleOrderEvent> context) => Task.CompletedTask;
    }

    [AsterMessage("orders.redis.e2e-created", 1)]
    public sealed record E2EOrderCreated(string OrderNumber);

    private sealed record E2ESignal(TaskCompletionSource FirstConsumed, Action OnConsume);

    private sealed class E2EInventoryConsumer(E2EInventoryDbContext db, E2ESignal signal)
        : IConsumer<E2EOrderCreated>
    {
        public Task Consume(ConsumeContext<E2EOrderCreated> context)
        {
            signal.OnConsume();
            db.Reservations.Add(new E2EStockReservation
            {
                Id = Guid.NewGuid(),
                OrderNumber = context.Message.OrderNumber,
            });
            signal.FirstConsumed.TrySetResult();
            return Task.CompletedTask;
        }
    }

    private sealed class E2EOrderRecord
    {
        public Guid Id { get; set; }
        public string OrderNumber { get; set; } = string.Empty;
    }

    private sealed class E2EStockReservation
    {
        public Guid Id { get; set; }
        public string OrderNumber { get; set; } = string.Empty;
    }

    private sealed class E2EOrdersDbContext(DbContextOptions<E2EOrdersDbContext> options) : DbContext(options)
    {
        public DbSet<E2EOrderRecord> Orders => Set<E2EOrderRecord>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<E2EOrderRecord>(e =>
            {
                e.ToTable("OrderRecords", "orders");
                e.HasKey(x => x.Id);
            });
            modelBuilder.ConfigureAsterOutboxEntities(excludeFromMigrations: true);
        }
    }

    private sealed class E2EInventoryDbContext(DbContextOptions<E2EInventoryDbContext> options) : DbContext(options)
    {
        public DbSet<E2EStockReservation> Reservations => Set<E2EStockReservation>();

        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.Entity<E2EStockReservation>(e =>
            {
                e.ToTable("StockReservations", "inventory");
                e.HasKey(x => x.Id);
            });
            modelBuilder.ConfigureAsterOutboxEntities(excludeFromMigrations: true);
            modelBuilder.ConfigureAsterInboxEntities(excludeFromMigrations: true);
        }
    }
}
