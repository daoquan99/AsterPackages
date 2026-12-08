using System.Collections.Concurrent;
using Aster.Messaging;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.Redis;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using StackExchange.Redis;

namespace Aster.Messaging.Transport.Redis.Tests;

public sealed class RedisEvictionAndRuntimeTests
{
    [Fact]
    public async Task Redis_EvictionProbe_UsesSeparateShortLivedAdminConnection()
    {
        var factory = new FakePortFactory { MaxMemoryPolicy = "noeviction" };
        var logger = new CapturingLogger<RedisTransport>();

        await using var transport = new RedisTransport(logger, new FakeTimeProvider(), factory)
            .EndPoints("localhost:6379");

        await transport.Start("redis");

        Assert.Equal(2, factory.ConnectionCreations.Count);

        var adminProbe = Assert.Single(factory.ConnectionCreations, c => c.AllowAdmin);
        var mainConn = Assert.Single(factory.ConnectionCreations, c => !c.AllowAdmin);

        Assert.Equal(BacklogPolicy.FailFast, mainConn.BacklogPolicy);
        Assert.True(adminProbe.Port.InfoCalled);
        Assert.True(adminProbe.Port.Disposed);
        Assert.False(mainConn.Port.InfoCalled);
        Assert.False(mainConn.Port.Disposed);

        var health = transport.GetHealth();
        Assert.Equal(TransportHealthStatus.Healthy, health.Status);
        Assert.DoesNotContain(logger.Entries, e => e.EventId.Id == 2802 || e.EventId.Id == 2803);
    }

    [Fact]
    public async Task Redis_EvictionProbe_UnsafePolicy_Warns2802_AndReportsDegraded()
    {
        var factory = new FakePortFactory { MaxMemoryPolicy = "allkeys-lru" };
        var logger = new CapturingLogger<RedisTransport>();

        await using var transport = new RedisTransport(logger, new FakeTimeProvider(), factory)
            .EndPoints("localhost:6379");

        await transport.Start("redis");

        var health = transport.GetHealth();
        Assert.Equal(TransportHealthStatus.Degraded, health.Status);
        Assert.Contains("eviction-policy-unsafe", health.Description, StringComparison.Ordinal);

        var warning = Assert.Single(logger.Entries, e => e.EventId.Id == 2802);
        Assert.Equal(LogLevel.Warning, warning.Level);

        var adminProbe = Assert.Single(factory.ConnectionCreations, c => c.AllowAdmin);
        Assert.True(adminProbe.Port.Disposed);
    }

    [Fact]
    public async Task Redis_EvictionProbe_InfoCommandThrows_NeverFailsStart_AndReportsDegradedUnknown()
    {
        var factory = new FakePortFactory
        {
            InfoException = new RedisCommandException("ERR unknown command 'INFO'"),
        };
        var logger = new CapturingLogger<RedisTransport>();

        await using var transport = new RedisTransport(logger, new FakeTimeProvider(), factory)
            .EndPoints("localhost:6379");

        await transport.Start("redis");

        var health = transport.GetHealth();
        Assert.Equal(TransportHealthStatus.Degraded, health.Status);
        Assert.Contains("eviction-policy-unknown", health.Description, StringComparison.Ordinal);

        var warning = Assert.Single(logger.Entries, e => e.EventId.Id == 2803);
        Assert.Equal(LogLevel.Warning, warning.Level);
    }

    [Fact]
    public async Task Redis_Send_UnknownEndpoint_NegativeCache1s_AndPositiveCache5m()
    {
        var time = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var factory = new FakePortFactory { MaxMemoryPolicy = "noeviction" };
        factory.MainDb.KnownGroupsByStream["{aster}:{e:known-ep}"] = ["known-ep"];

        await using var transport = new RedisTransport(null, time, factory)
            .EndPoints("localhost:6379");
        // Disable periodic background trim/cleanup sweeps so StreamGroupInfoAsync counts only Send route probes.
        transport.TrimInterval = TimeSpan.Zero;
        await transport.Start("redis");

        var envelope = new MessageEnvelope(
            "m-1", "orders.created", 1, "application/json", time.GetUtcNow(),
            null, null, null, null, null, new Dictionary<string, string>(), new byte[] { 1, 2 });

        // First Send to unknown endpoint probes StreamGroupInfo once.
        var r1 = await transport.Publisher.Send(envelope, "missing-ep");
        Assert.True(r1.Confirmed);
        Assert.False(r1.Routed);
        Assert.Equal(1, factory.MainDb.GetGroupInfoCalls("{aster}:{e:missing-ep}"));
        Assert.Equal(1, factory.MainDb.GroupInfoCalls);

        // Repeat within 1s uses negative cache without extra DB lookup.
        time.Advance(TimeSpan.FromMilliseconds(500));
        var r2 = await transport.Publisher.Send(envelope, "missing-ep");
        Assert.False(r2.Routed);
        Assert.Equal(1, factory.MainDb.GetGroupInfoCalls("{aster}:{e:missing-ep}"));
        Assert.Equal(1, factory.MainDb.GroupInfoCalls);

        // Advance past 1s negative cache TTL: probes DB again.
        time.Advance(TimeSpan.FromMilliseconds(600));
        var r3 = await transport.Publisher.Send(envelope, "missing-ep");
        Assert.False(r3.Routed);
        Assert.Equal(2, factory.MainDb.GetGroupInfoCalls("{aster}:{e:missing-ep}"));
        Assert.Equal(2, factory.MainDb.GroupInfoCalls);

        // Transient failure during lookup must NOT poison negative cache.
        factory.MainDb.GroupInfoTransientFailureCount = 1;
        await Assert.ThrowsAsync<TransportUnavailableException>(() =>
            transport.Publisher.Send(envelope, "flaky-ep"));
        factory.MainDb.KnownGroupsByStream["{aster}:{e:flaky-ep}"] = ["flaky-ep"];
        var flakyOk = await transport.Publisher.Send(envelope, "flaky-ep");
        Assert.True(flakyOk.Routed);
        Assert.Equal(2, factory.MainDb.GetGroupInfoCalls("{aster}:{e:flaky-ep}"));

        // Known endpoint cached positively for 5 minutes.
        var callsBeforeKnown = factory.MainDb.GroupInfoCalls;
        var k1 = await transport.Publisher.Send(envelope, "known-ep");
        Assert.True(k1.Confirmed);
        Assert.True(k1.Routed);
        Assert.Equal(1, factory.MainDb.GetGroupInfoCalls("{aster}:{e:known-ep}"));
        Assert.Equal(callsBeforeKnown + 1, factory.MainDb.GroupInfoCalls);

        time.Advance(TimeSpan.FromMinutes(4));
        var k2 = await transport.Publisher.Send(envelope, "known-ep");
        Assert.True(k2.Routed);
        Assert.Equal(1, factory.MainDb.GetGroupInfoCalls("{aster}:{e:known-ep}"));
        Assert.Equal(callsBeforeKnown + 1, factory.MainDb.GroupInfoCalls);

        time.Advance(TimeSpan.FromMinutes(2));
        var k3 = await transport.Publisher.Send(envelope, "known-ep");
        Assert.True(k3.Routed);
        Assert.Equal(2, factory.MainDb.GetGroupInfoCalls("{aster}:{e:known-ep}"));
        Assert.Equal(callsBeforeKnown + 2, factory.MainDb.GroupInfoCalls);
    }

    [Fact]
    public async Task Redis_PublishBatch_PerItemEquivalence_AndValidation()
    {
        var time = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var factory = new FakePortFactory { MaxMemoryPolicy = "noeviction" };
        factory.MainDb.KnownGroupsByStream["{aster}:{e:known-ep}"] = ["known-ep"];

        await using var transport = new RedisTransport(null, time, factory)
            .EndPoints("localhost:6379");
        transport.MaxMessageBytes = 12_288;
        await transport.Start("redis");

        var batchPublisher = (ITransportBatchPublisher)transport.Publisher;

        // Empty batch returns empty result.
        var empty = await batchPublisher.PublishBatch([]);
        Assert.Empty(empty);

        // Exceeding MaxItems throws ArgumentOutOfRangeException.
        var env = new MessageEnvelope(
            "m-ok", "orders.created", 1, "application/json", time.GetUtcNow(),
            null, null, null, null, null, new Dictionary<string, string>(), new byte[] { 1 });
        var overLimit = Enumerable.Repeat(new TransportBatchItem(env, null), TransportBatch.MaxItems + 1).ToArray();
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => batchPublisher.PublishBatch(overLimit));

        // Mixed batch: valid publish, valid send, unknown send (Routed=false), oversized publish (Error), trailing valid publish.
        var oversized = env with { MessageId = "m-big", Body = new byte[5000] };
        var batch = new[]
        {
            new TransportBatchItem(env with { MessageId = "m-1" }, null),
            new TransportBatchItem(env with { MessageId = "m-2" }, "known-ep"),
            new TransportBatchItem(env with { MessageId = "m-3" }, "missing-ep"),
            new TransportBatchItem(oversized, null),
            new TransportBatchItem(env with { MessageId = "m-4" }, null),
        };

        var results = await batchPublisher.PublishBatch(batch);
        Assert.Equal(5, results.Count);

        Assert.NotNull(results[0].Result);
        Assert.True(results[0].Result!.Confirmed);
        Assert.True(results[0].Result!.Routed);

        Assert.NotNull(results[1].Result);
        Assert.True(results[1].Result!.Confirmed);
        Assert.True(results[1].Result!.Routed);

        Assert.NotNull(results[2].Result);
        Assert.True(results[2].Result!.Confirmed);
        Assert.False(results[2].Result!.Routed);

        Assert.Null(results[3].Result);
        Assert.NotNull(results[3].Error);

        Assert.NotNull(results[4].Result);
        Assert.True(results[4].Result!.Confirmed);
        Assert.True(results[4].Result!.Routed);

        // Single pipelined batch write executed for all valid stream writes.
        Assert.Equal(1, factory.MainDb.BatchExecuteCalls);
        Assert.Equal(3, factory.MainDb.LastBatchItemCount);
    }
}

internal sealed class CapturingLogger<T> : ILogger<T>
{
    public ConcurrentQueue<CapturedLogEntry> Entries { get; } = new();

    public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

    public bool IsEnabled(LogLevel logLevel) => true;

    public void Log<TState>(
        LogLevel logLevel,
        EventId eventId,
        TState state,
        Exception? exception,
        Func<TState, Exception?, string> formatter)
    {
        Entries.Enqueue(new CapturedLogEntry(logLevel, eventId, formatter(state, exception), exception));
    }
}

internal sealed record CapturedLogEntry(LogLevel Level, EventId EventId, string Message, Exception? Exception);

internal sealed class FakePortFactory : IRedisPortFactory
{
    public List<FakeConnectionRecord> ConnectionCreations { get; } = [];
    public string? MaxMemoryPolicy { get; set; } = "noeviction";
    public Exception? InfoException { get; set; }
    public FakeDatabasePort MainDb { get; } = new();

    public Task<IRedisConnectionPort> ConnectAsync(ConfigurationOptions options, CancellationToken cancellationToken)
    {
        var db = options.AllowAdmin ? new FakeDatabasePort() : MainDb;
        var port = new FakeConnectionPort(options.AllowAdmin, db, MaxMemoryPolicy, InfoException);
        ConnectionCreations.Add(new FakeConnectionRecord(options.AllowAdmin, options.BacklogPolicy, port));
        return Task.FromResult<IRedisConnectionPort>(port);
    }
}

internal sealed record FakeConnectionRecord(bool AllowAdmin, BacklogPolicy BacklogPolicy, FakeConnectionPort Port);

internal sealed class FakeConnectionPort(
    bool isAdmin,
    FakeDatabasePort db,
    string? maxMemoryPolicy,
    Exception? infoException) : IRedisConnectionPort
{
    public bool IsConnected { get; set; } = true;
    public bool InfoCalled { get; private set; }
    public bool Disposed { get; private set; }

    public IRedisDatabasePort GetDatabase(int database) => db;

    public IEnumerable<IRedisServerPort> GetServers()
    {
        yield return new FakeServerPort(this, isAdmin, maxMemoryPolicy, infoException);
    }

    public ValueTask DisposeAsync()
    {
        Disposed = true;
        return ValueTask.CompletedTask;
    }

    internal void MarkInfoCalled() => InfoCalled = true;
}

internal sealed class FakeServerPort(
    FakeConnectionPort owner,
    bool isAdmin,
    string? maxMemoryPolicy,
    Exception? infoException) : IRedisServerPort
{
    public bool IsConnected => owner.IsConnected;

    public Task<IGrouping<string, KeyValuePair<string, string>>[]> InfoAsync(RedisValue section)
    {
        owner.MarkInfoCalled();
        if (!isAdmin)
        {
            throw new RedisCommandException("Admin operations require AllowAdmin=true.");
        }

        if (infoException is not null)
        {
            throw infoException;
        }

        var items = maxMemoryPolicy is null
            ? Array.Empty<KeyValuePair<string, string>>()
            : [new KeyValuePair<string, string>("maxmemory_policy", maxMemoryPolicy)];

        IGrouping<string, KeyValuePair<string, string>>[] result = [new FakeGrouping("Memory", items)];
        return Task.FromResult(result);
    }

    private sealed class FakeGrouping(string key, IEnumerable<KeyValuePair<string, string>> items)
        : IGrouping<string, KeyValuePair<string, string>>
    {
        public string Key => key;
        public IEnumerator<KeyValuePair<string, string>> GetEnumerator() => items.GetEnumerator();
        System.Collections.IEnumerator System.Collections.IEnumerable.GetEnumerator() => items.GetEnumerator();
    }
}

internal sealed class FakeDatabasePort : IRedisDatabasePort
{
    private readonly ConcurrentDictionary<string, int> _groupInfoCallsByStream = new(StringComparer.Ordinal);
    private int _groupInfoCalls;

    public Dictionary<string, List<string>> KnownGroupsByStream { get; } = new(StringComparer.Ordinal);
    public int GroupInfoCalls => Volatile.Read(ref _groupInfoCalls);
    public int GroupInfoTransientFailureCount { get; set; }
    public int BatchExecuteCalls { get; private set; }
    public int LastBatchItemCount { get; private set; }
    private long _seq;

    public int GetGroupInfoCalls(string streamKey) =>
        _groupInfoCallsByStream.TryGetValue(streamKey, out var count) ? Volatile.Read(ref count) : 0;

    public Task<RedisValue> StreamAddAsync(RedisKey key, NameValueEntry[] entries)
    {
        var id = Interlocked.Increment(ref _seq);
        return Task.FromResult<RedisValue>($"1000-{id}");
    }

    public Task<IReadOnlyList<RedisBatchWriteResult>> StreamAddBatchAsync(IReadOnlyList<(RedisKey Key, NameValueEntry[] Entries)> items)
    {
        BatchExecuteCalls++;
        LastBatchItemCount = items.Count;
        var results = new RedisBatchWriteResult[items.Count];
        for (var i = 0; i < items.Count; i++)
        {
            var id = Interlocked.Increment(ref _seq);
            results[i] = new RedisBatchWriteResult($"1000-{id}", null);
        }

        return Task.FromResult<IReadOnlyList<RedisBatchWriteResult>>(results);
    }

    public Task StreamCreateConsumerGroupAsync(RedisKey key, RedisValue groupName, RedisValue position, bool createStream)
        => Task.CompletedTask;

    public Task<StreamEntry[]> StreamReadGroupAsync(RedisKey key, RedisValue groupName, RedisValue consumerName, RedisValue position, int count)
        => Task.FromResult(Array.Empty<StreamEntry>());

    public Task<long> StreamAcknowledgeAsync(RedisKey key, RedisValue groupName, RedisValue messageId)
        => Task.FromResult(1L);

    public Task<RedisAutoClaimBatch> StreamAutoClaimAsync(RedisKey key, RedisValue groupName, RedisValue consumerName, long minIdleTimeInMs, RedisValue startAtId, int count)
        => Task.FromResult(new RedisAutoClaimBatch("0-0", [], []));

    public Task<RedisValue[]> StreamClaimIdsOnlyAsync(RedisKey key, RedisValue groupName, RedisValue consumerName, long minIdleTimeInMs, RedisValue[] messageIds)
        => Task.FromResult(messageIds);

    public Task<RedisPendingSummary> StreamPendingAsync(RedisKey key, RedisValue groupName)
        => Task.FromResult(new RedisPendingSummary(0, RedisValue.Null, RedisValue.Null));

    public Task<RedisPendingMessage[]> StreamPendingMessagesAsync(RedisKey key, RedisValue groupName, int count, RedisValue consumerName, RedisValue minId, RedisValue maxId)
        => Task.FromResult(Array.Empty<RedisPendingMessage>());

    public Task<long> StreamTrimByMinIdAsync(RedisKey key, RedisValue minId, bool useApproximateMaxLength)
        => Task.FromResult(0L);

    public Task<long> StreamTrimAsync(RedisKey key, long maxLength, bool useApproximateMaxLength)
        => Task.FromResult(0L);

    public Task<RedisStreamMetadata> StreamInfoAsync(RedisKey key)
        => Task.FromResult(new RedisStreamMetadata(0, "0-0"));

    public Task<RedisStreamGroupMetadata[]> StreamGroupInfoAsync(RedisKey key)
    {
        var keyStr = key.ToString();
        Interlocked.Increment(ref _groupInfoCalls);
        _groupInfoCallsByStream.AddOrUpdate(keyStr, 1, static (_, current) => current + 1);
        if (GroupInfoTransientFailureCount > 0)
        {
            GroupInfoTransientFailureCount--;
            throw new TimeoutException("Simulated timeout");
        }

        if (KnownGroupsByStream.TryGetValue(keyStr, out var groups))
        {
            return Task.FromResult(groups.Select(g => new RedisStreamGroupMetadata(g, 0, 0, "0-0")).ToArray());
        }

        return Task.FromResult(Array.Empty<RedisStreamGroupMetadata>());
    }

    public Task<RedisStreamConsumerMetadata[]> StreamConsumerInfoAsync(RedisKey key, RedisValue groupName)
        => Task.FromResult(Array.Empty<RedisStreamConsumerMetadata>());

    public Task<StreamEntry[]> StreamRangeAsync(RedisKey key, RedisValue minId, RedisValue maxId, int count)
        => Task.FromResult(Array.Empty<StreamEntry>());

    public Task<long> StreamDeleteAsync(RedisKey key, RedisValue[] messageIds)
        => Task.FromResult(0L);

    public Task<RedisResult> ScriptEvaluateAsync(string script, RedisKey[] keys, RedisValue[] values)
        => Task.FromResult(RedisResult.Create(0));

    public Task<TimeSpan> PingAsync()
        => Task.FromResult(TimeSpan.FromMilliseconds(1));
}
