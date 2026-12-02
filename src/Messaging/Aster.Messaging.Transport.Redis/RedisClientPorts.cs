using System.Diagnostics;
using StackExchange.Redis;

namespace Aster.Messaging.Transport.Redis;

internal readonly record struct RedisEndpointSpec(string Host, int Port);

internal readonly record struct RedisAutoClaimBatch(
    RedisValue NextStartId,
    StreamEntry[] ClaimedEntries,
    RedisValue[] DeletedIds);

internal readonly record struct RedisPendingSummary(
    int PendingCount,
    RedisValue LowestPendingId,
    RedisValue HighestPendingId);

internal readonly record struct RedisPendingMessage(
    RedisValue MessageId,
    string? ConsumerName,
    long IdleTimeMs,
    int DeliveryCount);

internal readonly record struct RedisStreamGroupMetadata(
    string Name,
    int ConsumerCount,
    int PendingCount,
    RedisValue LastDeliveredId);

internal readonly record struct RedisStreamConsumerMetadata(
    string Name,
    int PendingCount,
    long IdleTimeMs);

internal readonly record struct RedisStreamMetadata(
    long Length,
    RedisValue LastGeneratedId);

internal readonly record struct RedisBatchWriteResult(
    RedisValue EntryId,
    Exception? Error);

internal interface IRedisPortFactory
{
    Task<IRedisConnectionPort> ConnectAsync(ConfigurationOptions options, CancellationToken cancellationToken);
}

internal interface IRedisConnectionPort : IAsyncDisposable
{
    bool IsConnected { get; }

    IRedisDatabasePort GetDatabase(int database);

    IEnumerable<IRedisServerPort> GetServers();
}

internal interface IRedisDatabasePort
{
    Task<RedisValue> StreamAddAsync(RedisKey key, NameValueEntry[] entries);

    Task<IReadOnlyList<RedisBatchWriteResult>> StreamAddBatchAsync(IReadOnlyList<(RedisKey Key, NameValueEntry[] Entries)> items);

    Task StreamCreateConsumerGroupAsync(RedisKey key, RedisValue groupName, RedisValue position, bool createStream);

    Task<StreamEntry[]> StreamReadGroupAsync(RedisKey key, RedisValue groupName, RedisValue consumerName, RedisValue position, int count);

    Task<long> StreamAcknowledgeAsync(RedisKey key, RedisValue groupName, RedisValue messageId);

    Task<RedisAutoClaimBatch> StreamAutoClaimAsync(RedisKey key, RedisValue groupName, RedisValue consumerName, long minIdleTimeInMs, RedisValue startAtId, int count);

    Task<RedisValue[]> StreamClaimIdsOnlyAsync(RedisKey key, RedisValue groupName, RedisValue consumerName, long minIdleTimeInMs, RedisValue[] messageIds);

    Task<RedisPendingSummary> StreamPendingAsync(RedisKey key, RedisValue groupName);

    Task<RedisPendingMessage[]> StreamPendingMessagesAsync(RedisKey key, RedisValue groupName, int count, RedisValue consumerName, RedisValue minId, RedisValue maxId);

    Task<long> StreamTrimByMinIdAsync(RedisKey key, RedisValue minId, bool useApproximateMaxLength);

    Task<long> StreamTrimAsync(RedisKey key, long maxLength, bool useApproximateMaxLength);

    Task<RedisStreamMetadata> StreamInfoAsync(RedisKey key);

    Task<RedisStreamGroupMetadata[]> StreamGroupInfoAsync(RedisKey key);

    Task<RedisStreamConsumerMetadata[]> StreamConsumerInfoAsync(RedisKey key, RedisValue groupName);

    Task<StreamEntry[]> StreamRangeAsync(RedisKey key, RedisValue minId, RedisValue maxId, int count);

    Task<long> StreamDeleteAsync(RedisKey key, RedisValue[] messageIds);

    Task<RedisResult> ScriptEvaluateAsync(string script, RedisKey[] keys, RedisValue[] values);

    Task<TimeSpan> PingAsync();
}

internal interface IRedisServerPort
{
    bool IsConnected { get; }

    Task<IGrouping<string, KeyValuePair<string, string>>[]> InfoAsync(RedisValue section);
}

internal sealed class StackExchangeRedisPortFactory : IRedisPortFactory
{
    public static StackExchangeRedisPortFactory Instance { get; } = new();

    public async Task<IRedisConnectionPort> ConnectAsync(ConfigurationOptions options, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var mux = await ConnectionMultiplexer.ConnectAsync(options).ConfigureAwait(false);
        return new StackExchangeRedisConnectionPort(mux);
    }
}

internal sealed class StackExchangeRedisConnectionPort(ConnectionMultiplexer multiplexer) : IRedisConnectionPort
{
    public bool IsConnected => multiplexer.IsConnected;

    public IRedisDatabasePort GetDatabase(int database) =>
        new StackExchangeRedisDatabasePort(multiplexer.GetDatabase(database));

    public IEnumerable<IRedisServerPort> GetServers()
    {
        var endpoints = multiplexer.GetEndPoints();
        var servers = new List<IRedisServerPort>(endpoints.Length);
        foreach (var ep in endpoints)
        {
            servers.Add(new StackExchangeRedisServerPort(multiplexer.GetServer(ep)));
        }

        return servers;
    }

    public ValueTask DisposeAsync() => multiplexer.DisposeAsync();
}

internal sealed class StackExchangeRedisServerPort(IServer server) : IRedisServerPort
{
    public bool IsConnected => server.IsConnected;

    public Task<IGrouping<string, KeyValuePair<string, string>>[]> InfoAsync(RedisValue section) =>
        server.InfoAsync(section);
}

internal sealed class StackExchangeRedisDatabasePort(IDatabase db) : IRedisDatabasePort
{
    public Task<RedisValue> StreamAddAsync(RedisKey key, NameValueEntry[] entries) =>
        db.StreamAddAsync(key, entries);

    public async Task<IReadOnlyList<RedisBatchWriteResult>> StreamAddBatchAsync(
        IReadOnlyList<(RedisKey Key, NameValueEntry[] Entries)> items)
    {
        if (items.Count == 0)
        {
            return [];
        }

        var batch = db.CreateBatch();
        var tasks = new Task<RedisValue>[items.Count];
        for (var i = 0; i < items.Count; i++)
        {
            tasks[i] = batch.StreamAddAsync(items[i].Key, items[i].Entries);
        }

        batch.Execute();
        try
        {
            await Task.WhenAll(tasks).ConfigureAwait(false);
        }
        catch
        {
            // Inspect each task individually so per-index successes and failures are preserved (ADR-026 I2).
        }

        var results = new RedisBatchWriteResult[items.Count];
        for (var i = 0; i < tasks.Length; i++)
        {
            var t = tasks[i];
            if (t.IsCompletedSuccessfully)
            {
                results[i] = new RedisBatchWriteResult(t.Result, null);
            }
            else if (t.IsFaulted)
            {
                results[i] = new RedisBatchWriteResult(RedisValue.Null, t.Exception?.InnerException ?? t.Exception);
            }
            else
            {
                results[i] = new RedisBatchWriteResult(RedisValue.Null, new TaskCanceledException(t));
            }
        }

        return results;
    }

    public async Task StreamCreateConsumerGroupAsync(
        RedisKey key,
        RedisValue groupName,
        RedisValue position,
        bool createStream)
    {
        try
        {
            await db.StreamCreateConsumerGroupAsync(key, groupName, position, createStream).ConfigureAwait(false);
        }
        catch (RedisServerException ex) when (ex.Message.StartsWith("BUSYGROUP", StringComparison.Ordinal))
        {
            // Group already exists (idempotent provisioning per contract).
        }
    }

    public Task<StreamEntry[]> StreamReadGroupAsync(
        RedisKey key,
        RedisValue groupName,
        RedisValue consumerName,
        RedisValue position,
        int count) =>
        db.StreamReadGroupAsync(key, groupName, consumerName, position, count: count);

    public Task<long> StreamAcknowledgeAsync(RedisKey key, RedisValue groupName, RedisValue messageId) =>
        db.StreamAcknowledgeAsync(key, groupName, messageId);

    public async Task<RedisAutoClaimBatch> StreamAutoClaimAsync(
        RedisKey key,
        RedisValue groupName,
        RedisValue consumerName,
        long minIdleTimeInMs,
        RedisValue startAtId,
        int count)
    {
        try
        {
            var result = await db.StreamAutoClaimAsync(key, groupName, consumerName, minIdleTimeInMs, startAtId, count)
                .ConfigureAwait(false);
            return new RedisAutoClaimBatch(
                result.NextStartId,
                result.ClaimedEntries ?? [],
                result.DeletedIds ?? []);
        }
        catch (RedisServerException ex) when (IsNoGroupOrNoKey(ex))
        {
            return new RedisAutoClaimBatch("0-0", [], []);
        }
    }

    public async Task<RedisValue[]> StreamClaimIdsOnlyAsync(
        RedisKey key,
        RedisValue groupName,
        RedisValue consumerName,
        long minIdleTimeInMs,
        RedisValue[] messageIds)
    {
        if (messageIds.Length == 0)
        {
            return [];
        }

        try
        {
            return await db.StreamClaimIdsOnlyAsync(key, groupName, consumerName, minIdleTimeInMs, messageIds)
                .ConfigureAwait(false);
        }
        catch (RedisServerException ex) when (IsNoGroupOrNoKey(ex))
        {
            return [];
        }
    }

    public async Task<RedisPendingSummary> StreamPendingAsync(RedisKey key, RedisValue groupName)
    {
        try
        {
            var info = await db.StreamPendingAsync(key, groupName).ConfigureAwait(false);
            return new RedisPendingSummary(info.PendingMessageCount, info.LowestPendingMessageId, info.HighestPendingMessageId);
        }
        catch (RedisServerException ex) when (IsNoGroupOrNoKey(ex))
        {
            return new RedisPendingSummary(0, RedisValue.Null, RedisValue.Null);
        }
    }

    public async Task<RedisPendingMessage[]> StreamPendingMessagesAsync(
        RedisKey key,
        RedisValue groupName,
        int count,
        RedisValue consumerName,
        RedisValue minId,
        RedisValue maxId)
    {
        try
        {
            var raw = await db.StreamPendingMessagesAsync(key, groupName, count, consumerName, minId, maxId)
                .ConfigureAwait(false);
            if (raw.Length == 0)
            {
                return [];
            }

            var mapped = new RedisPendingMessage[raw.Length];
            for (var i = 0; i < raw.Length; i++)
            {
                mapped[i] = new RedisPendingMessage(
                    raw[i].MessageId,
                    raw[i].ConsumerName,
                    raw[i].IdleTimeInMilliseconds,
                    raw[i].DeliveryCount);
            }

            return mapped;
        }
        catch (RedisServerException ex) when (IsNoGroupOrNoKey(ex))
        {
            return [];
        }
    }

    public async Task<long> StreamTrimByMinIdAsync(RedisKey key, RedisValue minId, bool useApproximateMaxLength)
    {
        try
        {
            return await db.StreamTrimByMinIdAsync(key, minId, useApproximateMaxLength).ConfigureAwait(false);
        }
        catch (RedisServerException ex) when (IsNoGroupOrNoKey(ex))
        {
            return 0;
        }
    }

    public async Task<long> StreamTrimAsync(RedisKey key, long maxLength, bool useApproximateMaxLength)
    {
        try
        {
            return await db.StreamTrimAsync(key, maxLength, useApproximateMaxLength).ConfigureAwait(false);
        }
        catch (RedisServerException ex) when (IsNoGroupOrNoKey(ex))
        {
            return 0;
        }
    }

    public async Task<RedisStreamMetadata> StreamInfoAsync(RedisKey key)
    {
        try
        {
            var info = await db.StreamInfoAsync(key).ConfigureAwait(false);
            return new RedisStreamMetadata(info.Length, info.LastGeneratedId);
        }
        catch (RedisServerException ex) when (IsNoGroupOrNoKey(ex))
        {
            return new RedisStreamMetadata(0, "0-0");
        }
    }

    public async Task<RedisStreamGroupMetadata[]> StreamGroupInfoAsync(RedisKey key)
    {
        try
        {
            var raw = await db.StreamGroupInfoAsync(key).ConfigureAwait(false);
            if (raw.Length == 0)
            {
                return [];
            }

            var mapped = new RedisStreamGroupMetadata[raw.Length];
            for (var i = 0; i < raw.Length; i++)
            {
                mapped[i] = new RedisStreamGroupMetadata(
                    raw[i].Name ?? string.Empty,
                    raw[i].ConsumerCount,
                    raw[i].PendingMessageCount,
                    raw[i].LastDeliveredId);
            }

            return mapped;
        }
        catch (RedisServerException ex) when (IsNoGroupOrNoKey(ex))
        {
            return [];
        }
    }

    public async Task<RedisStreamConsumerMetadata[]> StreamConsumerInfoAsync(RedisKey key, RedisValue groupName)
    {
        try
        {
            var raw = await db.StreamConsumerInfoAsync(key, groupName).ConfigureAwait(false);
            if (raw.Length == 0)
            {
                return [];
            }

            var mapped = new RedisStreamConsumerMetadata[raw.Length];
            for (var i = 0; i < raw.Length; i++)
            {
                mapped[i] = new RedisStreamConsumerMetadata(
                    raw[i].Name ?? string.Empty,
                    raw[i].PendingMessageCount,
                    raw[i].IdleTimeInMilliseconds);
            }

            return mapped;
        }
        catch (RedisServerException ex) when (IsNoGroupOrNoKey(ex))
        {
            return [];
        }
    }

    public async Task<StreamEntry[]> StreamRangeAsync(RedisKey key, RedisValue minId, RedisValue maxId, int count)
    {
        try
        {
            return await db.StreamRangeAsync(key, minId, maxId, count).ConfigureAwait(false);
        }
        catch (RedisServerException ex) when (IsNoGroupOrNoKey(ex))
        {
            return [];
        }
    }

    public Task<long> StreamDeleteAsync(RedisKey key, RedisValue[] messageIds) =>
        db.StreamDeleteAsync(key, messageIds);

    public Task<RedisResult> ScriptEvaluateAsync(string script, RedisKey[] keys, RedisValue[] values) =>
        db.ScriptEvaluateAsync(script, keys, values);

    public Task<TimeSpan> PingAsync() => db.PingAsync();

    internal static bool IsNoGroupOrNoKey(RedisServerException ex) =>
        ex.Message.Contains("NOGROUP", StringComparison.Ordinal)
        || ex.Message.Contains("no such key", StringComparison.OrdinalIgnoreCase);
}
