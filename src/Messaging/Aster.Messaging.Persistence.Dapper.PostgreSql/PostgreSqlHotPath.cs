using System.Collections.Concurrent;
using System.Data;
using System.Data.Common;
using System.Globalization;
using System.Text;
using Npgsql;
using NpgsqlTypes;

namespace Aster.Messaging.Persistence.Dapper.PostgreSql;

/// <summary>
/// Allocation-minimized raw ADO.NET fast paths and bounded schema SQL / <see cref="NpgsqlParameter"/> caches
/// for <see cref="PostgreSqlDapperPersistenceProvider"/> hot operations.
/// </summary>
internal static class PostgreSqlHotPath
{
    private const int MaxCachedSchemas = 128;
    private const int PoolCapacity = 64;
    private const int ClaimCachedTransportMax = 8;

    private static readonly ConcurrentDictionary<string, PgSchemaCache> SchemaCaches = new(StringComparer.Ordinal);
    private static PgSchemaCache? s_lastSchemaCache;

    internal static readonly FixedObjectPool<NpgsqlParameter[]> PoolSingleZero = new(PoolCapacity);
    internal static readonly FixedObjectPool<NpgsqlParameter[]> PoolSingleOneImmediate = new(PoolCapacity);
    internal static readonly FixedObjectPool<NpgsqlParameter[]> PoolSingleOneScheduled = new(PoolCapacity);
    internal static readonly FixedObjectPool<NpgsqlParameter[]> PoolClaimNative = new(PoolCapacity);
    internal static readonly FixedObjectPool<NpgsqlParameter[]> PoolMarkNative = new(PoolCapacity);
    internal static readonly FixedObjectPool<NpgsqlParameter[]> PoolExistsInbox = new(PoolCapacity);
    internal static readonly FixedObjectPool<NpgsqlParameter[]> PoolTryInsertInbox = new(PoolCapacity);
    internal static readonly FixedObjectPool<NpgsqlParameter[]> PoolRescheduleNative = new(PoolCapacity);

    private static readonly string[] ClaimTransportParamNames = BuildClaimTransportNames(16);
    private static readonly Task<bool> CompletedTrueTask = Task.FromResult(true);
    private static readonly Task<bool> CompletedFalseTask = Task.FromResult(false);

    internal static PgSchemaCache GetSchemaCache(string schema)
    {
        var last = Volatile.Read(ref s_lastSchemaCache);
        if (last is not null && string.Equals(last.Schema, schema, StringComparison.Ordinal))
        {
            return last;
        }

        if (schema is null)
        {
            var nullErrors = new List<string>(1);
            PostgreSqlDapperPersistenceProvider.ValidateSchemaNameStatic(null, nullErrors);
            throw new ArgumentException(nullErrors[0], nameof(schema));
        }

        if (SchemaCaches.TryGetValue(schema, out var cached))
        {
            Volatile.Write(ref s_lastSchemaCache, cached);
            return cached;
        }

        var errors = new List<string>(1);
        PostgreSqlDapperPersistenceProvider.ValidateSchemaNameStatic(schema, errors);
        if (errors.Count > 0)
        {
            throw new ArgumentException(errors[0], nameof(schema));
        }

        var created = new PgSchemaCache(schema);
        if (SchemaCaches.Count < MaxCachedSchemas)
        {
            created = SchemaCaches.GetOrAdd(schema, created);
            Volatile.Write(ref s_lastSchemaCache, created);
        }

        return created;
    }

    internal static Task EnqueueSingleDeliveryFastAsync(
        DbConnection connection,
        DbTransaction transaction,
        string schema,
        OutboxMessageRecord message,
        OutboxDeliveryRecord delivery,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken,
        FixedObjectPool<NpgsqlParameter[]>? testPool = null)
    {
        var schemaCache = GetSchemaCache(schema);
        var timeoutSec = ToTimeoutSeconds(commandTimeout);

        DapperSchemaValidation.ValidateOutboxMessage(message);
        DapperSchemaValidation.ValidateOutboxDelivery(delivery);
        cancellationToken.ThrowIfCancellationRequested();

        var isScheduled = delivery.ScheduledNextAttemptAtUtc.HasValue;
        var savepointSeq = DapperGuidGenerator.NextUniqueSavepointSequence();
        var sql = schemaCache.BuildSingleOneSql(savepointSeq, isScheduled);

        DbCommand? cmd = connection.CreateCommand();
        NpgsqlParameter[]? pooled = null;
        FixedObjectPool<NpgsqlParameter[]>? pool = null;
        try
        {
            cmd.CommandText = sql;
            cmd.CommandType = CommandType.Text;
            cmd.Transaction = transaction;
            cmd.CommandTimeout = timeoutSec;

            if (testPool is not null || (connection is NpgsqlConnection && cmd is NpgsqlCommand))
            {
                pool = testPool ?? (isScheduled ? PoolSingleOneScheduled : PoolSingleOneImmediate);
                pooled = pool.TryRent() ?? (isScheduled ? CreateSingleOneScheduledParams() : CreateSingleOneImmediateParams());
                PopulateSingleOneNpgsqlParams(pooled, message, delivery, isScheduled);
                if (cmd is NpgsqlCommand npgCmd)
                {
                    AttachNpgsqlParams(npgCmd, pooled);
                }
                else
                {
                    AttachDbParams(cmd, pooled);
                }
            }
            else
            {
                PopulateSingleOneGenericParams(cmd, message, delivery, isScheduled);
            }

            Task<int> execTask;
            try
            {
                execTask = cmd.ExecuteNonQueryAsync(cancellationToken);
            }
            catch (Exception syncEx)
            {
                var syncCmd = cmd;
                var syncPooled = pooled;
                cmd = null;
                pooled = null;
                return FinishSavepointEnqueueAsync(
                    syncCmd, Task.FromException<int>(syncEx), syncPooled, pool, connection, transaction, savepointSeq, timeoutSec);
            }

            if (execTask.IsCompletedSuccessfully)
            {
                _ = execTask.GetAwaiter().GetResult();
                return Task.CompletedTask;
            }

            var handoffCmd = cmd;
            var handoffPooled = pooled;
            cmd = null;
            pooled = null;
            return FinishSavepointEnqueueAsync(handoffCmd, execTask, handoffPooled, pool, connection, transaction, savepointSeq, timeoutSec);
        }
        finally
        {
            ReleaseAndDispose(ref cmd, ref pooled, pool);
        }
    }

    internal static Task EnqueueSingleZeroFastAsync(
        DbConnection connection,
        DbTransaction transaction,
        PgSchemaCache schemaCache,
        OutboxMessageRecord message,
        int timeoutSec,
        CancellationToken cancellationToken,
        FixedObjectPool<NpgsqlParameter[]>? testPool = null)
    {
        DapperSchemaValidation.ValidateOutboxMessage(message);
        cancellationToken.ThrowIfCancellationRequested();

        var savepointSeq = DapperGuidGenerator.NextUniqueSavepointSequence();
        var sql = schemaCache.BuildSingleZeroSql(savepointSeq);

        DbCommand? cmd = connection.CreateCommand();
        NpgsqlParameter[]? pooled = null;
        FixedObjectPool<NpgsqlParameter[]>? pool = null;
        try
        {
            cmd.CommandText = sql;
            cmd.CommandType = CommandType.Text;
            cmd.Transaction = transaction;
            cmd.CommandTimeout = timeoutSec;

            if (testPool is not null || (connection is NpgsqlConnection && cmd is NpgsqlCommand))
            {
                pool = testPool ?? PoolSingleZero;
                pooled = pool.TryRent() ?? CreateSingleZeroParams();
                PopulateSingleMessageNpgsqlParams(pooled, message);
                if (cmd is NpgsqlCommand npgCmd)
                {
                    AttachNpgsqlParams(npgCmd, pooled);
                }
                else
                {
                    AttachDbParams(cmd, pooled);
                }
            }
            else
            {
                PopulateSingleMessageGenericParams(cmd, message);
            }

            Task<int> execTask;
            try
            {
                execTask = cmd.ExecuteNonQueryAsync(cancellationToken);
            }
            catch (Exception syncEx)
            {
                var syncCmd = cmd;
                var syncPooled = pooled;
                cmd = null;
                pooled = null;
                return FinishSavepointEnqueueAsync(
                    syncCmd, Task.FromException<int>(syncEx), syncPooled, pool, connection, transaction, savepointSeq, timeoutSec);
            }

            if (execTask.IsCompletedSuccessfully)
            {
                _ = execTask.GetAwaiter().GetResult();
                return Task.CompletedTask;
            }

            var handoffCmd = cmd;
            var handoffPooled = pooled;
            cmd = null;
            pooled = null;
            return FinishSavepointEnqueueAsync(handoffCmd, execTask, handoffPooled, pool, connection, transaction, savepointSeq, timeoutSec);
        }
        finally
        {
            ReleaseAndDispose(ref cmd, ref pooled, pool);
        }
    }

    internal static async Task<IReadOnlyList<ClaimedOutboxDelivery>> ClaimAsync(
        DbConnection connection,
        string schema,
        int batchSize,
        TimeSpan leaseDuration,
        IReadOnlyCollection<string> transportNames,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken,
        FixedObjectPool<NpgsqlParameter[]>? testPool = null)
    {
        var schemaCache = GetSchemaCache(schema);
        var timeoutSec = ToTimeoutSeconds(commandTimeout);
        var transports = transportNames as string[] ?? transportNames.ToArray();
        if (transports.Length == 0)
        {
            return [];
        }

        for (var i = 0; i < transports.Length; i++)
        {
            DapperSchemaValidation.ValidateRequiredMaxLength(
                transports[i], DapperSchemaValidation.MaxTransportNameLength, nameof(transportNames));
        }

        var isNative = connection is NpgsqlConnection || testPool is not null;
        var sql = schemaCache.GetClaimSql(isNative, transports.Length);

        var tx = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken).ConfigureAwait(false);
        await using (tx.ConfigureAwait(false))
        {
            DbCommand? cmd = connection.CreateCommand();
            NpgsqlParameter[]? pooled = null;
            FixedObjectPool<NpgsqlParameter[]>? pool = null;
            try
            {
                cmd.CommandText = sql;
                cmd.CommandType = CommandType.Text;
                cmd.Transaction = tx;
                cmd.CommandTimeout = timeoutSec;

                if (testPool is not null || (connection is NpgsqlConnection && cmd is NpgsqlCommand))
                {
                    pool = testPool ?? PoolClaimNative;
                    pooled = pool.TryRent() ?? CreateClaimNativeParams();
                    pooled[0].Value = batchSize;
                    pooled[1].Value = leaseDuration <= TimeSpan.Zero ? TimeSpan.Zero : leaseDuration;
                    pooled[2].Value = transports;
                    if (cmd is NpgsqlCommand npgCmd)
                    {
                        AttachNpgsqlParams(npgCmd, pooled);
                    }
                    else
                    {
                        AttachDbParams(cmd, pooled);
                    }
                }
                else
                {
                    AddDbParam(cmd, "@batchSize", DbType.Int32, batchSize);
                    AddWrappedIntervalDbParam(cmd, "@leaseDuration", leaseDuration);
                    for (var i = 0; i < transports.Length; i++)
                    {
                        AddDbParam(cmd, GetClaimTransportParamName(i), DbType.String, transports[i]);
                    }
                }

                var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                await using (reader.ConfigureAwait(false))
                {
                    var claimed = await DapperAdoReaderHelpers.ReadClaimedDeliveriesAsync(reader, cancellationToken).ConfigureAwait(false);
                    await reader.DisposeAsync().ConfigureAwait(false);
                    await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
                    return claimed;
                }
            }
            finally
            {
                ReleaseAndDispose(ref cmd, ref pooled, pool);
            }
        }
    }

    internal static async Task<IReadOnlyList<Guid>> MarkPublishedBatchAsync(
        DbConnection connection,
        string schema,
        IReadOnlyList<OutboxLeaseRef> deliveries,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken,
        FixedObjectPool<NpgsqlParameter[]>? testPool = null)
    {
        var schemaCache = GetSchemaCache(schema);
        var timeoutSec = ToTimeoutSeconds(commandTimeout);
        var isNative = connection is NpgsqlConnection || testPool is not null;
        List<Guid>? lost = null;

        for (var offset = 0; offset < deliveries.Count; offset += 500)
        {
            var chunkCount = Math.Min(500, deliveries.Count - offset);
            DbCommand? cmd = connection.CreateCommand();
            NpgsqlParameter[]? pooled = null;
            FixedObjectPool<NpgsqlParameter[]>? pool = null;
            try
            {
                cmd.CommandType = CommandType.Text;
                cmd.CommandTimeout = timeoutSec;

                if (testPool is not null || (connection is NpgsqlConnection && cmd is NpgsqlCommand))
                {
                    cmd.CommandText = schemaCache.MarkPublishedNativeSql;
                    var ids = new Guid[chunkCount];
                    var tokens = new Guid[chunkCount];
                    for (var i = 0; i < chunkCount; i++)
                    {
                        var item = deliveries[offset + i];
                        ids[i] = item.DeliveryId;
                        tokens[i] = item.LeaseToken;
                    }

                    pool = testPool ?? PoolMarkNative;
                    pooled = pool.TryRent() ?? CreateMarkNativeParams();
                    pooled[0].Value = ids;
                    pooled[1].Value = tokens;
                    if (cmd is NpgsqlCommand npgCmd)
                    {
                        AttachNpgsqlParams(npgCmd, pooled);
                    }
                    else
                    {
                        AttachDbParams(cmd, pooled);
                    }
                }
                else
                {
                    var bucketIdx = SelectMarkBucketIndex(chunkCount, out var bucket);
                    cmd.CommandText = schemaCache.GetMarkWrappedSql(bucketIdx, bucket);
                    var idNames = PostgreSqlDapperPersistenceProvider.MarkIdNames;
                    var tokNames = PostgreSqlDapperPersistenceProvider.MarkTokenNames;
                    for (var i = 0; i < bucket; i++)
                    {
                        if (i < chunkCount)
                        {
                            var item = deliveries[offset + i];
                            AddDbParam(cmd, idNames[i], DbType.Guid, item.DeliveryId);
                            AddDbParam(cmd, tokNames[i], DbType.Guid, item.LeaseToken);
                        }
                        else
                        {
                            AddDbParam(cmd, idNames[i], DbType.Guid, Guid.Empty);
                            AddDbParam(cmd, tokNames[i], DbType.Guid, Guid.Empty);
                        }
                    }
                }

                var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                await using (reader.ConfigureAwait(false))
                {
                    lost = await DapperAdoReaderHelpers.CollectLostIdsFromReaderAsync(
                        reader, deliveries, offset, chunkCount, lost, cancellationToken).ConfigureAwait(false);
                }
            }
            finally
            {
                ReleaseAndDispose(ref cmd, ref pooled, pool);
            }
        }

        return lost is null ? [] : lost;
    }

    internal static Task<bool> ExistsInboxAsync(
        DbConnection connection,
        DbTransaction? transaction,
        string schema,
        string consumerName,
        string transportName,
        string messageId,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken,
        FixedObjectPool<NpgsqlParameter[]>? testPool = null)
    {
        DapperSchemaValidation.ValidateRequiredMaxLength(consumerName, DapperSchemaValidation.MaxConsumerNameLength, nameof(consumerName));
        DapperSchemaValidation.ValidateRequiredMaxLength(transportName, DapperSchemaValidation.MaxTransportNameLength, nameof(transportName));
        DapperSchemaValidation.ValidateRequiredMaxLength(messageId, DapperSchemaValidation.MaxMessageIdLength, nameof(messageId));
        var schemaCache = GetSchemaCache(schema);
        var timeoutSec = ToTimeoutSeconds(commandTimeout);

        DbCommand? cmd = connection.CreateCommand();
        NpgsqlParameter[]? pooled = null;
        FixedObjectPool<NpgsqlParameter[]>? pool = null;
        try
        {
            cmd.CommandText = schemaCache.ExistsInboxSql;
            cmd.CommandType = CommandType.Text;
            cmd.Transaction = transaction;
            cmd.CommandTimeout = timeoutSec;

            if (testPool is not null || (connection is NpgsqlConnection && cmd is NpgsqlCommand))
            {
                pool = testPool ?? PoolExistsInbox;
                pooled = pool.TryRent() ?? CreateExistsInboxParams();
                pooled[0].Value = consumerName;
                pooled[1].Value = transportName;
                pooled[2].Value = messageId;
                if (cmd is NpgsqlCommand npgCmd)
                {
                    AttachNpgsqlParams(npgCmd, pooled);
                }
                else
                {
                    AttachDbParams(cmd, pooled);
                }
            }
            else
            {
                AddDbParam(cmd, "@consumerName", DbType.String, consumerName);
                AddDbParam(cmd, "@transportName", DbType.String, transportName);
                AddDbParam(cmd, "@messageId", DbType.String, messageId);
            }

            var scalarTask = cmd.ExecuteScalarAsync(cancellationToken);
            if (scalarTask.IsCompletedSuccessfully)
            {
                var result = scalarTask.GetAwaiter().GetResult();
                return result is not null && result != DBNull.Value ? CompletedTrueTask : CompletedFalseTask;
            }

            var handoffCmd = cmd;
            var handoffPooled = pooled;
            cmd = null;
            pooled = null;
            return FinishScalarBoolAsync(handoffCmd, scalarTask, handoffPooled, pool);
        }
        finally
        {
            ReleaseAndDispose(ref cmd, ref pooled, pool);
        }
    }

    internal static Task<bool> TryInsertInboxFirstAsync(
        DbConnection connection,
        DbTransaction transaction,
        string schema,
        InboxInsertRecord record,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken,
        FixedObjectPool<NpgsqlParameter[]>? testPool = null)
    {
        DapperSchemaValidation.ValidateRequiredMaxLength(record.ConsumerName, DapperSchemaValidation.MaxConsumerNameLength, nameof(record.ConsumerName));
        DapperSchemaValidation.ValidateRequiredMaxLength(record.TransportName, DapperSchemaValidation.MaxTransportNameLength, nameof(record.TransportName));
        DapperSchemaValidation.ValidateRequiredMaxLength(record.MessageId, DapperSchemaValidation.MaxMessageIdLength, nameof(record.MessageId));
        DapperSchemaValidation.ValidateRequiredMaxLength(record.MessageType, DapperSchemaValidation.MaxMessageTypeLength, nameof(record.MessageType));
        var schemaCache = GetSchemaCache(schema);
        var timeoutSec = ToTimeoutSeconds(commandTimeout);

        DbCommand? cmd = connection.CreateCommand();
        NpgsqlParameter[]? pooled = null;
        FixedObjectPool<NpgsqlParameter[]>? pool = null;
        try
        {
            cmd.CommandText = schemaCache.TryInsertInboxFirstSql;
            cmd.CommandType = CommandType.Text;
            cmd.Transaction = transaction;
            cmd.CommandTimeout = timeoutSec;

            if (testPool is not null || (connection is NpgsqlConnection && cmd is NpgsqlCommand))
            {
                pool = testPool ?? PoolTryInsertInbox;
                pooled = pool.TryRent() ?? CreateTryInsertInboxParams();
                pooled[0].Value = record.ConsumerName;
                pooled[1].Value = record.TransportName;
                pooled[2].Value = record.MessageId;
                pooled[3].Value = record.MessageType;
                pooled[4].Value = DapperEnvelopeMapper.EnsureUtc(record.ProcessedAtUtc);
                if (cmd is NpgsqlCommand npgCmd)
                {
                    AttachNpgsqlParams(npgCmd, pooled);
                }
                else
                {
                    AttachDbParams(cmd, pooled);
                }
            }
            else
            {
                AddDbParam(cmd, "@consumerName", DbType.String, record.ConsumerName);
                AddDbParam(cmd, "@transportName", DbType.String, record.TransportName);
                AddDbParam(cmd, "@messageId", DbType.String, record.MessageId);
                AddDbParam(cmd, "@messageType", DbType.String, record.MessageType);
                AddDbParam(cmd, "@processedAtUtc", DbType.DateTime, DapperEnvelopeMapper.EnsureUtc(record.ProcessedAtUtc));
            }

            Task<object?> scalarTask;
            try
            {
                scalarTask = cmd.ExecuteScalarAsync(cancellationToken);
            }
            catch (PostgresException ex) when (ex.SqlState == "23505"
                && string.Equals(ex.ConstraintName, "PK_InboxMessages", StringComparison.Ordinal))
            {
                return CompletedFalseTask;
            }

            if (scalarTask.IsCompletedSuccessfully)
            {
                var result = scalarTask.GetAwaiter().GetResult();
                return result is not null && result != DBNull.Value ? CompletedTrueTask : CompletedFalseTask;
            }

            var handoffCmd = cmd;
            var handoffPooled = pooled;
            cmd = null;
            pooled = null;
            return FinishTryInsertInboxAsync(handoffCmd, scalarTask, handoffPooled, pool);
        }
        finally
        {
            ReleaseAndDispose(ref cmd, ref pooled, pool);
        }
    }

    internal static Task<bool> RescheduleAsync(
        DbConnection connection,
        string schema,
        Guid deliveryId,
        Guid leaseToken,
        TimeSpan delay,
        string error,
        TimeSpan commandTimeout,
        CancellationToken cancellationToken,
        FixedObjectPool<NpgsqlParameter[]>? testPool = null)
    {
        var schemaCache = GetSchemaCache(schema);
        var timeoutSec = ToTimeoutSeconds(commandTimeout);
        var truncatedError = DapperEnvelopeMapper.TruncateError(error);
        var isNative = connection is NpgsqlConnection || testPool is not null;

        DbCommand? cmd = connection.CreateCommand();
        NpgsqlParameter[]? pooled = null;
        FixedObjectPool<NpgsqlParameter[]>? pool = null;
        try
        {
            cmd.CommandText = isNative ? schemaCache.RescheduleNativeSql : schemaCache.RescheduleWrappedSql;
            cmd.CommandType = CommandType.Text;
            cmd.CommandTimeout = timeoutSec;

            if (testPool is not null || (connection is NpgsqlConnection && cmd is NpgsqlCommand))
            {
                pool = testPool ?? PoolRescheduleNative;
                pooled = pool.TryRent() ?? CreateRescheduleNativeParams();
                pooled[0].Value = deliveryId;
                pooled[1].Value = leaseToken;
                pooled[2].Value = truncatedError;
                pooled[3].Value = delay <= TimeSpan.Zero ? TimeSpan.Zero : delay;
                if (cmd is NpgsqlCommand npgCmd)
                {
                    AttachNpgsqlParams(npgCmd, pooled);
                }
                else
                {
                    AttachDbParams(cmd, pooled);
                }
            }
            else
            {
                AddDbParam(cmd, "@id", DbType.Guid, deliveryId);
                AddDbParam(cmd, "@leaseToken", DbType.Guid, leaseToken);
                AddDbParam(cmd, "@error", DbType.String, truncatedError);
                AddWrappedIntervalDbParam(cmd, "@delay", delay);
            }

            var execTask = cmd.ExecuteNonQueryAsync(cancellationToken);
            if (execTask.IsCompletedSuccessfully)
            {
                var rows = execTask.GetAwaiter().GetResult();
                return rows == 1 ? CompletedTrueTask : CompletedFalseTask;
            }

            var handoffCmd = cmd;
            var handoffPooled = pooled;
            cmd = null;
            pooled = null;
            return FinishNonQueryRowsEq1Async(handoffCmd, execTask, handoffPooled, pool);
        }
        finally
        {
            ReleaseAndDispose(ref cmd, ref pooled, pool);
        }
    }

    internal static async Task<bool> IsTransactionAbortedRawAsync(
        DbConnection connection,
        DbTransaction transaction,
        int timeoutSec)
    {
        try
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = "SELECT 1;";
            cmd.CommandType = CommandType.Text;
            cmd.Transaction = transaction;
            cmd.CommandTimeout = timeoutSec;
            _ = await cmd.ExecuteScalarAsync(CancellationToken.None).ConfigureAwait(false);
            return false;
        }
        catch (PostgresException ex) when (string.Equals(ex.SqlState, "25P02", StringComparison.Ordinal))
        {
            return true;
        }
        catch
        {
            return false;
        }
    }

    private static async Task FinishSavepointEnqueueAsync(
        DbCommand cmd,
        Task<int> execTask,
        NpgsqlParameter[]? pooled,
        FixedObjectPool<NpgsqlParameter[]>? pool,
        DbConnection connection,
        DbTransaction transaction,
        long savepointSeq,
        int timeoutSec)
    {
        DbCommand? localCmd = cmd;
        NpgsqlParameter[]? localPooled = pooled;
        try
        {
            _ = await execTask.ConfigureAwait(false);
        }
        catch (Exception ex) when (ex is OperationCanceledException && !ContainsPostgresException(ex))
        {
            if (await IsTransactionAbortedRawAsync(connection, transaction, timeoutSec).ConfigureAwait(false))
            {
                await TryRollbackSavepointAsync(connection, transaction, savepointSeq, timeoutSec).ConfigureAwait(false);
            }

            throw;
        }
        catch
        {
            await TryRollbackSavepointAsync(connection, transaction, savepointSeq, timeoutSec).ConfigureAwait(false);
            throw;
        }
        finally
        {
            ReleaseAndDispose(ref localCmd, ref localPooled, pool);
        }
    }

    private static async Task TryRollbackSavepointAsync(
        DbConnection connection,
        DbTransaction transaction,
        long savepointSeq,
        int timeoutSec)
    {
        try
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = BuildRollbackSql(savepointSeq);
            cmd.CommandType = CommandType.Text;
            cmd.Transaction = transaction;
            cmd.CommandTimeout = timeoutSec;
            _ = await cmd.ExecuteNonQueryAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch
        {
            // Best-effort savepoint rollback; let original exception propagate.
        }
    }

    private static string BuildRollbackSql(long seq) =>
        string.Create(103, seq, static (span, s) =>
        {
            "ROLLBACK TO SAVEPOINT ".CopyTo(span);
            DapperGuidGenerator.WriteSavepointName(span.Slice(22, DapperGuidGenerator.SavepointNameLength), s);
            "; RELEASE SAVEPOINT ".CopyTo(span[52..]);
            DapperGuidGenerator.WriteSavepointName(span.Slice(72, DapperGuidGenerator.SavepointNameLength), s);
            span[102] = ';';
        });

    private static bool ContainsPostgresException(Exception ex)
    {
        for (Exception? current = ex; current is not null; current = current.InnerException)
        {
            if (current is PostgresException)
            {
                return true;
            }
        }

        return false;
    }

    private static async Task<bool> FinishScalarBoolAsync(
        DbCommand cmd,
        Task<object?> scalarTask,
        NpgsqlParameter[]? pooled,
        FixedObjectPool<NpgsqlParameter[]>? pool)
    {
        DbCommand? localCmd = cmd;
        NpgsqlParameter[]? localPooled = pooled;
        try
        {
            var result = await scalarTask.ConfigureAwait(false);
            return result is not null && result != DBNull.Value;
        }
        finally
        {
            ReleaseAndDispose(ref localCmd, ref localPooled, pool);
        }
    }

    private static async Task<bool> FinishTryInsertInboxAsync(
        DbCommand cmd,
        Task<object?> scalarTask,
        NpgsqlParameter[]? pooled,
        FixedObjectPool<NpgsqlParameter[]>? pool)
    {
        DbCommand? localCmd = cmd;
        NpgsqlParameter[]? localPooled = pooled;
        try
        {
            var result = await scalarTask.ConfigureAwait(false);
            return result is not null && result != DBNull.Value;
        }
        catch (PostgresException ex) when (ex.SqlState == "23505"
            && string.Equals(ex.ConstraintName, "PK_InboxMessages", StringComparison.Ordinal))
        {
            return false;
        }
        finally
        {
            ReleaseAndDispose(ref localCmd, ref localPooled, pool);
        }
    }

    private static async Task<bool> FinishNonQueryRowsEq1Async(
        DbCommand cmd,
        Task<int> execTask,
        NpgsqlParameter[]? pooled,
        FixedObjectPool<NpgsqlParameter[]>? pool)
    {
        DbCommand? localCmd = cmd;
        NpgsqlParameter[]? localPooled = pooled;
        try
        {
            return await execTask.ConfigureAwait(false) == 1;
        }
        finally
        {
            ReleaseAndDispose(ref localCmd, ref localPooled, pool);
        }
    }

    private static void ReleaseAndDispose(
        ref DbCommand? cmd,
        ref NpgsqlParameter[]? pooled,
        FixedObjectPool<NpgsqlParameter[]>? pool)
    {
        var localCmd = cmd;
        var localPooled = pooled;
        cmd = null;
        pooled = null;
        if (localCmd is null)
        {
            return;
        }

        try
        {
            ReleasePooledParams(localCmd, localPooled, pool);
        }
        finally
        {
            localCmd.Dispose();
        }
    }

    internal static void ReleasePooledParams(
        DbCommand cmd,
        NpgsqlParameter[]? pooled,
        FixedObjectPool<NpgsqlParameter[]>? pool)
    {
        if (pooled is null || pool is null)
        {
            return;
        }

        cmd.Parameters.Clear();
        for (var i = 0; i < pooled.Length; i++)
        {
            pooled[i].Value = DBNull.Value;
        }

        pool.Return(pooled);
    }

    private static void AttachNpgsqlParams(NpgsqlCommand npgCmd, NpgsqlParameter[] pooled)
    {
        var collection = npgCmd.Parameters;
        for (var i = 0; i < pooled.Length; i++)
        {
            collection.Add(pooled[i]);
        }
    }

    private static void AttachDbParams(DbCommand cmd, NpgsqlParameter[] pooled)
    {
        var collection = cmd.Parameters;
        for (var i = 0; i < pooled.Length; i++)
        {
            collection.Add(pooled[i]);
        }
    }

    internal static NpgsqlParameter[] CreateSingleZeroParams()
    {
        var arr = new NpgsqlParameter[13];
        InitMessageNpgsqlParams(arr);
        return arr;
    }

    internal static NpgsqlParameter[] CreateSingleOneImmediateParams()
    {
        var arr = new NpgsqlParameter[19];
        InitMessageNpgsqlParams(arr);
        InitDeliveryOneNpgsqlParams(arr, 13, scheduled: false);
        return arr;
    }

    internal static NpgsqlParameter[] CreateSingleOneScheduledParams()
    {
        var arr = new NpgsqlParameter[20];
        InitMessageNpgsqlParams(arr);
        InitDeliveryOneNpgsqlParams(arr, 13, scheduled: true);
        return arr;
    }

    private static void InitMessageNpgsqlParams(NpgsqlParameter[] arr)
    {
        arr[0] = new NpgsqlParameter("@Id", NpgsqlDbType.Uuid);
        arr[1] = new NpgsqlParameter("@MessageId", NpgsqlDbType.Text);
        arr[2] = new NpgsqlParameter("@MessageType", NpgsqlDbType.Text);
        arr[3] = new NpgsqlParameter("@SchemaVersion", NpgsqlDbType.Integer);
        arr[4] = new NpgsqlParameter("@ContentType", NpgsqlDbType.Text);
        arr[5] = new NpgsqlParameter("@Payload", NpgsqlDbType.Text);
        arr[6] = new NpgsqlParameter("@Headers", NpgsqlDbType.Text);
        arr[7] = new NpgsqlParameter("@CreatedAtUtc", NpgsqlDbType.TimestampTz);
        arr[8] = new NpgsqlParameter("@CorrelationId", NpgsqlDbType.Text);
        arr[9] = new NpgsqlParameter("@CausationId", NpgsqlDbType.Text);
        arr[10] = new NpgsqlParameter("@TraceParent", NpgsqlDbType.Text);
        arr[11] = new NpgsqlParameter("@TenantId", NpgsqlDbType.Text);
        arr[12] = new NpgsqlParameter("@PartitionKey", NpgsqlDbType.Text);
    }

    private static void InitDeliveryOneNpgsqlParams(NpgsqlParameter[] arr, int offset, bool scheduled)
    {
        arr[offset + 0] = new NpgsqlParameter("@did0", NpgsqlDbType.Uuid);
        arr[offset + 1] = new NpgsqlParameter("@tn0", NpgsqlDbType.Text);
        arr[offset + 2] = new NpgsqlParameter("@dst0", NpgsqlDbType.Text);
        arr[offset + 3] = new NpgsqlParameter("@rk0", NpgsqlDbType.Text);
        arr[offset + 4] = new NpgsqlParameter("@st0", NpgsqlDbType.Smallint);
        arr[offset + 5] = new NpgsqlParameter("@ac0", NpgsqlDbType.Integer);
        if (scheduled)
        {
            arr[offset + 6] = new NpgsqlParameter("@na0", NpgsqlDbType.TimestampTz);
        }
    }

    internal static void PopulateSingleOneNpgsqlParams(
        NpgsqlParameter[] arr,
        OutboxMessageRecord message,
        OutboxDeliveryRecord delivery,
        bool isScheduled)
    {
        PopulateSingleMessageNpgsqlParams(arr, message);
        arr[13].Value = delivery.Id;
        arr[14].Value = delivery.TransportName;
        arr[15].Value = delivery.Destination;
        arr[16].Value = (object?)delivery.RoutingKey ?? DBNull.Value;
        arr[17].Value = (short)delivery.Status;
        arr[18].Value = delivery.AttemptCount;
        if (isScheduled)
        {
            arr[19].Value = DapperEnvelopeMapper.EnsureUtc(delivery.ScheduledNextAttemptAtUtc!.Value);
        }
    }

    internal static void PopulateSingleMessageNpgsqlParams(NpgsqlParameter[] arr, OutboxMessageRecord m)
    {
        arr[0].Value = m.Id;
        arr[1].Value = m.MessageId;
        arr[2].Value = m.MessageType;
        arr[3].Value = m.SchemaVersion;
        arr[4].Value = m.ContentType;
        arr[5].Value = m.PayloadText;
        arr[6].Value = m.HeadersJson;
        arr[7].Value = DapperEnvelopeMapper.EnsureUtc(m.CreatedAtUtc);
        arr[8].Value = (object?)m.CorrelationId ?? DBNull.Value;
        arr[9].Value = (object?)m.CausationId ?? DBNull.Value;
        arr[10].Value = (object?)m.TraceParent ?? DBNull.Value;
        arr[11].Value = (object?)m.TenantId ?? DBNull.Value;
        arr[12].Value = (object?)m.PartitionKey ?? DBNull.Value;
    }

    private static void PopulateSingleOneGenericParams(
        DbCommand cmd,
        OutboxMessageRecord message,
        OutboxDeliveryRecord delivery,
        bool isScheduled)
    {
        PopulateSingleMessageGenericParams(cmd, message);
        AddDbParam(cmd, "@did0", DbType.Guid, delivery.Id);
        AddDbParam(cmd, "@tn0", DbType.String, delivery.TransportName);
        AddDbParam(cmd, "@dst0", DbType.String, delivery.Destination);
        AddDbParam(cmd, "@rk0", DbType.String, (object?)delivery.RoutingKey ?? DBNull.Value);
        AddDbParam(cmd, "@st0", DbType.Int16, (short)delivery.Status);
        AddDbParam(cmd, "@ac0", DbType.Int32, delivery.AttemptCount);
        if (isScheduled)
        {
            AddDbParam(cmd, "@na0", DbType.DateTime, DapperEnvelopeMapper.EnsureUtc(delivery.ScheduledNextAttemptAtUtc!.Value));
        }
    }

    private static void PopulateSingleMessageGenericParams(DbCommand cmd, OutboxMessageRecord m)
    {
        AddDbParam(cmd, "@Id", DbType.Guid, m.Id);
        AddDbParam(cmd, "@MessageId", DbType.String, m.MessageId);
        AddDbParam(cmd, "@MessageType", DbType.String, m.MessageType);
        AddDbParam(cmd, "@SchemaVersion", DbType.Int32, m.SchemaVersion);
        AddDbParam(cmd, "@ContentType", DbType.String, m.ContentType);
        AddDbParam(cmd, "@Payload", DbType.String, m.PayloadText);
        AddDbParam(cmd, "@Headers", DbType.String, m.HeadersJson);
        AddDbParam(cmd, "@CreatedAtUtc", DbType.DateTime, DapperEnvelopeMapper.EnsureUtc(m.CreatedAtUtc));
        AddDbParam(cmd, "@CorrelationId", DbType.String, (object?)m.CorrelationId ?? DBNull.Value);
        AddDbParam(cmd, "@CausationId", DbType.String, (object?)m.CausationId ?? DBNull.Value);
        AddDbParam(cmd, "@TraceParent", DbType.String, (object?)m.TraceParent ?? DBNull.Value);
        AddDbParam(cmd, "@TenantId", DbType.String, (object?)m.TenantId ?? DBNull.Value);
        AddDbParam(cmd, "@PartitionKey", DbType.String, (object?)m.PartitionKey ?? DBNull.Value);
    }

    internal static NpgsqlParameter[] CreateClaimNativeParams() =>
    [
        new("@batchSize", NpgsqlDbType.Integer),
        new("@leaseDuration", NpgsqlDbType.Interval),
        new("@transports", NpgsqlDbType.Array | NpgsqlDbType.Text),
    ];

    internal static NpgsqlParameter[] CreateMarkNativeParams() =>
    [
        new("@ids", NpgsqlDbType.Array | NpgsqlDbType.Uuid),
        new("@tokens", NpgsqlDbType.Array | NpgsqlDbType.Uuid),
    ];

    internal static NpgsqlParameter[] CreateExistsInboxParams() =>
    [
        new("@consumerName", NpgsqlDbType.Text),
        new("@transportName", NpgsqlDbType.Text),
        new("@messageId", NpgsqlDbType.Text),
    ];

    internal static NpgsqlParameter[] CreateTryInsertInboxParams() =>
    [
        new("@consumerName", NpgsqlDbType.Text),
        new("@transportName", NpgsqlDbType.Text),
        new("@messageId", NpgsqlDbType.Text),
        new("@messageType", NpgsqlDbType.Text),
        new("@processedAtUtc", NpgsqlDbType.TimestampTz),
    ];

    internal static NpgsqlParameter[] CreateRescheduleNativeParams() =>
    [
        new("@id", NpgsqlDbType.Uuid),
        new("@leaseToken", NpgsqlDbType.Uuid),
        new("@error", NpgsqlDbType.Text),
        new("@delay", NpgsqlDbType.Interval),
    ];

    private static void AddDbParam(DbCommand cmd, string name, DbType dbType, object value)
    {
        var p = cmd.CreateParameter();
        p.ParameterName = name;
        p.DbType = dbType;
        p.Value = value;
        cmd.Parameters.Add(p);
    }

    private static void AddWrappedIntervalDbParam(DbCommand cmd, string paramName, TimeSpan duration)
    {
        string formatted;
        if (duration <= TimeSpan.Zero)
        {
            formatted = "00:00:00";
        }
        else
        {
            var microseconds = (long)((duration.Ticks % TimeSpan.TicksPerSecond) / 10L);
            formatted = string.Create(
                CultureInfo.InvariantCulture,
                $"{duration.Days} days {duration.Hours:00}:{duration.Minutes:00}:{duration.Seconds:00}.{microseconds:000000}");
        }

        AddDbParam(cmd, paramName, DbType.String, formatted);
    }

    private static int SelectMarkBucketIndex(int count, out int bucket)
    {
        if (count <= 8) { bucket = 8; return 0; }
        if (count <= 32) { bucket = 32; return 1; }
        if (count <= 128) { bucket = 128; return 2; }
        bucket = 500;
        return 3;
    }

    private static string GetClaimTransportParamName(int index) =>
        index < ClaimTransportParamNames.Length
            ? ClaimTransportParamNames[index]
            : string.Create(CultureInfo.InvariantCulture, $"@t{index}");

    private static string[] BuildClaimTransportNames(int count)
    {
        var arr = new string[count];
        for (var i = 0; i < count; i++)
        {
            arr[i] = "@t" + i.ToString(CultureInfo.InvariantCulture);
        }

        return arr;
    }

    private static int ToTimeoutSeconds(TimeSpan timeout) =>
        Math.Max(1, (int)Math.Ceiling(timeout.TotalSeconds));

    internal sealed class PgSchemaCache
    {
        public readonly string Schema;
        public readonly string QuotedSchema;
        public readonly string ExistsInboxSql;
        public readonly string TryInsertInboxFirstSql;
        public readonly string RescheduleNativeSql;
        public readonly string RescheduleWrappedSql;
        public readonly string ClaimNativeSql;
        public readonly string MarkPublishedNativeSql;

        private const string SavepointPrefix = "SAVEPOINT ";

        private readonly string _singleZeroMiddle;
        private readonly string _singleOneImmediateMiddle;
        private readonly string _singleOneScheduledMiddle;
        private readonly string?[] _claimWrappedSqlByCount = new string?[ClaimCachedTransportMax];
        private readonly string?[] _markWrappedBucketSql = new string?[4];

        public PgSchemaCache(string schema)
        {
            Schema = schema;
            QuotedSchema = $"\"{schema.Replace("\"", "\"\"", StringComparison.Ordinal)}\"";
            _singleZeroMiddle = $"; INSERT INTO {QuotedSchema}.\"OutboxMessages\" (\"Id\", \"MessageId\", \"MessageType\", \"SchemaVersion\", \"ContentType\", \"Payload\", \"Headers\", \"CreatedAtUtc\", \"CorrelationId\", \"CausationId\", \"TraceParent\", \"TenantId\", \"PartitionKey\") VALUES (@Id, @MessageId, @MessageType, @SchemaVersion, @ContentType, @Payload, @Headers, @CreatedAtUtc, @CorrelationId, @CausationId, @TraceParent, @TenantId, @PartitionKey); RELEASE SAVEPOINT ";
            _singleOneImmediateMiddle = BuildSingleOneMiddleSql(QuotedSchema, scheduled: false);
            _singleOneScheduledMiddle = BuildSingleOneMiddleSql(QuotedSchema, scheduled: true);
            ExistsInboxSql = $"""
                SELECT 1
                FROM {QuotedSchema}."InboxMessages"
                WHERE "ConsumerName" = @consumerName
                  AND "TransportName" = @transportName
                  AND "MessageId" = @messageId
                LIMIT 1;
                """;
            TryInsertInboxFirstSql = $"""
                INSERT INTO {QuotedSchema}."InboxMessages"
                    ("ConsumerName", "TransportName", "MessageId", "MessageType", "ProcessedAtUtc")
                VALUES
                    (@consumerName, @transportName, @messageId, @messageType, @processedAtUtc)
                ON CONFLICT ("ConsumerName", "TransportName", "MessageId") DO NOTHING
                RETURNING 1;
                """;
            RescheduleNativeSql = $"""
                UPDATE {QuotedSchema}."OutboxDeliveries"
                SET "Status" = 0,
                    "NextAttemptAtUtc" = now() + @delay,
                    "LeaseToken" = NULL,
                    "LeaseUntilUtc" = NULL,
                    "LastError" = @error
                WHERE "Id" = @id AND "LeaseToken" = @leaseToken AND "Status" = 1;
                """;
            RescheduleWrappedSql = $"""
                UPDATE {QuotedSchema}."OutboxDeliveries"
                SET "Status" = 0,
                    "NextAttemptAtUtc" = now() + CAST(@delay AS interval),
                    "LeaseToken" = NULL,
                    "LeaseUntilUtc" = NULL,
                    "LastError" = @error
                WHERE "Id" = @id AND "LeaseToken" = @leaseToken AND "Status" = 1;
                """;
            ClaimNativeSql = BuildClaimSql(QuotedSchema, "d.\"TransportName\" = ANY(@transports)", "@leaseDuration");
            MarkPublishedNativeSql = $"""
                UPDATE {QuotedSchema}."OutboxDeliveries" AS d
                SET "Status" = 2,
                    "PublishedAtUtc" = now(),
                    "LeaseToken" = NULL,
                    "LeaseUntilUtc" = NULL,
                    "LastError" = NULL
                FROM unnest(@ids, @tokens) AS v(id, token)
                WHERE d."Id" = v.id
                  AND d."LeaseToken" = v.token
                  AND d."Status" = 1
                  AND v.id <> '00000000-0000-0000-0000-000000000000'
                  AND v.token <> '00000000-0000-0000-0000-000000000000'
                RETURNING d."Id";
                """;
        }

        public string BuildSingleZeroSql(long seq) =>
            BuildSavepointWrappedSql(_singleZeroMiddle, seq);

        public string BuildSingleOneSql(long seq, bool scheduled) =>
            BuildSavepointWrappedSql(scheduled ? _singleOneScheduledMiddle : _singleOneImmediateMiddle, seq);

        private static string BuildSavepointWrappedSql(string middle, long seq) =>
            string.Create(71 + middle.Length, (middle, seq), static (span, state) =>
            {
                SavepointPrefix.CopyTo(span);
                DapperGuidGenerator.WriteSavepointName(span.Slice(10, DapperGuidGenerator.SavepointNameLength), state.seq);
                state.middle.CopyTo(span[40..]);
                var tailStart = 40 + state.middle.Length;
                DapperGuidGenerator.WriteSavepointName(span.Slice(tailStart, DapperGuidGenerator.SavepointNameLength), state.seq);
                span[tailStart + DapperGuidGenerator.SavepointNameLength] = ';';
            });

        private static string BuildSingleOneMiddleSql(string quotedSchema, bool scheduled)
        {
            var sb = new StringBuilder(1024);
            sb.Append("; WITH ins_msg AS (INSERT INTO ").Append(quotedSchema).Append(".\"OutboxMessages\" ")
                .Append("(\"Id\", \"MessageId\", \"MessageType\", \"SchemaVersion\", \"ContentType\", \"Payload\", \"Headers\", \"CreatedAtUtc\", \"CorrelationId\", \"CausationId\", \"TraceParent\", \"TenantId\", \"PartitionKey\") ")
                .Append("VALUES (@Id, @MessageId, @MessageType, @SchemaVersion, @ContentType, @Payload, @Headers, @CreatedAtUtc, @CorrelationId, @CausationId, @TraceParent, @TenantId, @PartitionKey) RETURNING \"Id\") ")
                .Append("INSERT INTO ").Append(quotedSchema).Append(".\"OutboxDeliveries\" ")
                .Append("(\"Id\", \"OutboxMessageId\", \"TransportName\", \"Destination\", \"RoutingKey\", \"Status\", \"AttemptCount\"");
            if (scheduled)
            {
                sb.Append(", \"NextAttemptAtUtc\"");
            }

            sb.Append(") SELECT v.did, ins_msg.\"Id\", v.tn, v.dst, v.rk, v.st, v.ac");
            if (scheduled)
            {
                sb.Append(", COALESCE(v.na, now())");
            }

            sb.Append(" FROM (VALUES (0,@did0,@tn0,@dst0,@rk0,@st0,@ac0");
            if (scheduled)
            {
                sb.Append(",@na0");
            }

            sb.Append(")) AS v(ord, did, tn, dst, rk, st, ac");
            if (scheduled)
            {
                sb.Append(", na");
            }

            sb.Append(") CROSS JOIN ins_msg ORDER BY v.ord; RELEASE SAVEPOINT ");
            return sb.ToString();
        }

        public string GetClaimSql(bool isNative, int transportCount)
        {
            if (isNative)
            {
                return ClaimNativeSql;
            }

            if (transportCount <= ClaimCachedTransportMax)
            {
                var idx = transportCount - 1;
                var cached = Volatile.Read(ref _claimWrappedSqlByCount[idx]);
                if (cached is not null)
                {
                    return cached;
                }

                var created = BuildWrappedClaimSql(QuotedSchema, transportCount);
                return Interlocked.CompareExchange(ref _claimWrappedSqlByCount[idx], created, null) ?? created;
            }

            return BuildWrappedClaimSql(QuotedSchema, transportCount);
        }

        public string GetMarkWrappedSql(int bucketIndex, int bucketSize)
        {
            var cached = Volatile.Read(ref _markWrappedBucketSql[bucketIndex]);
            if (cached is not null)
            {
                return cached;
            }

            var created = BuildMarkWrappedSql(QuotedSchema, bucketSize);
            return Interlocked.CompareExchange(ref _markWrappedBucketSql[bucketIndex], created, null) ?? created;
        }

        private static string BuildWrappedClaimSql(string quotedSchema, int transportCount)
        {
            var inSb = new StringBuilder(transportCount * 6 + 32);
            inSb.Append("d.\"TransportName\" IN (");
            for (var i = 0; i < transportCount; i++)
            {
                if (i > 0)
                {
                    inSb.Append(", ");
                }

                inSb.Append(GetClaimTransportParamName(i));
            }

            inSb.Append(')');
            return BuildClaimSql(quotedSchema, inSb.ToString(), "CAST(@leaseDuration AS interval)");
        }

        private static string BuildClaimSql(string quotedSchema, string transportPredicate, string leaseExpr) =>
            $"""
            WITH params AS (
                SELECT now() AS "NowUtc"
            ),
            candidates AS (
                SELECT d."Id", d."NextAttemptAtUtc" AS "SortNextAttemptAtUtc", d."CreatedAtUtc" AS "SortCreatedAtUtc", d."Sequence" AS "SortSequence"
                FROM {quotedSchema}."OutboxDeliveries" d
                CROSS JOIN params p
                WHERE d."Status" < 2
                  AND d."NextAttemptAtUtc" <= p."NowUtc"
                  AND {transportPredicate}
                ORDER BY d."NextAttemptAtUtc" ASC, d."CreatedAtUtc" ASC, d."Sequence" ASC, d."Id" ASC
                LIMIT @batchSize
                FOR UPDATE OF d SKIP LOCKED
            ),
            updated AS (
                UPDATE {quotedSchema}."OutboxDeliveries" d
                SET "Status" = 1,
                    "AttemptCount" = d."AttemptCount" + 1,
                    "LeaseToken" = gen_random_uuid(),
                    "LeaseUntilUtc" = p."NowUtc" + {leaseExpr},
                    "NextAttemptAtUtc" = p."NowUtc" + {leaseExpr}
                FROM candidates c
                CROSS JOIN params p
                WHERE d."Id" = c."Id"
                RETURNING
                    d."Id",
                    d."LeaseToken",
                    d."AttemptCount",
                    d."TransportName",
                    d."Destination",
                    d."RoutingKey",
                    d."OutboxMessageId",
                    c."SortNextAttemptAtUtc",
                    c."SortCreatedAtUtc",
                    c."SortSequence"
            )
            SELECT
                u."Id",
                u."LeaseToken",
                u."AttemptCount",
                u."TransportName",
                u."Destination",
                u."RoutingKey",
                m."MessageId",
                m."MessageType",
                m."SchemaVersion",
                m."ContentType",
                m."Payload",
                m."Headers",
                m."CreatedAtUtc",
                m."CorrelationId",
                m."CausationId",
                m."TraceParent",
                m."TenantId",
                m."PartitionKey"
            FROM updated u
            LEFT JOIN {quotedSchema}."OutboxMessages" m ON m."Id" = u."OutboxMessageId"
            ORDER BY u."SortNextAttemptAtUtc" ASC, u."SortCreatedAtUtc" ASC, u."SortSequence" ASC, u."Id" ASC;
            """;

        private static string BuildMarkWrappedSql(string quotedSchema, int bucketSize)
        {
            var sb = new StringBuilder(bucketSize * 44 + 280);
            sb.Append("UPDATE ").Append(quotedSchema).Append(".\"OutboxDeliveries\" AS d ")
                .Append("SET \"Status\" = 2, \"PublishedAtUtc\" = now(), \"LeaseToken\" = NULL, \"LeaseUntilUtc\" = NULL, \"LastError\" = NULL ")
                .Append("FROM (VALUES ");
            for (var i = 0; i < bucketSize; i++)
            {
                if (i > 0)
                {
                    sb.Append(',');
                }

                var suffix = PostgreSqlDapperPersistenceProvider.BatchSuffixes[i];
                sb.Append("(CAST(@i").Append(suffix).Append(" AS uuid),CAST(@t").Append(suffix).Append(" AS uuid))");
            }

            sb.Append(") AS v(id, token) WHERE d.\"Id\" = v.id AND d.\"LeaseToken\" = v.token AND d.\"Status\" = 1 ")
                .Append("AND v.id <> '00000000-0000-0000-0000-000000000000' ")
                .Append("AND v.token <> '00000000-0000-0000-0000-000000000000' ")
                .Append("RETURNING d.\"Id\";");
            return sb.ToString();
        }
    }
}
