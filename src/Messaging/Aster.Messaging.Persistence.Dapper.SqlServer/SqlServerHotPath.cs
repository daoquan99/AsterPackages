using System.Collections.Concurrent;
using System.Data;
using System.Data.Common;
using System.Globalization;
using System.Text;
using Microsoft.Data.SqlClient;

namespace Aster.Messaging.Persistence.Dapper.SqlServer;

/// <summary>
/// Allocation-minimized raw ADO.NET fast paths and bounded schema SQL / <see cref="SqlParameter"/> caches
/// for <see cref="SqlServerDapperPersistenceProvider"/> hot operations.
/// </summary>
internal static class SqlServerHotPath
{
    private const int MaxCachedSchemas = 128;
    private const int PoolCapacity = 64;
    private const int ClaimCachedTransportMax = 8;

    private static readonly ConcurrentDictionary<string, SqlSchemaCache> SchemaCaches = new(StringComparer.Ordinal);
    private static SqlSchemaCache? s_lastSchemaCache;

    internal static readonly FixedObjectPool<SqlParameter[]> PoolSingleZero = new(PoolCapacity);
    internal static readonly FixedObjectPool<SqlParameter[]> PoolSingleOneImmediate = new(PoolCapacity);
    internal static readonly FixedObjectPool<SqlParameter[]> PoolSingleOneScheduled = new(PoolCapacity);
    internal static readonly FixedObjectPool<SqlParameter[]> PoolClaimOne = new(PoolCapacity);
    internal static readonly FixedObjectPool<SqlParameter[]> PoolExistsInbox = new(PoolCapacity);
    internal static readonly FixedObjectPool<SqlParameter[]> PoolTryInsertInbox = new(PoolCapacity);
    internal static readonly FixedObjectPool<SqlParameter[]> PoolReschedule = new(PoolCapacity);
    private static readonly FixedObjectPool<SqlParameter[]> PoolMarkBucket8 = new(PoolCapacity);
    private static readonly FixedObjectPool<SqlParameter[]> PoolMarkBucket32 = new(32);

    private static readonly string[] ClaimTransportParamNames = BuildClaimTransportNames(16);

    internal static SqlSchemaCache GetSchemaCache(string schema)
    {
        var last = Volatile.Read(ref s_lastSchemaCache);
        if (last is not null && string.Equals(last.Schema, schema, StringComparison.Ordinal))
        {
            return last;
        }

        if (schema is null)
        {
            var nullErrors = new List<string>(1);
            SqlServerDapperPersistenceProvider.ValidateSchemaNameStatic(null, nullErrors);
            throw new ArgumentException(nullErrors[0], nameof(schema));
        }

        if (SchemaCaches.TryGetValue(schema, out var cached))
        {
            Volatile.Write(ref s_lastSchemaCache, cached);
            return cached;
        }

        var errors = new List<string>(1);
        SqlServerDapperPersistenceProvider.ValidateSchemaNameStatic(schema, errors);
        if (errors.Count > 0)
        {
            throw new ArgumentException(errors[0], nameof(schema));
        }

        var created = new SqlSchemaCache(schema);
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
        FixedObjectPool<SqlParameter[]>? testPool = null)
    {
        var schemaCache = GetSchemaCache(schema);
        var timeoutSec = ToTimeoutSeconds(commandTimeout);

        DapperSchemaValidation.ValidateOutboxMessage(message);
        DapperSchemaValidation.ValidateOutboxDelivery(delivery);
        cancellationToken.ThrowIfCancellationRequested();

        var isScheduled = delivery.ScheduledNextAttemptAtUtc.HasValue;
        var savepointName = DapperGuidGenerator.CreateSavepointName();
        var sql = isScheduled ? schemaCache.EnqueueSingleOneScheduledSql : schemaCache.EnqueueSingleOneImmediateSql;

        DbCommand? cmd = connection.CreateCommand();
        SqlParameter[]? pooled = null;
        FixedObjectPool<SqlParameter[]>? pool = null;
        try
        {
            cmd.CommandText = sql;
            cmd.CommandType = CommandType.Text;
            cmd.Transaction = transaction;
            cmd.CommandTimeout = timeoutSec;

            if (testPool is not null || (connection is SqlConnection && cmd is SqlCommand))
            {
                pool = testPool ?? (isScheduled ? PoolSingleOneScheduled : PoolSingleOneImmediate);
                pooled = pool.TryRent() ?? (isScheduled ? CreateSingleOneScheduledParams() : CreateSingleOneImmediateParams());
                PopulateSingleOneSqlParams(pooled, savepointName, message, delivery, isScheduled);
                if (cmd is SqlCommand sqlCmd)
                {
                    AttachSqlParams(sqlCmd, pooled);
                }
                else
                {
                    AttachDbParams(cmd, pooled);
                }
            }
            else
            {
                PopulateSingleOneGenericParams(cmd, savepointName, message, delivery, isScheduled);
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
                    syncCmd, Task.FromException<int>(syncEx), syncPooled, pool, connection, transaction, savepointName, timeoutSec);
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
            return FinishSavepointEnqueueAsync(handoffCmd, execTask, handoffPooled, pool, connection, transaction, savepointName, timeoutSec);
        }
        finally
        {
            ReleaseAndDispose(ref cmd, ref pooled, pool);
        }
    }

    internal static Task EnqueueSingleZeroFastAsync(
        DbConnection connection,
        DbTransaction transaction,
        SqlSchemaCache schemaCache,
        OutboxMessageRecord message,
        int timeoutSec,
        CancellationToken cancellationToken,
        FixedObjectPool<SqlParameter[]>? testPool = null)
    {
        DapperSchemaValidation.ValidateOutboxMessage(message);
        cancellationToken.ThrowIfCancellationRequested();

        DbCommand? cmd = connection.CreateCommand();
        SqlParameter[]? pooled = null;
        FixedObjectPool<SqlParameter[]>? pool = null;
        try
        {
            cmd.CommandText = schemaCache.EnqueueSingleZeroSql;
            cmd.CommandType = CommandType.Text;
            cmd.Transaction = transaction;
            cmd.CommandTimeout = timeoutSec;

            if (testPool is not null || (connection is SqlConnection && cmd is SqlCommand))
            {
                pool = testPool ?? PoolSingleZero;
                pooled = pool.TryRent() ?? CreateSingleZeroParams();
                PopulateSingleMessageSqlParams(pooled, 0, message);
                if (cmd is SqlCommand sqlCmd)
                {
                    AttachSqlParams(sqlCmd, pooled);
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

            var execTask = cmd.ExecuteNonQueryAsync(cancellationToken);
            if (execTask.IsCompletedSuccessfully)
            {
                _ = execTask.GetAwaiter().GetResult();
                return Task.CompletedTask;
            }

            var handoffCmd = cmd;
            var handoffPooled = pooled;
            cmd = null;
            pooled = null;
            return FinishNonQueryAsync(handoffCmd, execTask, handoffPooled, pool);
        }
        finally
        {
            ReleaseAndDispose(ref cmd, ref pooled, pool);
        }
    }

    internal static Task EnqueueSingleSmallBatchFastAsync(
        DbConnection connection,
        DbTransaction transaction,
        string schema,
        OutboxMessageRecord message,
        IReadOnlyList<OutboxDeliveryRecord> deliveries,
        int timeoutSec,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var savepointName = DapperGuidGenerator.CreateSavepointName();

        var (sql, mp) = SqlServerDapperPersistenceProvider.BuildEnqueueSingleWithDeliveriesCommand(
            schema, savepointName, message, deliveries);

        DbCommand? cmd = connection.CreateCommand();
        try
        {
            cmd.CommandText = sql;
            cmd.CommandType = CommandType.Text;
            cmd.Transaction = transaction;
            cmd.CommandTimeout = timeoutSec;
            mp.AddTo(cmd);

            Task<int> execTask;
            try
            {
                execTask = cmd.ExecuteNonQueryAsync(cancellationToken);
            }
            catch (Exception syncEx)
            {
                var syncCmd = cmd;
                cmd = null;
                return FinishSavepointEnqueueAsync(
                    syncCmd, Task.FromException<int>(syncEx), pooled: null, pool: null, connection, transaction, savepointName, timeoutSec);
            }

            if (execTask.IsCompletedSuccessfully)
            {
                _ = execTask.GetAwaiter().GetResult();
                return Task.CompletedTask;
            }

            var handoffCmd = cmd;
            cmd = null;
            return FinishSavepointEnqueueAsync(handoffCmd, execTask, pooled: null, pool: null, connection, transaction, savepointName, timeoutSec);
        }
        finally
        {
            var localCmd = cmd;
            cmd = null;
            localCmd?.Dispose();
        }
    }

    internal static async Task TryRollbackSavepointRawAsync(
        DbConnection connection,
        DbTransaction transaction,
        string rollbackSql,
        string savepointName,
        int timeoutSec)
    {
        try
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = rollbackSql;
            cmd.CommandType = CommandType.Text;
            cmd.Transaction = transaction;
            cmd.CommandTimeout = timeoutSec;

            if (cmd is SqlCommand sqlCmd)
            {
                var sp = new SqlParameter("@savepointName", SqlDbType.NVarChar, 32) { Value = savepointName };
                sqlCmd.Parameters.Add(sp);
            }
            else
            {
                AddDbParam(cmd, "@savepointName", DbType.String, 32, savepointName);
            }

            await cmd.ExecuteNonQueryAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (SqlException ex) when (ex.Number == 6401)
        {
            // Savepoint was not created on SQL Server (e.g., pre-send cancellation before SAVE TRANSACTION executed).
        }
        catch
        {
            // Best-effort savepoint rollback; let the original enqueue exception propagate.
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
        FixedObjectPool<SqlParameter[]>? testPool = null)
    {
        var schemaCache = GetSchemaCache(schema);
        var timeoutSec = ToTimeoutSeconds(commandTimeout);
        SqlServerDapperPersistenceProvider.SplitDurationInternal(leaseDuration, out var leaseSec, out var leaseMs);

        var transports = transportNames as IReadOnlyList<string> ?? transportNames.ToArray();
        if (transports.Count == 0)
        {
            return [];
        }

        for (var i = 0; i < transports.Count; i++)
        {
            DapperSchemaValidation.ValidateRequiredMaxLength(
                transports[i], DapperSchemaValidation.MaxTransportNameLength, nameof(transportNames));
        }

        var sql = schemaCache.GetClaimSql(transports.Count);
        var tx = await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken).ConfigureAwait(false);
        await using (tx.ConfigureAwait(false))
        {
            DbCommand? cmd = connection.CreateCommand();
            SqlParameter[]? pooled = null;
            FixedObjectPool<SqlParameter[]>? pool = null;
            try
            {
                cmd.CommandText = sql;
                cmd.CommandType = CommandType.Text;
                cmd.Transaction = tx;
                cmd.CommandTimeout = timeoutSec;

                if (transports.Count == 1 && (testPool is not null || (connection is SqlConnection && cmd is SqlCommand)))
                {
                    pool = testPool ?? PoolClaimOne;
                    pooled = pool.TryRent() ?? CreateClaimOneParams();
                    pooled[0].Value = batchSize;
                    pooled[1].Value = leaseSec;
                    pooled[2].Value = leaseMs;
                    pooled[3].Value = transports[0];
                    if (cmd is SqlCommand sqlCmd)
                    {
                        AttachSqlParams(sqlCmd, pooled);
                    }
                    else
                    {
                        AttachDbParams(cmd, pooled);
                    }
                }
                else
                {
                    AddDbParam(cmd, "@batch", DbType.Int32, 0, batchSize);
                    AddDbParam(cmd, "@leaseSec", DbType.Int32, 0, leaseSec);
                    AddDbParam(cmd, "@leaseMs", DbType.Int32, 0, leaseMs);
                    for (var i = 0; i < transports.Count; i++)
                    {
                        var name = GetClaimTransportParamName(i);
                        AddDbParam(cmd, name, DbType.String, DapperSchemaValidation.MaxTransportNameLength, transports[i]);
                    }
                }

                var reader = await cmd.ExecuteReaderAsync(
                    CommandBehavior.SequentialAccess | CommandBehavior.SingleResult,
                    cancellationToken).ConfigureAwait(false);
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
        FixedObjectPool<SqlParameter[]>? testPool = null)
    {
        var schemaCache = GetSchemaCache(schema);
        var timeoutSec = ToTimeoutSeconds(commandTimeout);
        List<Guid>? lost = null;
        var isNative = connection is SqlConnection;

        for (var offset = 0; offset < deliveries.Count; offset += 500)
        {
            var chunkCount = Math.Min(500, deliveries.Count - offset);
            var bucketIdx = SelectMarkBucketIndex(chunkCount, out var bucket);
            var sql = schemaCache.GetMarkPublishedBatchSql(bucketIdx, bucket);

            DbCommand? cmd = connection.CreateCommand();
            SqlParameter[]? pooled = null;
            FixedObjectPool<SqlParameter[]>? pool = null;
            try
            {
                cmd.CommandText = sql;
                cmd.CommandType = CommandType.Text;
                cmd.CommandTimeout = timeoutSec;

                if (bucket <= 32 && (testPool is not null || (isNative && cmd is SqlCommand)))
                {
                    pool = testPool ?? (bucket == 8 ? PoolMarkBucket8 : PoolMarkBucket32);
                    pooled = pool.TryRent() ?? CreateMarkParams(bucket);
                    for (var i = 0; i < bucket; i++)
                    {
                        if (i < chunkCount)
                        {
                            var item = deliveries[offset + i];
                            pooled[i * 2].Value = item.DeliveryId;
                            pooled[i * 2 + 1].Value = item.LeaseToken;
                        }
                        else
                        {
                            pooled[i * 2].Value = Guid.Empty;
                            pooled[i * 2 + 1].Value = Guid.Empty;
                        }
                    }

                    if (cmd is SqlCommand sqlCmd)
                    {
                        AttachSqlParams(sqlCmd, pooled);
                    }
                    else
                    {
                        AttachDbParams(cmd, pooled);
                    }
                }
                else
                {
                    var idNames = SqlServerDapperPersistenceProvider.MarkIdNames;
                    var tokNames = SqlServerDapperPersistenceProvider.MarkTokenNames;
                    for (var i = 0; i < bucket; i++)
                    {
                        if (i < chunkCount)
                        {
                            var item = deliveries[offset + i];
                            AddDbParam(cmd, idNames[i], DbType.Guid, 0, item.DeliveryId);
                            AddDbParam(cmd, tokNames[i], DbType.Guid, 0, item.LeaseToken);
                        }
                        else
                        {
                            AddDbParam(cmd, idNames[i], DbType.Guid, 0, Guid.Empty);
                            AddDbParam(cmd, tokNames[i], DbType.Guid, 0, Guid.Empty);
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
        FixedObjectPool<SqlParameter[]>? testPool = null)
    {
        var schemaCache = GetSchemaCache(schema);
        DapperSchemaValidation.ValidateRequiredMaxLength(consumerName, DapperSchemaValidation.MaxConsumerNameLength, nameof(consumerName));
        DapperSchemaValidation.ValidateRequiredMaxLength(transportName, DapperSchemaValidation.MaxTransportNameLength, nameof(transportName));
        DapperSchemaValidation.ValidateRequiredMaxLength(messageId, DapperSchemaValidation.MaxMessageIdLength, nameof(messageId));
        var timeoutSec = ToTimeoutSeconds(commandTimeout);

        DbCommand? cmd = connection.CreateCommand();
        SqlParameter[]? pooled = null;
        FixedObjectPool<SqlParameter[]>? pool = null;
        try
        {
            cmd.CommandText = schemaCache.ExistsInboxSql;
            cmd.CommandType = CommandType.Text;
            cmd.Transaction = transaction;
            cmd.CommandTimeout = timeoutSec;

            if (testPool is not null || (connection is SqlConnection && cmd is SqlCommand))
            {
                pool = testPool ?? PoolExistsInbox;
                pooled = pool.TryRent() ?? CreateExistsInboxParams();
                pooled[0].Value = consumerName;
                pooled[1].Value = transportName;
                pooled[2].Value = messageId;
                if (cmd is SqlCommand sqlCmd)
                {
                    AttachSqlParams(sqlCmd, pooled);
                }
                else
                {
                    AttachDbParams(cmd, pooled);
                }
            }
            else
            {
                AddDbParam(cmd, "@consumerName", DbType.String, DapperSchemaValidation.MaxConsumerNameLength, consumerName);
                AddDbParam(cmd, "@transportName", DbType.String, DapperSchemaValidation.MaxTransportNameLength, transportName);
                AddDbParam(cmd, "@messageId", DbType.String, DapperSchemaValidation.MaxMessageIdLength, messageId);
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
        FixedObjectPool<SqlParameter[]>? testPool = null)
    {
        var schemaCache = GetSchemaCache(schema);
        DapperSchemaValidation.ValidateRequiredMaxLength(record.ConsumerName, DapperSchemaValidation.MaxConsumerNameLength, nameof(record.ConsumerName));
        DapperSchemaValidation.ValidateRequiredMaxLength(record.TransportName, DapperSchemaValidation.MaxTransportNameLength, nameof(record.TransportName));
        DapperSchemaValidation.ValidateRequiredMaxLength(record.MessageId, DapperSchemaValidation.MaxMessageIdLength, nameof(record.MessageId));
        DapperSchemaValidation.ValidateRequiredMaxLength(record.MessageType, DapperSchemaValidation.MaxMessageTypeLength, nameof(record.MessageType));
        var timeoutSec = ToTimeoutSeconds(commandTimeout);

        DbCommand? cmd = connection.CreateCommand();
        SqlParameter[]? pooled = null;
        FixedObjectPool<SqlParameter[]>? pool = null;
        try
        {
            cmd.CommandText = schemaCache.TryInsertInboxFirstSql;
            cmd.CommandType = CommandType.Text;
            cmd.Transaction = transaction;
            cmd.CommandTimeout = timeoutSec;

            if (testPool is not null || (connection is SqlConnection && cmd is SqlCommand))
            {
                pool = testPool ?? PoolTryInsertInbox;
                pooled = pool.TryRent() ?? CreateTryInsertInboxParams();
                pooled[0].Value = record.ConsumerName;
                pooled[1].Value = record.TransportName;
                pooled[2].Value = record.MessageId;
                pooled[3].Value = record.MessageType;
                pooled[4].Value = record.ProcessedAtUtc;
                if (cmd is SqlCommand sqlCmd)
                {
                    AttachSqlParams(sqlCmd, pooled);
                }
                else
                {
                    AttachDbParams(cmd, pooled);
                }
            }
            else
            {
                AddDbParam(cmd, "@consumerName", DbType.String, DapperSchemaValidation.MaxConsumerNameLength, record.ConsumerName);
                AddDbParam(cmd, "@transportName", DbType.String, DapperSchemaValidation.MaxTransportNameLength, record.TransportName);
                AddDbParam(cmd, "@messageId", DbType.String, DapperSchemaValidation.MaxMessageIdLength, record.MessageId);
                AddDbParam(cmd, "@messageType", DbType.String, DapperSchemaValidation.MaxMessageTypeLength, record.MessageType);
                AddDbParam(cmd, "@processedAtUtc", DbType.DateTime2, 0, record.ProcessedAtUtc);
            }

            Task<object?> scalarTask;
            try
            {
                scalarTask = cmd.ExecuteScalarAsync(cancellationToken);
            }
            catch (SqlException ex) when (SqlServerDapperPersistenceProvider.IsConstraintViolationInternal(ex, "PK_InboxMessages"))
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
        FixedObjectPool<SqlParameter[]>? testPool = null)
    {
        var schemaCache = GetSchemaCache(schema);
        SqlServerDapperPersistenceProvider.SplitDurationInternal(delay, out var delaySec, out var delayMs);
        var timeoutSec = ToTimeoutSeconds(commandTimeout);

        DbCommand? cmd = connection.CreateCommand();
        SqlParameter[]? pooled = null;
        FixedObjectPool<SqlParameter[]>? pool = null;
        try
        {
            cmd.CommandText = schemaCache.RescheduleSql;
            cmd.CommandType = CommandType.Text;
            cmd.CommandTimeout = timeoutSec;

            if (testPool is not null || (connection is SqlConnection && cmd is SqlCommand))
            {
                pool = testPool ?? PoolReschedule;
                pooled = pool.TryRent() ?? CreateRescheduleParams();
                pooled[0].Value = deliveryId;
                pooled[1].Value = leaseToken;
                pooled[2].Value = delaySec;
                pooled[3].Value = delayMs;
                pooled[4].Value = error ?? (object)DBNull.Value;
                if (cmd is SqlCommand sqlCmd)
                {
                    AttachSqlParams(sqlCmd, pooled);
                }
                else
                {
                    AttachDbParams(cmd, pooled);
                }
            }
            else
            {
                AddDbParam(cmd, "@id", DbType.Guid, 0, deliveryId);
                AddDbParam(cmd, "@leaseToken", DbType.Guid, 0, leaseToken);
                AddDbParam(cmd, "@delaySec", DbType.Int32, 0, delaySec);
                AddDbParam(cmd, "@delayMs", DbType.Int32, 0, delayMs);
                AddDbParam(cmd, "@error", DbType.String, 4000, error ?? (object)DBNull.Value);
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

    private static readonly Task<bool> CompletedTrueTask = Task.FromResult(true);
    private static readonly Task<bool> CompletedFalseTask = Task.FromResult(false);

    private static async Task FinishNonQueryAsync(
        DbCommand cmd,
        Task<int> execTask,
        SqlParameter[]? pooled,
        FixedObjectPool<SqlParameter[]>? pool)
    {
        DbCommand? localCmd = cmd;
        SqlParameter[]? localPooled = pooled;
        try
        {
            _ = await execTask.ConfigureAwait(false);
        }
        finally
        {
            ReleaseAndDispose(ref localCmd, ref localPooled, pool);
        }
    }

    private static async Task FinishSavepointEnqueueAsync(
        DbCommand cmd,
        Task<int> execTask,
        SqlParameter[]? pooled,
        FixedObjectPool<SqlParameter[]>? pool,
        DbConnection connection,
        DbTransaction transaction,
        string savepointName,
        int timeoutSec)
    {
        DbCommand? localCmd = cmd;
        SqlParameter[]? localPooled = pooled;
        try
        {
            _ = await execTask.ConfigureAwait(false);
        }
        catch
        {
            await TryRollbackSavepointRawAsync(
                connection, transaction, SqlServerDapperPersistenceProvider.RollbackSavepointSqlText, savepointName, timeoutSec)
                .ConfigureAwait(false);
            throw;
        }
        finally
        {
            ReleaseAndDispose(ref localCmd, ref localPooled, pool);
        }
    }

    private static async Task<bool> FinishScalarBoolAsync(
        DbCommand cmd,
        Task<object?> scalarTask,
        SqlParameter[]? pooled,
        FixedObjectPool<SqlParameter[]>? pool)
    {
        DbCommand? localCmd = cmd;
        SqlParameter[]? localPooled = pooled;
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
        SqlParameter[]? pooled,
        FixedObjectPool<SqlParameter[]>? pool)
    {
        DbCommand? localCmd = cmd;
        SqlParameter[]? localPooled = pooled;
        try
        {
            var result = await scalarTask.ConfigureAwait(false);
            return result is not null && result != DBNull.Value;
        }
        catch (SqlException ex) when (SqlServerDapperPersistenceProvider.IsConstraintViolationInternal(ex, "PK_InboxMessages"))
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
        SqlParameter[]? pooled,
        FixedObjectPool<SqlParameter[]>? pool)
    {
        DbCommand? localCmd = cmd;
        SqlParameter[]? localPooled = pooled;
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
        ref SqlParameter[]? pooled,
        FixedObjectPool<SqlParameter[]>? pool)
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
        SqlParameter[]? pooled,
        FixedObjectPool<SqlParameter[]>? pool)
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

    private static void AttachSqlParams(SqlCommand sqlCmd, SqlParameter[] pooled)
    {
        var collection = sqlCmd.Parameters;
        for (var i = 0; i < pooled.Length; i++)
        {
            collection.Add(pooled[i]);
        }
    }

    private static void AttachDbParams(DbCommand cmd, SqlParameter[] pooled)
    {
        var collection = cmd.Parameters;
        for (var i = 0; i < pooled.Length; i++)
        {
            collection.Add(pooled[i]);
        }
    }

    internal static SqlParameter[] CreateSingleZeroParams()
    {
        var arr = new SqlParameter[13];
        InitMessageSqlParams(arr, 0);
        return arr;
    }

    internal static SqlParameter[] CreateSingleOneImmediateParams()
    {
        var arr = new SqlParameter[21];
        arr[0] = new SqlParameter("@savepointName", SqlDbType.NVarChar, 32);
        InitMessageSqlParams(arr, 1);
        InitDeliveryOneSqlParams(arr, 14, scheduled: false);
        return arr;
    }

    internal static SqlParameter[] CreateSingleOneScheduledParams()
    {
        var arr = new SqlParameter[22];
        arr[0] = new SqlParameter("@savepointName", SqlDbType.NVarChar, 32);
        InitMessageSqlParams(arr, 1);
        InitDeliveryOneSqlParams(arr, 14, scheduled: true);
        return arr;
    }

    private static void InitMessageSqlParams(SqlParameter[] arr, int offset)
    {
        arr[offset + 0] = new SqlParameter("@Id", SqlDbType.UniqueIdentifier);
        arr[offset + 1] = new SqlParameter("@MessageId", SqlDbType.NVarChar, DapperSchemaValidation.MaxMessageIdLength);
        arr[offset + 2] = new SqlParameter("@MessageType", SqlDbType.NVarChar, DapperSchemaValidation.MaxMessageTypeLength);
        arr[offset + 3] = new SqlParameter("@SchemaVersion", SqlDbType.Int);
        arr[offset + 4] = new SqlParameter("@ContentType", SqlDbType.NVarChar, DapperSchemaValidation.MaxContentTypeLength);
        arr[offset + 5] = new SqlParameter("@Payload", SqlDbType.NVarChar, -1);
        arr[offset + 6] = new SqlParameter("@Headers", SqlDbType.NVarChar, -1);
        arr[offset + 7] = new SqlParameter("@CreatedAtUtc", SqlDbType.DateTime2);
        arr[offset + 8] = new SqlParameter("@CorrelationId", SqlDbType.NVarChar, DapperSchemaValidation.MaxCorrelationIdLength);
        arr[offset + 9] = new SqlParameter("@CausationId", SqlDbType.NVarChar, DapperSchemaValidation.MaxCausationIdLength);
        arr[offset + 10] = new SqlParameter("@TraceParent", SqlDbType.NVarChar, DapperSchemaValidation.MaxTraceParentLength);
        arr[offset + 11] = new SqlParameter("@TenantId", SqlDbType.NVarChar, DapperSchemaValidation.MaxTenantIdLength);
        arr[offset + 12] = new SqlParameter("@PartitionKey", SqlDbType.NVarChar, DapperSchemaValidation.MaxPartitionKeyLength);
    }

    private static void InitDeliveryOneSqlParams(SqlParameter[] arr, int offset, bool scheduled)
    {
        arr[offset + 0] = new SqlParameter("@did0", SqlDbType.UniqueIdentifier);
        arr[offset + 1] = new SqlParameter("@omid0", SqlDbType.UniqueIdentifier);
        arr[offset + 2] = new SqlParameter("@tn0", SqlDbType.NVarChar, DapperSchemaValidation.MaxTransportNameLength);
        arr[offset + 3] = new SqlParameter("@dst0", SqlDbType.NVarChar, DapperSchemaValidation.MaxDestinationLength);
        arr[offset + 4] = new SqlParameter("@rk0", SqlDbType.NVarChar, DapperSchemaValidation.MaxRoutingKeyLength);
        arr[offset + 5] = new SqlParameter("@st0", SqlDbType.TinyInt);
        arr[offset + 6] = new SqlParameter("@ac0", SqlDbType.Int);
        if (scheduled)
        {
            arr[offset + 7] = new SqlParameter("@na0", SqlDbType.DateTime2);
        }
    }

    internal static void PopulateSingleOneSqlParams(
        SqlParameter[] arr,
        string savepointName,
        OutboxMessageRecord message,
        OutboxDeliveryRecord delivery,
        bool isScheduled)
    {
        arr[0].Value = savepointName;
        PopulateSingleMessageSqlParams(arr, 1, message);
        arr[14].Value = delivery.Id;
        arr[15].Value = delivery.OutboxMessageId;
        arr[16].Value = delivery.TransportName;
        arr[17].Value = delivery.Destination;
        arr[18].Value = (object?)delivery.RoutingKey ?? DBNull.Value;
        arr[19].Value = delivery.Status;
        arr[20].Value = delivery.AttemptCount;
        if (isScheduled)
        {
            arr[21].Value = delivery.ScheduledNextAttemptAtUtc!.Value;
        }
    }

    internal static void PopulateSingleMessageSqlParams(SqlParameter[] arr, int offset, OutboxMessageRecord m)
    {
        arr[offset + 0].Value = m.Id;
        arr[offset + 1].Value = m.MessageId;
        arr[offset + 2].Value = m.MessageType;
        arr[offset + 3].Value = m.SchemaVersion;
        arr[offset + 4].Value = m.ContentType;
        arr[offset + 5].Value = m.PayloadText;
        arr[offset + 6].Value = m.HeadersJson;
        arr[offset + 7].Value = m.CreatedAtUtc;
        arr[offset + 8].Value = (object?)m.CorrelationId ?? DBNull.Value;
        arr[offset + 9].Value = (object?)m.CausationId ?? DBNull.Value;
        arr[offset + 10].Value = (object?)m.TraceParent ?? DBNull.Value;
        arr[offset + 11].Value = (object?)m.TenantId ?? DBNull.Value;
        arr[offset + 12].Value = (object?)m.PartitionKey ?? DBNull.Value;
    }

    private static void PopulateSingleOneGenericParams(
        DbCommand cmd,
        string savepointName,
        OutboxMessageRecord message,
        OutboxDeliveryRecord delivery,
        bool isScheduled)
    {
        AddDbParam(cmd, "@savepointName", DbType.String, 32, savepointName);
        PopulateSingleMessageGenericParams(cmd, message);
        AddDbParam(cmd, "@did0", DbType.Guid, 0, delivery.Id);
        AddDbParam(cmd, "@omid0", DbType.Guid, 0, delivery.OutboxMessageId);
        AddDbParam(cmd, "@tn0", DbType.String, DapperSchemaValidation.MaxTransportNameLength, delivery.TransportName);
        AddDbParam(cmd, "@dst0", DbType.String, DapperSchemaValidation.MaxDestinationLength, delivery.Destination);
        AddDbParam(cmd, "@rk0", DbType.String, DapperSchemaValidation.MaxRoutingKeyLength, (object?)delivery.RoutingKey ?? DBNull.Value);
        AddDbParam(cmd, "@st0", DbType.Byte, 0, delivery.Status);
        AddDbParam(cmd, "@ac0", DbType.Int32, 0, delivery.AttemptCount);
        if (isScheduled)
        {
            AddDbParam(cmd, "@na0", DbType.DateTime2, 0, delivery.ScheduledNextAttemptAtUtc!.Value);
        }
    }

    private static void PopulateSingleMessageGenericParams(DbCommand cmd, OutboxMessageRecord m)
    {
        AddDbParam(cmd, "@Id", DbType.Guid, 0, m.Id);
        AddDbParam(cmd, "@MessageId", DbType.String, DapperSchemaValidation.MaxMessageIdLength, m.MessageId);
        AddDbParam(cmd, "@MessageType", DbType.String, DapperSchemaValidation.MaxMessageTypeLength, m.MessageType);
        AddDbParam(cmd, "@SchemaVersion", DbType.Int32, 0, m.SchemaVersion);
        AddDbParam(cmd, "@ContentType", DbType.String, DapperSchemaValidation.MaxContentTypeLength, m.ContentType);
        AddDbParam(cmd, "@Payload", DbType.String, -1, m.PayloadText);
        AddDbParam(cmd, "@Headers", DbType.String, -1, m.HeadersJson);
        AddDbParam(cmd, "@CreatedAtUtc", DbType.DateTime2, 0, m.CreatedAtUtc);
        AddDbParam(cmd, "@CorrelationId", DbType.String, DapperSchemaValidation.MaxCorrelationIdLength, (object?)m.CorrelationId ?? DBNull.Value);
        AddDbParam(cmd, "@CausationId", DbType.String, DapperSchemaValidation.MaxCausationIdLength, (object?)m.CausationId ?? DBNull.Value);
        AddDbParam(cmd, "@TraceParent", DbType.String, DapperSchemaValidation.MaxTraceParentLength, (object?)m.TraceParent ?? DBNull.Value);
        AddDbParam(cmd, "@TenantId", DbType.String, DapperSchemaValidation.MaxTenantIdLength, (object?)m.TenantId ?? DBNull.Value);
        AddDbParam(cmd, "@PartitionKey", DbType.String, DapperSchemaValidation.MaxPartitionKeyLength, (object?)m.PartitionKey ?? DBNull.Value);
    }

    private static SqlParameter[] CreateClaimOneParams() =>
    [
        new("@batch", SqlDbType.Int),
        new("@leaseSec", SqlDbType.Int),
        new("@leaseMs", SqlDbType.Int),
        new("@t0", SqlDbType.NVarChar, DapperSchemaValidation.MaxTransportNameLength),
    ];

    private static SqlParameter[] CreateExistsInboxParams() =>
    [
        new("@consumerName", SqlDbType.NVarChar, DapperSchemaValidation.MaxConsumerNameLength),
        new("@transportName", SqlDbType.NVarChar, DapperSchemaValidation.MaxTransportNameLength),
        new("@messageId", SqlDbType.NVarChar, DapperSchemaValidation.MaxMessageIdLength),
    ];

    private static SqlParameter[] CreateTryInsertInboxParams() =>
    [
        new("@consumerName", SqlDbType.NVarChar, DapperSchemaValidation.MaxConsumerNameLength),
        new("@transportName", SqlDbType.NVarChar, DapperSchemaValidation.MaxTransportNameLength),
        new("@messageId", SqlDbType.NVarChar, DapperSchemaValidation.MaxMessageIdLength),
        new("@messageType", SqlDbType.NVarChar, DapperSchemaValidation.MaxMessageTypeLength),
        new("@processedAtUtc", SqlDbType.DateTime2),
    ];

    private static SqlParameter[] CreateRescheduleParams() =>
    [
        new("@id", SqlDbType.UniqueIdentifier),
        new("@leaseToken", SqlDbType.UniqueIdentifier),
        new("@delaySec", SqlDbType.Int),
        new("@delayMs", SqlDbType.Int),
        new("@error", SqlDbType.NVarChar, 4000),
    ];

    private static SqlParameter[] CreateMarkParams(int bucket)
    {
        var idNames = SqlServerDapperPersistenceProvider.MarkIdNames;
        var tokNames = SqlServerDapperPersistenceProvider.MarkTokenNames;
        var arr = new SqlParameter[bucket * 2];
        for (var i = 0; i < bucket; i++)
        {
            arr[i * 2] = new SqlParameter(idNames[i], SqlDbType.UniqueIdentifier);
            arr[i * 2 + 1] = new SqlParameter(tokNames[i], SqlDbType.UniqueIdentifier);
        }

        return arr;
    }

    private static void AddDbParam(DbCommand cmd, string name, DbType dbType, int size, object value)
    {
        var p = cmd.CreateParameter();
        p.ParameterName = name;
        p.DbType = dbType;
        if (size != 0)
        {
            p.Size = size;
        }

        p.Value = value;
        cmd.Parameters.Add(p);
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

    internal sealed class SqlSchemaCache
    {
        public readonly string Schema;
        public readonly string EnqueueSingleZeroSql;
        public readonly string EnqueueSingleOneImmediateSql;
        public readonly string EnqueueSingleOneScheduledSql;
        public readonly string ExistsInboxSql;
        public readonly string TryInsertInboxFirstSql;
        public readonly string RescheduleSql;

        private readonly string?[] _claimSqlByCount = new string?[ClaimCachedTransportMax];
        private readonly string?[] _markBucketSql = new string?[4];

        public SqlSchemaCache(string schema)
        {
            Schema = schema;
            EnqueueSingleZeroSql = $"""
                INSERT INTO [{schema}].[OutboxMessages]
                    ([Id], [MessageId], [MessageType], [SchemaVersion], [ContentType], [Payload], [Headers], [CreatedAtUtc], [CorrelationId], [CausationId], [TraceParent], [TenantId], [PartitionKey])
                VALUES
                    (@Id, @MessageId, @MessageType, @SchemaVersion, @ContentType, @Payload, @Headers, @CreatedAtUtc, @CorrelationId, @CausationId, @TraceParent, @TenantId, @PartitionKey);
                """;
            EnqueueSingleOneImmediateSql = BuildEnqueueSingleOneSql(schema, scheduled: false);
            EnqueueSingleOneScheduledSql = BuildEnqueueSingleOneSql(schema, scheduled: true);
            ExistsInboxSql = $"""
                SELECT TOP (1) 1
                FROM [{schema}].[InboxMessages]
                WHERE [ConsumerName] = @consumerName
                  AND [TransportName] = @transportName
                  AND [MessageId] = @messageId;
                """;
            TryInsertInboxFirstSql = $"""
                INSERT INTO [{schema}].[InboxMessages] ([ConsumerName], [TransportName], [MessageId], [MessageType], [ProcessedAtUtc])
                OUTPUT 1
                SELECT @consumerName, @transportName, @messageId, @messageType, @processedAtUtc
                WHERE NOT EXISTS (
                    SELECT 1
                    FROM [{schema}].[InboxMessages]
                    WHERE [ConsumerName] = @consumerName
                      AND [TransportName] = @transportName
                      AND [MessageId] = @messageId
                );
                """;
            RescheduleSql = $"""
                UPDATE [{schema}].[OutboxDeliveries]
                SET Status = 0,
                    NextAttemptAtUtc = DATEADD(second, @delaySec, DATEADD(millisecond, @delayMs, SYSUTCDATETIME())),
                    LeaseToken = NULL,
                    LeaseUntilUtc = NULL,
                    LastError = @error
                WHERE Id = @id AND LeaseToken = @leaseToken AND Status = 1;
                """;
        }

        public string GetClaimSql(int transportCount)
        {
            if (transportCount <= ClaimCachedTransportMax)
            {
                var idx = transportCount - 1;
                var cached = Volatile.Read(ref _claimSqlByCount[idx]);
                if (cached is not null)
                {
                    return cached;
                }

                var created = BuildClaimSql(Schema, transportCount);
                return Interlocked.CompareExchange(ref _claimSqlByCount[idx], created, null) ?? created;
            }

            return BuildClaimSql(Schema, transportCount);
        }

        public string GetMarkPublishedBatchSql(int bucketIndex, int bucketSize)
        {
            var cached = Volatile.Read(ref _markBucketSql[bucketIndex]);
            if (cached is not null)
            {
                return cached;
            }

            var created = SqlServerDapperPersistenceProvider.BuildMarkPublishedBatchSqlInternal(Schema, bucketSize);
            return Interlocked.CompareExchange(ref _markBucketSql[bucketIndex], created, null) ?? created;
        }

        private static string BuildEnqueueSingleOneSql(string schema, bool scheduled)
        {
            var sb = new StringBuilder(1152);
            sb.AppendLine("DECLARE @sp nvarchar(32) = @savepointName;")
                .AppendLine("SAVE TRANSACTION @sp;")
                .AppendLine("BEGIN TRY")
                .Append("INSERT INTO [").Append(schema).Append("].[OutboxMessages] ")
                .Append("([Id], [MessageId], [MessageType], [SchemaVersion], [ContentType], [Payload], [Headers], [CreatedAtUtc], [CorrelationId], [CausationId], [TraceParent], [TenantId], [PartitionKey]) ")
                .AppendLine("VALUES (@Id, @MessageId, @MessageType, @SchemaVersion, @ContentType, @Payload, @Headers, @CreatedAtUtc, @CorrelationId, @CausationId, @TraceParent, @TenantId, @PartitionKey);")
                .Append("INSERT INTO [").Append(schema).Append("].[OutboxDeliveries] ")
                .Append("([Id], [OutboxMessageId], [TransportName], [Destination], [RoutingKey], [Status], [AttemptCount]");
            if (scheduled)
            {
                sb.Append(", [NextAttemptAtUtc]");
            }

            sb.Append(") SELECT v.[Id], v.[OutboxMessageId], v.[TransportName], v.[Destination], v.[RoutingKey], v.[Status], v.[AttemptCount]");
            if (scheduled)
            {
                sb.Append(", COALESCE(v.[NextAttemptAtUtc], SYSUTCDATETIME())");
            }

            sb.Append(" FROM (VALUES (0,@did0,@omid0,@tn0,@dst0,@rk0,@st0,@ac0");
            if (scheduled)
            {
                sb.Append(",@na0");
            }

            sb.Append(")) AS v([_Ord], [Id], [OutboxMessageId], [TransportName], [Destination], [RoutingKey], [Status], [AttemptCount]");
            if (scheduled)
            {
                sb.Append(", [NextAttemptAtUtc]");
            }

            sb.AppendLine(") ORDER BY v.[_Ord];")
                .AppendLine("END TRY")
                .AppendLine("BEGIN CATCH")
                .AppendLine("    IF @@TRANCOUNT > 0 AND XACT_STATE() = 1")
                .AppendLine("        ROLLBACK TRANSACTION @sp;")
                .AppendLine("    THROW;")
                .Append("END CATCH;");
            return sb.ToString();
        }

        private static string BuildClaimSql(string schema, int transportCount)
        {
            var inSb = new StringBuilder(transportCount * 6);
            for (var i = 0; i < transportCount; i++)
            {
                if (i > 0)
                {
                    inSb.Append(", ");
                }

                inSb.Append(GetClaimTransportParamName(i));
            }

            return $"""
                SET NOCOUNT ON;

                DECLARE @now datetime2(7) = SYSUTCDATETIME();
                DECLARE @leaseUntil datetime2(7) = DATEADD(second, @leaseSec, DATEADD(millisecond, @leaseMs, @now));

                DECLARE @claimed TABLE (
                    Id uniqueidentifier NOT NULL,
                    LeaseToken uniqueidentifier NOT NULL,
                    AttemptCount int NOT NULL,
                    TransportName nvarchar(128) NOT NULL,
                    Destination nvarchar(512) NOT NULL,
                    RoutingKey nvarchar(256) NULL,
                    OutboxMessageId uniqueidentifier NOT NULL,
                    NextAttemptAtUtc datetime2(7) NOT NULL,
                    CreatedAtUtc datetime2(7) NOT NULL,
                    Sequence bigint NOT NULL
                );

                WITH c AS (
                    SELECT TOP (@batch)
                        d.Id,
                        d.Status,
                        d.LeaseToken,
                        d.LeaseUntilUtc,
                        d.NextAttemptAtUtc,
                        d.CreatedAtUtc,
                        d.Sequence,
                        d.AttemptCount,
                        d.TransportName,
                        d.Destination,
                        d.RoutingKey,
                        d.OutboxMessageId
                    FROM [{schema}].[OutboxDeliveries] d WITH (INDEX(IX_OutboxDeliveries_Claim), UPDLOCK, READPAST, ROWLOCK, READCOMMITTEDLOCK)
                    WHERE d.Status < 2
                      AND d.NextAttemptAtUtc <= @now
                      AND d.TransportName IN ({inSb})
                    ORDER BY d.NextAttemptAtUtc, d.CreatedAtUtc, d.Sequence
                )
                UPDATE c
                SET Status = 1,
                    LeaseToken = NEWID(),
                    LeaseUntilUtc = @leaseUntil,
                    NextAttemptAtUtc = @leaseUntil,
                    AttemptCount = AttemptCount + 1
                OUTPUT
                    inserted.Id,
                    inserted.LeaseToken,
                    inserted.AttemptCount,
                    inserted.TransportName,
                    inserted.Destination,
                    inserted.RoutingKey,
                    inserted.OutboxMessageId,
                    deleted.NextAttemptAtUtc,
                    inserted.CreatedAtUtc,
                    inserted.Sequence
                INTO @claimed (Id, LeaseToken, AttemptCount, TransportName, Destination, RoutingKey, OutboxMessageId, NextAttemptAtUtc, CreatedAtUtc, Sequence);

                SELECT
                    cl.Id,
                    cl.LeaseToken,
                    cl.AttemptCount,
                    cl.TransportName,
                    cl.Destination,
                    cl.RoutingKey,
                    m.MessageId,
                    m.MessageType,
                    m.SchemaVersion,
                    m.ContentType,
                    m.Payload,
                    m.Headers,
                    m.CreatedAtUtc,
                    m.CorrelationId,
                    m.CausationId,
                    m.TraceParent,
                    m.TenantId,
                    m.PartitionKey
                FROM @claimed cl
                LEFT JOIN [{schema}].[OutboxMessages] m ON m.Id = cl.OutboxMessageId
                ORDER BY cl.NextAttemptAtUtc, cl.CreatedAtUtc, cl.Sequence, cl.Id;
                """;
        }
    }
}
