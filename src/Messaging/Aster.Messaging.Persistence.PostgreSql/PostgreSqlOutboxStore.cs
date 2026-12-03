using System.Data;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;

namespace Aster.Messaging.Persistence.PostgreSql;

internal sealed class PostgreSqlOutboxStore : IOutboxStore, IOutboxBatchStore, IOutboxAdmin
{
    private const int MaxBatchMarkCount = 5000;
    private const int MaxBatchMarkChunkSize = 500;
    private const int MaxDeadLetterQueryCount = 1000;
    private const int MaxReplayIdsCount = 1000;
    private const int MaxMessageIdLength = 128;
    private const int MaxTransportNameLength = 128;
    internal const string DeadlockRetryExhaustedDataKey = "Aster.Messaging.Persistence.DeadlockRetryExhausted";

    private static readonly TimeSpan[] ConflictBackoffs =
    [
        TimeSpan.FromMilliseconds(50),
        TimeSpan.FromMilliseconds(100),
        TimeSpan.FromMilliseconds(200),
    ];

    private static readonly IReadOnlyDictionary<string, string> EmptyHeaders =
        new Dictionary<string, string>(StringComparer.Ordinal);

    private readonly string _connectionString;
    private readonly ILogger<PostgreSqlOutboxStore> _logger;
    private readonly PostgreSqlTestHooks? _testHooks;

    private readonly string _claimSql;
    private readonly string _markPublishedSql;
    private readonly string _markPublishedBatchSql;
    private readonly string _rescheduleSql;
    private readonly string _markDeadLetteredSql;
    private readonly string _releaseLeaseSql;
    private readonly string _statCountsSql;
    private readonly string _statDeadLetteredSql;
    private readonly string _statOldestPendingSql;
    private readonly string _getDeadLetteredSql;
    private readonly string _replaySql;
    private readonly string _lockMessageForCancelSql;
    private readonly string _lockDeliveriesForCancelSql;
    private readonly string _deleteCancelledMessageSql;

    public PostgreSqlOutboxStore(
        string connectionString,
        string schema,
        ILogger<PostgreSqlOutboxStore> logger,
        PostgreSqlTestHooks? testHooks = null)
    {
        _connectionString = PostgreSqlSchemaValidation.ValidateAndBuildStoreConnectionString(
            connectionString,
            disableEnlist: true,
            out _);
        PostgreSqlSchemaValidation.ValidateSchema(schema, nameof(schema));
        ArgumentNullException.ThrowIfNull(logger);

        _logger = logger;
        _testHooks = testHooks;

        var qSchema = PostgreSqlSchemaValidation.QuoteIdentifier(schema);

        _claimSql = $"""
            WITH candidates AS (
                SELECT d."Id", d."NextAttemptAtUtc" AS "SortNextAttemptAtUtc", d."CreatedAtUtc" AS "SortCreatedAtUtc", d."Sequence" AS "SortSequence"
                FROM {qSchema}."OutboxDeliveries" d
                WHERE d."Status" < 2
                  AND d."NextAttemptAtUtc" <= now()
                  AND d."TransportName" = ANY(@transports)
                ORDER BY d."NextAttemptAtUtc" ASC, d."CreatedAtUtc" ASC, d."Sequence" ASC, d."Id" ASC
                LIMIT @batchSize
                FOR UPDATE OF d SKIP LOCKED
            ),
            updated AS (
                UPDATE {qSchema}."OutboxDeliveries" d
                SET "Status" = 1,
                    "AttemptCount" = d."AttemptCount" + 1,
                    "LeaseToken" = gen_random_uuid(),
                    "LeaseUntilUtc" = now() + @leaseDuration,
                    "NextAttemptAtUtc" = now() + @leaseDuration
                FROM candidates c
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
            LEFT JOIN {qSchema}."OutboxMessages" m ON m."Id" = u."OutboxMessageId"
            ORDER BY u."SortNextAttemptAtUtc" ASC, u."SortCreatedAtUtc" ASC, u."SortSequence" ASC, u."Id" ASC;
            """;

        _markPublishedSql = $"""
            UPDATE {qSchema}."OutboxDeliveries"
            SET "Status" = 2,
                "PublishedAtUtc" = now(),
                "LeaseToken" = NULL,
                "LeaseUntilUtc" = NULL,
                "LastError" = NULL
            WHERE "Id" = @id AND "LeaseToken" = @leaseToken AND "Status" = 1;
            """;

        _markPublishedBatchSql = $"""
            UPDATE {qSchema}."OutboxDeliveries" AS d
            SET "Status" = 2,
                "PublishedAtUtc" = now(),
                "LeaseToken" = NULL,
                "LeaseUntilUtc" = NULL,
                "LastError" = NULL
            FROM unnest(@ids, @tokens) AS v(id, token)
            WHERE d."Id" = v.id
              AND d."LeaseToken" = v.token
              AND d."Status" = 1
            RETURNING d."Id";
            """;

        _rescheduleSql = $"""
            UPDATE {qSchema}."OutboxDeliveries"
            SET "Status" = 0,
                "NextAttemptAtUtc" = now() + @delay,
                "LeaseToken" = NULL,
                "LeaseUntilUtc" = NULL,
                "LastError" = @error
            WHERE "Id" = @id AND "LeaseToken" = @leaseToken AND "Status" = 1;
            """;

        _markDeadLetteredSql = $"""
            UPDATE {qSchema}."OutboxDeliveries"
            SET "Status" = 3,
                "DeadLetteredAtUtc" = now(),
                "LeaseToken" = NULL,
                "LeaseUntilUtc" = NULL,
                "LastError" = @error
            WHERE "Id" = @id AND "LeaseToken" = @leaseToken AND "Status" = 1;
            """;

        _releaseLeaseSql = $"""
            UPDATE {qSchema}."OutboxDeliveries"
            SET "Status" = 0,
                "AttemptCount" = CASE WHEN "AttemptCount" > 0 THEN "AttemptCount" - 1 ELSE 0 END,
                "NextAttemptAtUtc" = now(),
                "LeaseToken" = NULL,
                "LeaseUntilUtc" = NULL
            WHERE "Id" = @id AND "LeaseToken" = @leaseToken AND "Status" = 1;
            """;

        _statCountsSql = $"""
            SELECT
                COUNT(*) FILTER (WHERE "Status" = 0),
                COUNT(*) FILTER (WHERE "Status" = 1)
            FROM {qSchema}."OutboxDeliveries"
            WHERE "Status" < 2;
            """;

        _statDeadLetteredSql = $"""
            SELECT COUNT(*)
            FROM {qSchema}."OutboxDeliveries"
            WHERE "Status" = 3;
            """;

        _statOldestPendingSql = $"""
            SELECT EXTRACT(EPOCH FROM (now() - "NextAttemptAtUtc"))
            FROM {qSchema}."OutboxDeliveries"
            WHERE "Status" < 2 AND "Status" = 0 AND "NextAttemptAtUtc" <= now()
            ORDER BY "NextAttemptAtUtc" ASC
            LIMIT 1;
            """;

        _getDeadLetteredSql = $"""
            SELECT
                d."Id",
                m."MessageId",
                m."MessageType",
                m."SchemaVersion",
                d."TransportName",
                d."Destination",
                d."AttemptCount",
                d."DeadLetteredAtUtc",
                d."LastError"
            FROM {qSchema}."OutboxDeliveries" d
            INNER JOIN {qSchema}."OutboxMessages" m ON m."Id" = d."OutboxMessageId"
            WHERE d."Status" = 3
            ORDER BY d."DeadLetteredAtUtc" ASC NULLS FIRST, d."CreatedAtUtc" ASC, d."Id" ASC
            LIMIT @maxCount;
            """;

        _replaySql = $"""
            UPDATE {qSchema}."OutboxDeliveries"
            SET "Status" = 0,
                "AttemptCount" = 0,
                "NextAttemptAtUtc" = now(),
                "LeaseToken" = NULL,
                "LeaseUntilUtc" = NULL,
                "DeadLetteredAtUtc" = NULL,
                "LastError" = NULL
            WHERE "Id" = ANY(@ids) AND "Status" = 3;
            """;

        _lockMessageForCancelSql = $"""
            SELECT "Id"
            FROM {qSchema}."OutboxMessages"
            WHERE "MessageId" = @messageId
            FOR UPDATE;
            """;

        _lockDeliveriesForCancelSql = $"""
            SELECT "Status"
            FROM {qSchema}."OutboxDeliveries"
            WHERE "OutboxMessageId" = @msgId
            ORDER BY "Id"
            FOR UPDATE;
            """;

        _deleteCancelledMessageSql = $"""
            DELETE FROM {qSchema}."OutboxMessages"
            WHERE "Id" = @msgId;
            """;
    }

    public Task<IReadOnlyList<ClaimedOutboxDelivery>> Claim(
        int batchSize,
        TimeSpan leaseDuration,
        IReadOnlyCollection<string> transportNames,
        CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(batchSize, 0);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(leaseDuration, TimeSpan.Zero);
        ArgumentNullException.ThrowIfNull(transportNames);

        var distinctTransports = new List<string>(transportNames.Count);
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var t in transportNames)
        {
            if (!string.IsNullOrWhiteSpace(t) && t.Length <= MaxTransportNameLength && seen.Add(t))
            {
                distinctTransports.Add(t);
            }
        }

        if (distinctTransports.Count == 0)
        {
            return Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>(Array.Empty<ClaimedOutboxDelivery>());
        }

        var transportArray = distinctTransports.ToArray();
        return ExecuteWithConflictRetry(
            ct => ClaimOnceAsync(batchSize, leaseDuration, transportArray, ct),
            _logger,
            cancellationToken);
    }

    private async Task<IReadOnlyList<ClaimedOutboxDelivery>> ClaimOnceAsync(
        int batchSize,
        TimeSpan leaseDuration,
        string[] transports,
        CancellationToken cancellationToken)
    {
        var claimed = new List<ClaimedOutboxDelivery>();

        var conn = new NpgsqlConnection(_connectionString);
        await using (conn.ConfigureAwait(false))
        {
            await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
            var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken).ConfigureAwait(false);
            await using (tx.ConfigureAwait(false))
            {
                var cmd = conn.CreateCommand();
                await using (cmd.ConfigureAwait(false))
                {
                    cmd.Transaction = tx;
                    cmd.CommandText = _claimSql;
                    cmd.Parameters.Add("@batchSize", NpgsqlDbType.Integer).Value = batchSize;
                    cmd.Parameters.Add("@leaseDuration", NpgsqlDbType.Interval).Value = leaseDuration;
                    cmd.Parameters.Add("@transports", NpgsqlDbType.Array | NpgsqlDbType.Varchar).Value = transports;

                    var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                    await using (reader.ConfigureAwait(false))
                    {
                        while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                        {
                            var deliveryId = reader.GetGuid(0);
                            var leaseToken = reader.GetGuid(1);
                            var attemptCount = reader.GetInt32(2);
                            var transportName = reader.GetString(3);
                            var destination = reader.GetString(4);
                            var routingKey = reader.IsDBNull(5) ? null : reader.GetString(5);
                            var envelope = ReadEnvelopeOrInvalid(reader);

                            claimed.Add(new ClaimedOutboxDelivery(
                                deliveryId,
                                leaseToken,
                                attemptCount,
                                transportName,
                                destination,
                                routingKey,
                                envelope));
                        }
                    }
                }

                if (_testHooks?.BeforeClaimCommit is { } beforeCommit)
                {
                    await beforeCommit().ConfigureAwait(false);
                }

                await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
            }
        }

        return claimed;
    }

    public Task<bool> MarkPublished(
        Guid deliveryId,
        Guid leaseToken,
        CancellationToken cancellationToken = default)
    {
        return ExecuteWithConflictRetry(
            async ct =>
            {
                var conn = new NpgsqlConnection(_connectionString);
                await using (conn.ConfigureAwait(false))
                {
                    await conn.OpenAsync(ct).ConfigureAwait(false);
                    var cmd = conn.CreateCommand();
                    await using (cmd.ConfigureAwait(false))
                    {
                        cmd.CommandText = _markPublishedSql;
                        cmd.Parameters.Add("@id", NpgsqlDbType.Uuid).Value = deliveryId;
                        cmd.Parameters.Add("@leaseToken", NpgsqlDbType.Uuid).Value = leaseToken;
                        var rows = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                        return rows == 1;
                    }
                }
            },
            _logger,
            cancellationToken);
    }

    public async Task<IReadOnlyList<Guid>> MarkPublishedBatch(
        IReadOnlyList<OutboxLeaseRef> deliveries,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(deliveries);
        if (deliveries.Count > MaxBatchMarkCount)
        {
            throw new ArgumentOutOfRangeException(
                nameof(deliveries),
                deliveries.Count,
                $"MarkPublishedBatch supports at most {MaxBatchMarkCount} deliveries per call.");
        }

        if (deliveries.Count == 0)
        {
            return Array.Empty<Guid>();
        }

        List<Guid>? lost = null;
        for (var offset = 0; offset < deliveries.Count; offset += MaxBatchMarkChunkSize)
        {
            var chunkCount = Math.Min(MaxBatchMarkChunkSize, deliveries.Count - offset);
            var ids = new Guid[chunkCount];
            var tokens = new Guid[chunkCount];
            for (var i = 0; i < chunkCount; i++)
            {
                var item = deliveries[offset + i];
                ids[i] = item.DeliveryId;
                tokens[i] = item.LeaseToken;
            }

            var updated = await ExecuteWithConflictRetry(
                ct => MarkPublishedBatchChunkAsync(ids, tokens, ct),
                _logger,
                cancellationToken).ConfigureAwait(false);

            for (var i = 0; i < chunkCount; i++)
            {
                var deliveryId = ids[i];
                if (!updated.Contains(deliveryId))
                {
                    lost ??= [];
                    lost.Add(deliveryId);
                }
            }
        }

        return lost is null ? Array.Empty<Guid>() : lost;
    }

    private async Task<HashSet<Guid>> MarkPublishedBatchChunkAsync(
        Guid[] ids,
        Guid[] tokens,
        CancellationToken cancellationToken)
    {
        var updated = new HashSet<Guid>();
        var conn = new NpgsqlConnection(_connectionString);
        await using (conn.ConfigureAwait(false))
        {
            await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
            var cmd = conn.CreateCommand();
            await using (cmd.ConfigureAwait(false))
            {
                cmd.CommandText = _markPublishedBatchSql;
                cmd.Parameters.Add("@ids", NpgsqlDbType.Array | NpgsqlDbType.Uuid).Value = ids;
                cmd.Parameters.Add("@tokens", NpgsqlDbType.Array | NpgsqlDbType.Uuid).Value = tokens;

                var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                await using (reader.ConfigureAwait(false))
                {
                    while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                    {
                        updated.Add(reader.GetGuid(0));
                    }
                }
            }
        }

        return updated;
    }

    public Task<bool> Reschedule(
        Guid deliveryId,
        Guid leaseToken,
        TimeSpan delay,
        string error,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(error);
        if (delay < TimeSpan.Zero)
        {
            delay = TimeSpan.Zero;
        }

        var truncatedError = PostgreSqlSchemaValidation.TruncateError(error);
        return ExecuteWithConflictRetry(
            async ct =>
            {
                var conn = new NpgsqlConnection(_connectionString);
                await using (conn.ConfigureAwait(false))
                {
                    await conn.OpenAsync(ct).ConfigureAwait(false);
                    var cmd = conn.CreateCommand();
                    await using (cmd.ConfigureAwait(false))
                    {
                        cmd.CommandText = _rescheduleSql;
                        cmd.Parameters.Add("@id", NpgsqlDbType.Uuid).Value = deliveryId;
                        cmd.Parameters.Add("@leaseToken", NpgsqlDbType.Uuid).Value = leaseToken;
                        cmd.Parameters.Add("@delay", NpgsqlDbType.Interval).Value = delay;
                        cmd.Parameters.Add("@error", NpgsqlDbType.Varchar, 4000).Value = truncatedError;
                        var rows = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                        return rows == 1;
                    }
                }
            },
            _logger,
            cancellationToken);
    }

    public Task<bool> MarkDeadLettered(
        Guid deliveryId,
        Guid leaseToken,
        string error,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(error);

        var truncatedError = PostgreSqlSchemaValidation.TruncateError(error);
        return ExecuteWithConflictRetry(
            async ct =>
            {
                var conn = new NpgsqlConnection(_connectionString);
                await using (conn.ConfigureAwait(false))
                {
                    await conn.OpenAsync(ct).ConfigureAwait(false);
                    var cmd = conn.CreateCommand();
                    await using (cmd.ConfigureAwait(false))
                    {
                        cmd.CommandText = _markDeadLetteredSql;
                        cmd.Parameters.Add("@id", NpgsqlDbType.Uuid).Value = deliveryId;
                        cmd.Parameters.Add("@leaseToken", NpgsqlDbType.Uuid).Value = leaseToken;
                        cmd.Parameters.Add("@error", NpgsqlDbType.Varchar, 4000).Value = truncatedError;
                        var rows = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                        return rows == 1;
                    }
                }
            },
            _logger,
            cancellationToken);
    }

    public Task<bool> ReleaseLease(
        Guid deliveryId,
        Guid leaseToken,
        CancellationToken cancellationToken = default)
    {
        return ExecuteWithConflictRetry(
            async ct =>
            {
                var conn = new NpgsqlConnection(_connectionString);
                await using (conn.ConfigureAwait(false))
                {
                    await conn.OpenAsync(ct).ConfigureAwait(false);
                    var cmd = conn.CreateCommand();
                    await using (cmd.ConfigureAwait(false))
                    {
                        cmd.CommandText = _releaseLeaseSql;
                        cmd.Parameters.Add("@id", NpgsqlDbType.Uuid).Value = deliveryId;
                        cmd.Parameters.Add("@leaseToken", NpgsqlDbType.Uuid).Value = leaseToken;
                        var rows = await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                        return rows == 1;
                    }
                }
            },
            _logger,
            cancellationToken);
    }

    public async Task<OutboxStatistics> GetStatistics(CancellationToken cancellationToken = default)
    {
        var conn = new NpgsqlConnection(_connectionString);
        await using (conn.ConfigureAwait(false))
        {
            await conn.OpenAsync(cancellationToken).ConfigureAwait(false);

            // Use a single REPEATABLE READ snapshot so pending/leased counts, dead-lettered count, and oldest age agree cleanly.
            var tx = await conn.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken).ConfigureAwait(false);
            await using (tx.ConfigureAwait(false))
            {
                long pending = 0;
                long leased = 0;
                long deadLettered = 0;
                TimeSpan? oldestPendingAge = null;

                var cmd1 = conn.CreateCommand();
                await using (cmd1.ConfigureAwait(false))
                {
                    cmd1.Transaction = tx;
                    cmd1.CommandText = _statCountsSql;
                    var reader = await cmd1.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                    await using (reader.ConfigureAwait(false))
                    {
                        if (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                        {
                            pending = reader.IsDBNull(0) ? 0 : reader.GetInt64(0);
                            leased = reader.IsDBNull(1) ? 0 : reader.GetInt64(1);
                        }
                    }
                }

                var cmd2 = conn.CreateCommand();
                await using (cmd2.ConfigureAwait(false))
                {
                    cmd2.Transaction = tx;
                    cmd2.CommandText = _statDeadLetteredSql;
                    var dlqObj = await cmd2.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
                    deadLettered = dlqObj is null or DBNull ? 0 : Convert.ToInt64(dlqObj, System.Globalization.CultureInfo.InvariantCulture);
                }

                if (pending > 0)
                {
                    var cmd3 = conn.CreateCommand();
                    await using (cmd3.ConfigureAwait(false))
                    {
                        cmd3.Transaction = tx;
                        cmd3.CommandText = _statOldestPendingSql;
                        var ageObj = await cmd3.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
                        if (ageObj is not null and not DBNull)
                        {
                            var seconds = Convert.ToDouble(ageObj, System.Globalization.CultureInfo.InvariantCulture);
                            oldestPendingAge = TimeSpan.FromSeconds(Math.Max(0.0, seconds));
                        }
                    }
                }

                await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
                return new OutboxStatistics(pending, leased, deadLettered, oldestPendingAge);
            }
        }
    }

    public async Task<IReadOnlyList<OutboxDeadLetteredDelivery>> GetDeadLettered(
        int maxCount,
        CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maxCount, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(maxCount, MaxDeadLetterQueryCount);

        var items = new List<OutboxDeadLetteredDelivery>();
        var conn = new NpgsqlConnection(_connectionString);
        await using (conn.ConfigureAwait(false))
        {
            await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
            var cmd = conn.CreateCommand();
            await using (cmd.ConfigureAwait(false))
            {
                cmd.CommandText = _getDeadLetteredSql;
                cmd.Parameters.Add("@maxCount", NpgsqlDbType.Integer).Value = maxCount;

                var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                await using (reader.ConfigureAwait(false))
                {
                    while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                    {
                        items.Add(new OutboxDeadLetteredDelivery(
                            DeliveryId: reader.GetGuid(0),
                            MessageId: reader.GetString(1),
                            MessageType: reader.GetString(2),
                            SchemaVersion: reader.GetInt32(3),
                            TransportName: reader.GetString(4),
                            Destination: reader.GetString(5),
                            AttemptCount: reader.GetInt32(6),
                            DeadLetteredAtUtc: reader.IsDBNull(7) ? null : DateTime.SpecifyKind(reader.GetDateTime(7), DateTimeKind.Utc),
                            LastError: reader.IsDBNull(8) ? null : reader.GetString(8)));
                    }
                }
            }
        }

        return items;
    }

    public Task<int> Replay(
        IReadOnlyCollection<Guid> deliveryIds,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(deliveryIds);
        if (deliveryIds.Count > MaxReplayIdsCount)
        {
            throw new ArgumentOutOfRangeException(
                nameof(deliveryIds),
                deliveryIds.Count,
                $"Replay supports at most {MaxReplayIdsCount} delivery identifiers per call.");
        }

        if (deliveryIds.Count == 0)
        {
            return Task.FromResult(0);
        }

        var distinctIds = deliveryIds.Distinct().ToArray();
        return ExecuteWithConflictRetry(
            async ct =>
            {
                var conn = new NpgsqlConnection(_connectionString);
                await using (conn.ConfigureAwait(false))
                {
                    await conn.OpenAsync(ct).ConfigureAwait(false);
                    var cmd = conn.CreateCommand();
                    await using (cmd.ConfigureAwait(false))
                    {
                        cmd.CommandText = _replaySql;
                        cmd.Parameters.Add("@ids", NpgsqlDbType.Array | NpgsqlDbType.Uuid).Value = distinctIds;
                        return await cmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                    }
                }
            },
            _logger,
            cancellationToken);
    }

    public Task<bool> CancelScheduled(string messageId, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(messageId);
        if (string.IsNullOrWhiteSpace(messageId))
        {
            throw new ArgumentException("MessageId must not be empty or whitespace.", nameof(messageId));
        }

        if (messageId.Length > MaxMessageIdLength)
        {
            return Task.FromResult(false);
        }

        return ExecuteWithConflictRetry(
            async ct =>
            {
                var conn = new NpgsqlConnection(_connectionString);
                await using (conn.ConfigureAwait(false))
                {
                    await conn.OpenAsync(ct).ConfigureAwait(false);
                    var tx = await conn.BeginTransactionAsync(IsolationLevel.ReadCommitted, ct).ConfigureAwait(false);
                    await using (tx.ConfigureAwait(false))
                    {
                        Guid outboxMsgId;
                        var findCmd = conn.CreateCommand();
                        await using (findCmd.ConfigureAwait(false))
                        {
                            findCmd.Transaction = tx;
                            findCmd.CommandText = _lockMessageForCancelSql;
                            findCmd.Parameters.Add("@messageId", NpgsqlDbType.Varchar, MaxMessageIdLength).Value = messageId;
                            var idObj = await findCmd.ExecuteScalarAsync(ct).ConfigureAwait(false);
                            if (idObj is not Guid foundId)
                            {
                                return false;
                            }

                            outboxMsgId = foundId;
                        }

                        var allPending = true;
                        var lockDeliveriesCmd = conn.CreateCommand();
                        await using (lockDeliveriesCmd.ConfigureAwait(false))
                        {
                            lockDeliveriesCmd.Transaction = tx;
                            lockDeliveriesCmd.CommandText = _lockDeliveriesForCancelSql;
                            lockDeliveriesCmd.Parameters.Add("@msgId", NpgsqlDbType.Uuid).Value = outboxMsgId;

                            var reader = await lockDeliveriesCmd.ExecuteReaderAsync(ct).ConfigureAwait(false);
                            await using (reader.ConfigureAwait(false))
                            {
                                while (await reader.ReadAsync(ct).ConfigureAwait(false))
                                {
                                    if (reader.GetInt16(0) != (short)OutboxDeliveryStatus.Pending)
                                    {
                                        allPending = false;
                                        break;
                                    }
                                }
                            }
                        }

                        if (!allPending)
                        {
                            return false;
                        }

                        int deletedRows;
                        var deleteCmd = conn.CreateCommand();
                        await using (deleteCmd.ConfigureAwait(false))
                        {
                            deleteCmd.Transaction = tx;
                            deleteCmd.CommandText = _deleteCancelledMessageSql;
                            deleteCmd.Parameters.Add("@msgId", NpgsqlDbType.Uuid).Value = outboxMsgId;
                            deletedRows = await deleteCmd.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                        }

                        await tx.CommitAsync(ct).ConfigureAwait(false);
                        return deletedRows == 1;
                    }
                }
            },
            _logger,
            cancellationToken);
    }

    internal static async Task<T> ExecuteWithConflictRetry<T>(
        Func<CancellationToken, Task<T>> operation,
        ILogger logger,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(operation);
        ArgumentNullException.ThrowIfNull(logger);

        for (var attempt = 0; ; attempt++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                return await operation(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException && TryGetTransientSqlState(ex, out var sqlState))
            {
                if (attempt >= ConflictBackoffs.Length)
                {
                    throw CreateDeadlockRetryExhaustedException();
                }

                PostgreSqlLog.RetryingTransientConflict(logger, sqlState, attempt + 1, ConflictBackoffs.Length);
                var baseDelay = ConflictBackoffs[attempt];
                var multiplier = 0.5 + Random.Shared.NextDouble();
                var delay = TimeSpan.FromTicks((long)Math.Round(baseDelay.Ticks * multiplier, MidpointRounding.AwayFromZero));
                await Task.Delay(delay, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    internal static MessagingException CreateDeadlockRetryExhaustedException()
    {
        var exception = new MessagingException("The operation was chosen as a deadlock victim repeatedly.");
        exception.Data[DeadlockRetryExhaustedDataKey] = true;
        return exception;
    }

    internal static bool IsTransientConflict(Exception exception) =>
        TryGetTransientSqlState(exception, out _);

    private static bool TryGetTransientSqlState(Exception exception, out string sqlState)
    {
        for (var current = exception; current is not null; current = current.InnerException)
        {
            if (current is PostgresException pgEx
                && (string.Equals(pgEx.SqlState, PostgresErrorCodes.DeadlockDetected, StringComparison.Ordinal)
                    || string.Equals(pgEx.SqlState, PostgresErrorCodes.SerializationFailure, StringComparison.Ordinal)))
            {
                sqlState = pgEx.SqlState!;
                return true;
            }
        }

        sqlState = string.Empty;
        return false;
    }

    private static MessageEnvelope ReadEnvelopeOrInvalid(NpgsqlDataReader reader)
    {
        if (reader.IsDBNull(6)
            || reader.IsDBNull(7)
            || reader.IsDBNull(8)
            || reader.IsDBNull(9)
            || reader.IsDBNull(10)
            || reader.IsDBNull(11)
            || reader.IsDBNull(12))
        {
            return CreateInvalidEnvelopeSentinel();
        }

        var messageId = reader.GetString(6);
        var messageType = reader.GetString(7);
        var schemaVersion = reader.GetInt32(8);
        var contentType = reader.GetString(9);
        var payload = reader.GetString(10);
        var headersJson = reader.GetString(11);
        var createdAtUtc = DateTime.SpecifyKind(reader.GetDateTime(12), DateTimeKind.Utc);
        var correlationId = reader.IsDBNull(13) ? null : reader.GetString(13);
        var causationId = reader.IsDBNull(14) ? null : reader.GetString(14);
        var traceParent = reader.IsDBNull(15) ? null : reader.GetString(15);
        var tenantId = reader.IsDBNull(16) ? null : reader.GetString(16);
        var partitionKey = reader.IsDBNull(17) ? null : reader.GetString(17);

        if (!TryDeserializeHeaders(headersJson, out var headers))
        {
            return CreateInvalidEnvelopeSentinel();
        }

        var body = Encoding.UTF8.GetBytes(payload);
        return new MessageEnvelope(
            MessageId: messageId,
            MessageType: messageType,
            SchemaVersion: schemaVersion,
            ContentType: contentType,
            CreatedAtUtc: new DateTimeOffset(createdAtUtc),
            CorrelationId: correlationId,
            CausationId: causationId,
            TraceParent: traceParent,
            TenantId: tenantId,
            PartitionKey: partitionKey,
            Headers: headers,
            Body: body);
    }

    private static bool TryDeserializeHeaders(string headersJson, out IReadOnlyDictionary<string, string> headers)
    {
        if (string.IsNullOrWhiteSpace(headersJson) || headersJson == "{}")
        {
            headers = EmptyHeaders;
            return true;
        }

        try
        {
            using var doc = JsonDocument.Parse(headersJson);
            if (doc.RootElement.ValueKind != JsonValueKind.Object)
            {
                headers = EmptyHeaders;
                return false;
            }

            var dict = new Dictionary<string, string>(StringComparer.Ordinal);
            foreach (var prop in doc.RootElement.EnumerateObject())
            {
                if (prop.Value.ValueKind != JsonValueKind.String)
                {
                    headers = EmptyHeaders;
                    return false;
                }

                dict[prop.Name] = prop.Value.GetString()!;
            }

            headers = dict;
            return true;
        }
        catch (JsonException)
        {
            headers = EmptyHeaders;
            return false;
        }
    }

    private static MessageEnvelope CreateInvalidEnvelopeSentinel() =>
        new(
            MessageId: string.Empty,
            MessageType: string.Empty,
            SchemaVersion: 0,
            ContentType: string.Empty,
            CreatedAtUtc: DateTimeOffset.UnixEpoch,
            CorrelationId: null,
            CausationId: null,
            TraceParent: null,
            TenantId: null,
            PartitionKey: null,
            Headers: EmptyHeaders,
            Body: ReadOnlyMemory<byte>.Empty);
}
