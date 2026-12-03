using System.Collections.Frozen;
using System.Data;
using System.Globalization;
using System.Text;
using System.Text.Json;
using Microsoft.Data.SqlClient;

namespace Aster.Messaging.Persistence.SqlServer;

internal sealed class SqlServerOutboxStore : IOutboxStore, IOutboxBatchStore, IOutboxAdmin
{
    private const int SqlDeadlockErrorNumber = 1205;
    private const int MaxReplayIds = 1_000;
    private const int MaxDeadLetterQueryCount = 1_000;
    private const int MaxMessageIdLength = 128;
    private const int MaxBatchMarkCount = 5_000;
    private const int MaxBatchMarkChunkSize = 500;

    private static readonly int[] BatchMarkBuckets = [8, 32, 128, 500];

    private static readonly TimeSpan[] DeadlockBackoffs =
    [
        TimeSpan.FromMilliseconds(50),
        TimeSpan.FromMilliseconds(100),
        TimeSpan.FromMilliseconds(200),
    ];

    private static readonly IReadOnlyDictionary<string, string> EmptyHeaders = new Dictionary<string, string>(StringComparer.Ordinal);

    private readonly string _connectionString;
    private readonly string _schema;
    private readonly string _markPublishedSql;
    private readonly FrozenDictionary<int, string> _markPublishedBatchSqls;
    private readonly string _rescheduleSql;
    private readonly string _markDeadLetteredSql;
    private readonly string _releaseLeaseSql;
    private readonly string _getStatisticsSql;
    private readonly string _getDeadLetteredSql;
    private readonly string _cancelScheduledSql;
    private long _deadlockRetryCount;

    internal long DeadlockRetryCount => Volatile.Read(ref _deadlockRetryCount);

    public SqlServerOutboxStore(string connectionString, string schema)
    {
        _connectionString = SqlServerSchemaValidation.ValidateAndBuildStoreConnectionString(connectionString, disableEnlist: true);
        _schema = SqlServerSchemaValidation.ValidateSchema(schema, nameof(schema));

        _markPublishedSql = $"""
            UPDATE [{_schema}].[OutboxDeliveries]
            SET Status = 2,
                PublishedAtUtc = SYSUTCDATETIME(),
                LeaseToken = NULL,
                LeaseUntilUtc = NULL,
                LastError = NULL
            WHERE Id = @id AND LeaseToken = @leaseToken AND Status = 1;
            """;

        var batchSqls = new Dictionary<int, string>(BatchMarkBuckets.Length);
        foreach (var bucket in BatchMarkBuckets)
        {
            batchSqls[bucket] = BuildMarkPublishedBatchSql(_schema, bucket);
        }

        _markPublishedBatchSqls = batchSqls.ToFrozenDictionary();

        _rescheduleSql = $"""
            UPDATE [{_schema}].[OutboxDeliveries]
            SET Status = 0,
                NextAttemptAtUtc = DATEADD(second, @delaySec, DATEADD(millisecond, @delayMs, SYSUTCDATETIME())),
                LeaseToken = NULL,
                LeaseUntilUtc = NULL,
                LastError = @error
            WHERE Id = @id AND LeaseToken = @leaseToken AND Status = 1;
            """;

        _markDeadLetteredSql = $"""
            UPDATE [{_schema}].[OutboxDeliveries]
            SET Status = 3,
                DeadLetteredAtUtc = SYSUTCDATETIME(),
                LeaseToken = NULL,
                LeaseUntilUtc = NULL,
                LastError = @error
            WHERE Id = @id AND LeaseToken = @leaseToken AND Status = 1;
            """;

        _releaseLeaseSql = $"""
            UPDATE [{_schema}].[OutboxDeliveries]
            SET Status = 0,
                AttemptCount = CASE WHEN AttemptCount > 0 THEN AttemptCount - 1 ELSE 0 END,
                NextAttemptAtUtc = SYSUTCDATETIME(),
                LeaseToken = NULL,
                LeaseUntilUtc = NULL
            WHERE Id = @id AND LeaseToken = @leaseToken AND Status = 1;
            """;

        _getStatisticsSql = BuildGetStatisticsSql(_schema);

        _getDeadLetteredSql = $"""
            SELECT TOP (@maxCount)
                d.Id,
                m.MessageId,
                m.MessageType,
                m.SchemaVersion,
                d.TransportName,
                d.Destination,
                d.AttemptCount,
                d.DeadLetteredAtUtc,
                d.LastError
            FROM [{_schema}].[OutboxDeliveries] d WITH (INDEX(IX_OutboxDeliveries_Cleanup))
            INNER JOIN [{_schema}].[OutboxMessages] m ON m.Id = d.OutboxMessageId
            WHERE d.Status = 3
            ORDER BY d.DeadLetteredAtUtc ASC, d.CreatedAtUtc ASC, d.Id ASC;
            """;

        _cancelScheduledSql = BuildCancelScheduledSql(_schema);
    }

    public Task<IReadOnlyList<ClaimedOutboxDelivery>> Claim(
        int batchSize,
        TimeSpan leaseDuration,
        IReadOnlyCollection<string> transportNames,
        CancellationToken cancellationToken = default)
    {
        if (batchSize < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(batchSize), batchSize, "Batch size must be at least 1.");
        }

        if (leaseDuration <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(leaseDuration), leaseDuration, "Lease duration must be greater than zero.");
        }

        ArgumentNullException.ThrowIfNull(transportNames);

        var distinctTransports = new List<string>(transportNames.Count);
        var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
        foreach (var name in transportNames)
        {
            if (!string.IsNullOrWhiteSpace(name) && seen.Add(name))
            {
                distinctTransports.Add(name);
            }
        }

        if (distinctTransports.Count == 0)
        {
            return Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>(Array.Empty<ClaimedOutboxDelivery>());
        }

        SplitDuration(leaseDuration, out var leaseSec, out var leaseMs);

        var paramNames = new string[distinctTransports.Count];
        for (var i = 0; i < distinctTransports.Count; i++)
        {
            paramNames[i] = string.Create(CultureInfo.InvariantCulture, $"@t{i}");
        }

        var inClause = string.Join(", ", paramNames);
        var sql = $"""
            SET NOCOUNT ON;
            SET TRANSACTION ISOLATION LEVEL READ COMMITTED;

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
                FROM [{_schema}].[OutboxDeliveries] d WITH (INDEX(IX_OutboxDeliveries_Claim), UPDLOCK, READPAST, ROWLOCK, READCOMMITTEDLOCK)
                WHERE d.Status < 2
                  AND d.NextAttemptAtUtc <= @now
                  AND d.TransportName IN ({inClause})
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
            LEFT JOIN [{_schema}].[OutboxMessages] m ON m.Id = cl.OutboxMessageId
            ORDER BY cl.NextAttemptAtUtc, cl.CreatedAtUtc, cl.Sequence, cl.Id;
            """;

        return ExecuteWithDeadlockRetry(
            ct => ClaimOnceAsync(sql, batchSize, leaseSec, leaseMs, paramNames, distinctTransports, ct),
            IsDeadlock1205,
            TimeProvider.System,
            jitterSource: null,
            onRetry: IncrementDeadlockRetryCount,
            cancellationToken: cancellationToken);
    }

    private async Task<IReadOnlyList<ClaimedOutboxDelivery>> ClaimOnceAsync(
        string sql,
        int batchSize,
        int leaseSec,
        int leaseMs,
        string[] paramNames,
        List<string> distinctTransports,
        CancellationToken cancellationToken)
    {
        var claimed = new List<ClaimedOutboxDelivery>();

        var connection = new SqlConnection(_connectionString);
        await using (connection.ConfigureAwait(false))
        {
            await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
            var transaction = (SqlTransaction)await connection.BeginTransactionAsync(IsolationLevel.ReadCommitted, cancellationToken).ConfigureAwait(false);
            await using (transaction.ConfigureAwait(false))
            {
                var command = connection.CreateCommand();
                await using (command.ConfigureAwait(false))
                {
                    command.Transaction = transaction;
                    command.CommandText = sql;
                    command.CommandType = CommandType.Text;

                    command.Parameters.Add("@batch", SqlDbType.Int).Value = batchSize;
                    command.Parameters.Add("@leaseSec", SqlDbType.Int).Value = leaseSec;
                    command.Parameters.Add("@leaseMs", SqlDbType.Int).Value = leaseMs;

                    for (var i = 0; i < distinctTransports.Count; i++)
                    {
                        command.Parameters.Add(paramNames[i], SqlDbType.NVarChar, 128).Value = distinctTransports[i];
                    }

                    var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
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

                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            }
        }

        return claimed;
    }

    public async Task<bool> MarkPublished(
        Guid deliveryId,
        Guid leaseToken,
        CancellationToken cancellationToken = default)
    {
        var connection = new SqlConnection(_connectionString);
        await using (connection.ConfigureAwait(false))
        {
            await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
            var command = connection.CreateCommand();
            await using (command.ConfigureAwait(false))
            {
                command.CommandText = _markPublishedSql;
                command.Parameters.Add("@id", SqlDbType.UniqueIdentifier).Value = deliveryId;
                command.Parameters.Add("@leaseToken", SqlDbType.UniqueIdentifier).Value = leaseToken;

                var rows = await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                return rows == 1;
            }
        }
    }

    public async Task<bool> Reschedule(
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

        SplitDuration(delay, out var delaySec, out var delayMs);

        var connection = new SqlConnection(_connectionString);
        await using (connection.ConfigureAwait(false))
        {
            await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
            var command = connection.CreateCommand();
            await using (command.ConfigureAwait(false))
            {
                command.CommandText = _rescheduleSql;
                command.Parameters.Add("@id", SqlDbType.UniqueIdentifier).Value = deliveryId;
                command.Parameters.Add("@leaseToken", SqlDbType.UniqueIdentifier).Value = leaseToken;
                command.Parameters.Add("@delaySec", SqlDbType.Int).Value = delaySec;
                command.Parameters.Add("@delayMs", SqlDbType.Int).Value = delayMs;
                command.Parameters.Add("@error", SqlDbType.NVarChar, SqlServerSchemaValidation.MaxErrorLength).Value =
                    SqlServerSchemaValidation.TruncateError(error);

                var rows = await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                return rows == 1;
            }
        }
    }

    public async Task<bool> MarkDeadLettered(
        Guid deliveryId,
        Guid leaseToken,
        string error,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(error);

        var connection = new SqlConnection(_connectionString);
        await using (connection.ConfigureAwait(false))
        {
            await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
            var command = connection.CreateCommand();
            await using (command.ConfigureAwait(false))
            {
                command.CommandText = _markDeadLetteredSql;
                command.Parameters.Add("@id", SqlDbType.UniqueIdentifier).Value = deliveryId;
                command.Parameters.Add("@leaseToken", SqlDbType.UniqueIdentifier).Value = leaseToken;
                command.Parameters.Add("@error", SqlDbType.NVarChar, SqlServerSchemaValidation.MaxErrorLength).Value =
                    SqlServerSchemaValidation.TruncateError(error);

                var rows = await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                return rows == 1;
            }
        }
    }

    public async Task<bool> ReleaseLease(
        Guid deliveryId,
        Guid leaseToken,
        CancellationToken cancellationToken = default)
    {
        var connection = new SqlConnection(_connectionString);
        await using (connection.ConfigureAwait(false))
        {
            await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
            var command = connection.CreateCommand();
            await using (command.ConfigureAwait(false))
            {
                command.CommandText = _releaseLeaseSql;
                command.Parameters.Add("@id", SqlDbType.UniqueIdentifier).Value = deliveryId;
                command.Parameters.Add("@leaseToken", SqlDbType.UniqueIdentifier).Value = leaseToken;

                var rows = await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                return rows == 1;
            }
        }
    }

    private static MessageEnvelope ReadEnvelopeOrInvalid(SqlDataReader reader)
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

    internal static void SplitDuration(TimeSpan duration, out int wholeSeconds, out int remainingMilliseconds)
    {
        var totalMs = (long)Math.Ceiling(duration.TotalMilliseconds);
        if (totalMs <= 0)
        {
            wholeSeconds = 0;
            remainingMilliseconds = 0;
            return;
        }

        var sec = totalMs / 1000L;
        if (sec > int.MaxValue)
        {
            throw new ArgumentOutOfRangeException(nameof(duration), "Duration exceeds supported SQL Server DATEADD range.");
        }

        wholeSeconds = (int)sec;
        remainingMilliseconds = (int)(totalMs % 1000L);
    }

    public async Task<OutboxStatistics> GetStatistics(CancellationToken cancellationToken = default)
    {
        var connection = new SqlConnection(_connectionString);
        await using (connection.ConfigureAwait(false))
        {
            await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
            var command = connection.CreateCommand();
            await using (command.ConfigureAwait(false))
            {
                command.CommandText = _getStatisticsSql;
                command.CommandType = CommandType.Text;

                var reader = await command.ExecuteReaderAsync(CommandBehavior.SingleRow, cancellationToken).ConfigureAwait(false);
                await using (reader.ConfigureAwait(false))
                {
                    if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                    {
                        return new OutboxStatistics(0, 0, 0, null);
                    }

                    var pending = reader.GetInt64(0);
                    var leased = reader.GetInt64(1);
                    var deadLettered = reader.GetInt64(2);
                    TimeSpan? oldestPendingAge = null;
                    if (!reader.IsDBNull(3) && !reader.IsDBNull(4))
                    {
                        var oldestDueUtc = DateTime.SpecifyKind(reader.GetDateTime(3), DateTimeKind.Utc);
                        var nowUtc = DateTime.SpecifyKind(reader.GetDateTime(4), DateTimeKind.Utc);
                        oldestPendingAge = nowUtc > oldestDueUtc ? nowUtc - oldestDueUtc : TimeSpan.Zero;
                    }

                    return new OutboxStatistics(pending, leased, deadLettered, oldestPendingAge);
                }
            }
        }
    }

    public async Task<IReadOnlyList<OutboxDeadLetteredDelivery>> GetDeadLettered(
        int maxCount,
        CancellationToken cancellationToken = default)
    {
        if (maxCount is < 1 or > MaxDeadLetterQueryCount)
        {
            throw new ArgumentOutOfRangeException(
                nameof(maxCount),
                maxCount,
                $"maxCount must be between 1 and {MaxDeadLetterQueryCount}.");
        }

        var results = new List<OutboxDeadLetteredDelivery>();
        var connection = new SqlConnection(_connectionString);
        await using (connection.ConfigureAwait(false))
        {
            await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
            var command = connection.CreateCommand();
            await using (command.ConfigureAwait(false))
            {
                command.CommandText = _getDeadLetteredSql;
                command.Parameters.Add("@maxCount", SqlDbType.Int).Value = maxCount;

                var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                await using (reader.ConfigureAwait(false))
                {
                    while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                    {
                        var deliveryId = reader.GetGuid(0);
                        var messageId = reader.GetString(1);
                        var messageType = reader.GetString(2);
                        var schemaVersion = reader.GetInt32(3);
                        var transportName = reader.GetString(4);
                        var destination = reader.GetString(5);
                        var attemptCount = reader.GetInt32(6);
                        DateTime? deadLetteredAtUtc = reader.IsDBNull(7)
                            ? null
                            : DateTime.SpecifyKind(reader.GetDateTime(7), DateTimeKind.Utc);
                        var lastError = reader.IsDBNull(8) ? null : reader.GetString(8);

                        results.Add(new OutboxDeadLetteredDelivery(
                            deliveryId,
                            messageId,
                            messageType,
                            schemaVersion,
                            transportName,
                            destination,
                            attemptCount,
                            deadLetteredAtUtc,
                            lastError));
                    }
                }
            }
        }

        return results;
    }

    public Task<int> Replay(
        IReadOnlyCollection<Guid> deliveryIds,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(deliveryIds);
        if (deliveryIds.Count > MaxReplayIds)
        {
            throw new ArgumentOutOfRangeException(
                nameof(deliveryIds),
                deliveryIds.Count,
                $"Cannot replay more than {MaxReplayIds} delivery IDs in a single call.");
        }

        if (deliveryIds.Count == 0)
        {
            return Task.FromResult(0);
        }

        var distinctIds = new List<Guid>(deliveryIds.Count);
        var seen = new HashSet<Guid>();
        foreach (var id in deliveryIds)
        {
            if (seen.Add(id))
            {
                distinctIds.Add(id);
            }
        }

        var paramNames = new string[distinctIds.Count];
        for (var i = 0; i < distinctIds.Count; i++)
        {
            paramNames[i] = string.Create(CultureInfo.InvariantCulture, $"@p{i}");
        }

        var sql = $"""
            UPDATE [{_schema}].[OutboxDeliveries]
            SET Status = 0,
                AttemptCount = 0,
                NextAttemptAtUtc = SYSUTCDATETIME(),
                LeaseToken = NULL,
                LeaseUntilUtc = NULL,
                DeadLetteredAtUtc = NULL,
                LastError = NULL
            WHERE Id IN ({string.Join(", ", paramNames)}) AND Status = 3;
            """;

        return ExecuteWithDeadlockRetry(
            async ct =>
            {
                var connection = new SqlConnection(_connectionString);
                await using (connection.ConfigureAwait(false))
                {
                    await connection.OpenAsync(ct).ConfigureAwait(false);
                    var command = connection.CreateCommand();
                    await using (command.ConfigureAwait(false))
                    {
                        command.CommandText = sql;
                        for (var i = 0; i < distinctIds.Count; i++)
                        {
                            command.Parameters.Add(paramNames[i], SqlDbType.UniqueIdentifier).Value = distinctIds[i];
                        }

                        return await command.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                    }
                }
            },
            IsDeadlock1205,
            TimeProvider.System,
            jitterSource: null,
            onRetry: IncrementDeadlockRetryCount,
            cancellationToken: cancellationToken);
    }

    public Task<bool> CancelScheduled(
        string messageId,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(messageId);
        if (messageId.Length > MaxMessageIdLength)
        {
            return Task.FromResult(false);
        }

        return ExecuteWithDeadlockRetry(
            async ct =>
            {
                var connection = new SqlConnection(_connectionString);
                await using (connection.ConfigureAwait(false))
                {
                    await connection.OpenAsync(ct).ConfigureAwait(false);
                    var command = connection.CreateCommand();
                    await using (command.ConfigureAwait(false))
                    {
                        command.CommandText = _cancelScheduledSql;
                        command.Parameters.Add("@id", SqlDbType.NVarChar, MaxMessageIdLength).Value = messageId;

                        var rows = await command.ExecuteNonQueryAsync(ct).ConfigureAwait(false);
                        return rows > 0;
                    }
                }
            },
            IsDeadlock1205,
            TimeProvider.System,
            jitterSource: null,
            onRetry: IncrementDeadlockRetryCount,
            cancellationToken: cancellationToken);
    }

    internal static string BuildGetStatisticsSql(string schema)
    {
        var validated = SqlServerSchemaValidation.ValidateSchema(schema, nameof(schema));
        return $"""
            DECLARE @now datetime2(7) = SYSUTCDATETIME();
            SELECT
                (SELECT COUNT_BIG(*) FROM [{validated}].[OutboxDeliveries] WITH (INDEX(IX_OutboxDeliveries_Cleanup)) WHERE Status = 0) AS PendingCount,
                (SELECT COUNT_BIG(*) FROM [{validated}].[OutboxDeliveries] WITH (INDEX(IX_OutboxDeliveries_Cleanup)) WHERE Status = 1) AS LeasedCount,
                (SELECT COUNT_BIG(*) FROM [{validated}].[OutboxDeliveries] WITH (INDEX(IX_OutboxDeliveries_Cleanup)) WHERE Status = 3) AS DeadLetteredCount,
                (SELECT TOP (1) NextAttemptAtUtc FROM [{validated}].[OutboxDeliveries] WITH (INDEX(IX_OutboxDeliveries_Claim)) WHERE Status < 2 AND Status = 0 AND NextAttemptAtUtc <= @now ORDER BY NextAttemptAtUtc ASC) AS OldestDueUtc,
                @now AS NowUtc;
            """;
    }

    internal static string BuildCancelScheduledSql(string schema)
    {
        var validated = SqlServerSchemaValidation.ValidateSchema(schema, nameof(schema));
        return $"""
            DELETE m
            FROM [{validated}].[OutboxMessages] m
            WHERE m.MessageId = @id
              AND NOT EXISTS (
                  SELECT 1
                  FROM [{validated}].[OutboxDeliveries] d WITH (UPDLOCK, HOLDLOCK)
                  WHERE d.OutboxMessageId = m.Id
                    AND d.Status <> 0
              );
            """;
    }

    private void IncrementDeadlockRetryCount() => Interlocked.Increment(ref _deadlockRetryCount);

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
            var bucket = SelectBatchBucket(chunkCount);
            var sql = _markPublishedBatchSqls[bucket];
            var chunkOffset = offset;

            var updated = await ExecuteWithDeadlockRetry(
                ct => MarkPublishedBatchChunkAsync(sql, bucket, deliveries, chunkOffset, chunkCount, ct),
                IsDeadlock1205,
                TimeProvider.System,
                jitterSource: null,
                onRetry: IncrementDeadlockRetryCount,
                cancellationToken: cancellationToken).ConfigureAwait(false);

            for (var i = 0; i < chunkCount; i++)
            {
                var deliveryId = deliveries[chunkOffset + i].DeliveryId;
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
        string sql,
        int bucket,
        IReadOnlyList<OutboxLeaseRef> deliveries,
        int offset,
        int count,
        CancellationToken cancellationToken)
    {
        var updated = new HashSet<Guid>();
        var connection = new SqlConnection(_connectionString);
        await using (connection.ConfigureAwait(false))
        {
            await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
            var command = connection.CreateCommand();
            await using (command.ConfigureAwait(false))
            {
                command.CommandText = sql;
                for (var i = 0; i < bucket; i++)
                {
                    var idParam = command.Parameters.Add("@i" + i.ToString(CultureInfo.InvariantCulture), SqlDbType.UniqueIdentifier);
                    var tokParam = command.Parameters.Add("@t" + i.ToString(CultureInfo.InvariantCulture), SqlDbType.UniqueIdentifier);
                    if (i < count)
                    {
                        var item = deliveries[offset + i];
                        idParam.Value = item.DeliveryId;
                        tokParam.Value = item.LeaseToken;
                    }
                    else
                    {
                        idParam.Value = Guid.Empty;
                        tokParam.Value = Guid.Empty;
                    }
                }

                var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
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

    private static int SelectBatchBucket(int count)
    {
        foreach (var bucket in BatchMarkBuckets)
        {
            if (count <= bucket)
            {
                return bucket;
            }
        }

        return MaxBatchMarkChunkSize;
    }

    private static string BuildMarkPublishedBatchSql(string schema, int rowCount)
    {
        var sb = new StringBuilder(rowCount * 16 + 256);
        sb.Append("UPDATE d SET Status = 2, PublishedAtUtc = SYSUTCDATETIME(), LeaseToken = NULL, LeaseUntilUtc = NULL, LastError = NULL ");
        sb.Append("OUTPUT inserted.Id FROM [").Append(schema).Append("].[OutboxDeliveries] d WITH (ROWLOCK) JOIN (VALUES ");
        for (var i = 0; i < rowCount; i++)
        {
            if (i > 0)
            {
                sb.Append(',');
            }

            var idx = i.ToString(CultureInfo.InvariantCulture);
            sb.Append("(@i").Append(idx).Append(",@t").Append(idx).Append(')');
        }

        sb.Append(") v(Id, LeaseToken) ON d.Id = v.Id AND d.LeaseToken = v.LeaseToken ");
        sb.Append("WHERE d.Status = 1 AND v.Id <> '00000000-0000-0000-0000-000000000000';");
        return sb.ToString();
    }

    internal static Task<T> ExecuteWithDeadlockRetry<T>(
        Func<CancellationToken, Task<T>> operation,
        CancellationToken cancellationToken = default) =>
        ExecuteWithDeadlockRetry(operation, IsDeadlock1205, TimeProvider.System, jitterSource: null, onRetry: null, cancellationToken);

    internal static async Task<T> ExecuteWithDeadlockRetry<T>(
        Func<CancellationToken, Task<T>> operation,
        Func<Exception, bool> isDeadlock,
        TimeProvider timeProvider,
        Func<double>? jitterSource = null,
        Action? onRetry = null,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(operation);
        ArgumentNullException.ThrowIfNull(isDeadlock);
        ArgumentNullException.ThrowIfNull(timeProvider);

        for (var attempt = 0; ; attempt++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                return await operation(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException && isDeadlock(ex))
            {
                if (attempt >= DeadlockBackoffs.Length)
                {
                    throw CreateDeadlockRetryExhaustedException();
                }

                onRetry?.Invoke();
                var baseDelay = DeadlockBackoffs[attempt];
                var sample = Math.Clamp(jitterSource?.Invoke() ?? Random.Shared.NextDouble(), 0.0, 1.0);
                var multiplier = 0.5 + sample;
                var delay = TimeSpan.FromTicks((long)Math.Round(baseDelay.Ticks * multiplier, MidpointRounding.AwayFromZero));
                await Task.Delay(delay, timeProvider, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    /// <summary>
    /// Creates the exception thrown when SQL 1205 retries are exhausted. It carries an internal marker in
    /// <see cref="Exception.Data"/> (key <see cref="DeadlockRetryExhaustedDataKey"/>) so the cleanup hosted service
    /// can distinguish it from any other <see cref="MessagingException"/> without exposing a new public type.
    /// </summary>
    internal static MessagingException CreateDeadlockRetryExhaustedException()
    {
        var exception = new MessagingException("The operation was chosen as a deadlock victim repeatedly.");
        exception.Data[DeadlockRetryExhaustedDataKey] = true;
        return exception;
    }

    /// <summary>Must match <c>MessagingCleanupService.DeadlockRetryExhaustedDataKey</c> in the EF Core package.</summary>
    internal const string DeadlockRetryExhaustedDataKey = "Aster.Messaging.Persistence.DeadlockRetryExhausted";

    internal static bool IsDeadlock1205(Exception exception)
    {
        for (var current = exception; current is not null; current = current.InnerException)
        {
            if (current is SqlException sqlEx)
            {
                if (sqlEx.Number == SqlDeadlockErrorNumber)
                {
                    return true;
                }

                foreach (SqlError err in sqlEx.Errors)
                {
                    if (err.Number == SqlDeadlockErrorNumber)
                    {
                        return true;
                    }
                }
            }
        }

        return false;
    }
}
