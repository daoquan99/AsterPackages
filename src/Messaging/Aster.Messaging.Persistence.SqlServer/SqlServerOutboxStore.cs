using System.Data;
using System.Globalization;
using System.Text;
using System.Text.Json;
using Microsoft.Data.SqlClient;

namespace Aster.Messaging.Persistence.SqlServer;

internal sealed class SqlServerOutboxStore : IOutboxStore
{
    private static readonly IReadOnlyDictionary<string, string> EmptyHeaders = new Dictionary<string, string>(StringComparer.Ordinal);

    private readonly string _connectionString;
    private readonly string _schema;
    private readonly string _markPublishedSql;
    private readonly string _rescheduleSql;
    private readonly string _markDeadLetteredSql;
    private readonly string _releaseLeaseSql;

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
    }

    public async Task<IReadOnlyList<ClaimedOutboxDelivery>> Claim(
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
            return Array.Empty<ClaimedOutboxDelivery>();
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
                CreatedAtUtc datetime2(7) NOT NULL
            );

            WITH c AS (
                SELECT TOP (@batch)
                    d.Id,
                    d.Status,
                    d.LeaseToken,
                    d.LeaseUntilUtc,
                    d.NextAttemptAtUtc,
                    d.CreatedAtUtc,
                    d.AttemptCount,
                    d.TransportName,
                    d.Destination,
                    d.RoutingKey,
                    d.OutboxMessageId
                FROM [{_schema}].[OutboxDeliveries] d WITH (INDEX(IX_OutboxDeliveries_Claim), UPDLOCK, READPAST, ROWLOCK, READCOMMITTEDLOCK)
                WHERE d.Status < 2
                  AND d.NextAttemptAtUtc <= @now
                  AND d.TransportName IN ({inClause})
                ORDER BY d.NextAttemptAtUtc, d.CreatedAtUtc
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
                inserted.CreatedAtUtc
            INTO @claimed (Id, LeaseToken, AttemptCount, TransportName, Destination, RoutingKey, OutboxMessageId, NextAttemptAtUtc, CreatedAtUtc);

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
            ORDER BY cl.NextAttemptAtUtc, cl.CreatedAtUtc, cl.Id;
            """;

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

    internal static Task<T> ExecuteWithDeadlockRetry<T>(
        Func<CancellationToken, Task<T>> operation,
        CancellationToken cancellationToken = default) =>
        throw new NotImplementedException("Planned: w2-persistence");
}
