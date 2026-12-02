using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;

namespace Aster.Messaging.Persistence.PostgreSql;

internal sealed class PostgreSqlMessagingCleanupStore : IMessagingCleanupStore, ISagaCleanupStore
{
    private readonly string _connectionString;
    private readonly ILogger<PostgreSqlMessagingCleanupStore> _logger;

    private readonly string _deletePublishedSql;
    private readonly string _deleteInboxSql;
    private readonly string _deleteCompletedSagasSql;

    public PostgreSqlMessagingCleanupStore(
        string connectionString,
        string schema,
        ILogger<PostgreSqlMessagingCleanupStore> logger)
    {
        _connectionString = PostgreSqlSchemaValidation.ValidateAndBuildStoreConnectionString(
            connectionString,
            disableEnlist: true,
            out _);
        PostgreSqlSchemaValidation.ValidateSchema(schema, nameof(schema));
        ArgumentNullException.ThrowIfNull(logger);

        _logger = logger;
        var qSchema = PostgreSqlSchemaValidation.QuoteIdentifier(schema);

        _deletePublishedSql = $"""
            WITH targets AS (
                SELECT m."Id"
                FROM {qSchema}."OutboxMessages" m
                WHERE EXISTS (
                    SELECT 1 FROM {qSchema}."OutboxDeliveries" d
                    WHERE d."OutboxMessageId" = m."Id"
                )
                AND NOT EXISTS (
                    SELECT 1 FROM {qSchema}."OutboxDeliveries" d
                    WHERE d."OutboxMessageId" = m."Id"
                      AND (d."Status" <> 2 OR d."PublishedAtUtc" IS NULL OR d."PublishedAtUtc" >= (now() - @age))
                )
                ORDER BY m."CreatedAtUtc" ASC
                LIMIT @batchSize
                FOR UPDATE OF m SKIP LOCKED
            )
            DELETE FROM {qSchema}."OutboxMessages" m
            USING targets t
            WHERE m."Id" = t."Id";
            """;

        _deleteInboxSql = $"""
            WITH targets AS (
                SELECT i."ConsumerName", i."TransportName", i."MessageId"
                FROM {qSchema}."InboxMessages" i
                WHERE i."ProcessedAtUtc" < (now() - @age)
                ORDER BY i."ProcessedAtUtc" ASC
                LIMIT @batchSize
                FOR UPDATE OF i SKIP LOCKED
            )
            DELETE FROM {qSchema}."InboxMessages" i
            USING targets t
            WHERE i."ConsumerName" = t."ConsumerName"
              AND i."TransportName" = t."TransportName"
              AND i."MessageId" = t."MessageId";
            """;

        _deleteCompletedSagasSql = $"""
            WITH targets AS (
                SELECT s."SagaName", s."CorrelationId"
                FROM {qSchema}."SagaStates" s
                WHERE s."CompletedAtUtc" IS NOT NULL
                  AND s."CompletedAtUtc" < (now() - @age)
                ORDER BY s."CompletedAtUtc" ASC
                LIMIT @batchSize
                FOR UPDATE OF s SKIP LOCKED
            )
            DELETE FROM {qSchema}."SagaStates" s
            USING targets t
            WHERE s."SagaName" = t."SagaName"
              AND s."CorrelationId" = t."CorrelationId";
            """;
    }

    public Task<int> DeletePublishedOlderThan(
        TimeSpan age,
        int batchSize,
        CancellationToken cancellationToken = default)
    {
        ValidateCleanupArgs(age, batchSize);
        return PostgreSqlOutboxStore.ExecuteWithConflictRetry(
            ct => ExecuteDeleteAsync(_deletePublishedSql, age, batchSize, ct),
            _logger,
            cancellationToken);
    }

    public Task<int> DeleteProcessedInboxOlderThan(
        TimeSpan age,
        int batchSize,
        CancellationToken cancellationToken = default)
    {
        ValidateCleanupArgs(age, batchSize);
        return PostgreSqlOutboxStore.ExecuteWithConflictRetry(
            ct => ExecuteDeleteAsync(_deleteInboxSql, age, batchSize, ct),
            _logger,
            cancellationToken);
    }

    public Task<int> DeleteCompletedSagasOlderThan(
        TimeSpan age,
        int batchSize,
        CancellationToken cancellationToken = default)
    {
        ValidateCleanupArgs(age, batchSize);
        return PostgreSqlOutboxStore.ExecuteWithConflictRetry(
            ct => ExecuteDeleteAsync(_deleteCompletedSagasSql, age, batchSize, ct),
            _logger,
            cancellationToken);
    }

    private async Task<int> ExecuteDeleteAsync(
        string sql,
        TimeSpan age,
        int batchSize,
        CancellationToken cancellationToken)
    {
        var conn = new NpgsqlConnection(_connectionString);
        await using (conn.ConfigureAwait(false))
        {
            await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
            var cmd = conn.CreateCommand();
            await using (cmd.ConfigureAwait(false))
            {
                cmd.CommandText = sql;
                cmd.Parameters.Add("@age", NpgsqlDbType.Interval).Value = age;
                cmd.Parameters.Add("@batchSize", NpgsqlDbType.Integer).Value = batchSize;
                return await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private static void ValidateCleanupArgs(TimeSpan age, int batchSize)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(age, TimeSpan.Zero);
        ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(batchSize, 0);
    }
}
