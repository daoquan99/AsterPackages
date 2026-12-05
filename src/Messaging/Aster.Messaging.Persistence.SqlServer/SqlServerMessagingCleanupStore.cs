using System.Data;
using Microsoft.Data.SqlClient;

namespace Aster.Messaging.Persistence.SqlServer;

internal sealed partial class SqlServerMessagingCleanupStore : IMessagingCleanupStore, ISagaCleanupStore
{
    private readonly string _connectionString;
    private readonly TimeProvider? _timeProvider;
    private readonly string _deletePublishedSql;
    private readonly string _deleteInboxSql;
    private readonly string _deleteCompletedSagasSql;

    public SqlServerMessagingCleanupStore(string connectionString, string schema, TimeProvider? timeProvider = null)
    {
        _connectionString = SqlServerSchemaValidation.ValidateAndBuildStoreConnectionString(connectionString, disableEnlist: true);
        _timeProvider = timeProvider;
        var validatedSchema = SqlServerSchemaValidation.ValidateSchema(schema, nameof(schema));

        var nowExpr = _timeProvider is null ? "SYSUTCDATETIME()" : "@now";

        // Deletes messages only when they have at least one delivery and ALL deliveries are Published
        // with PublishedAtUtc strictly older than cutoff. Driving from IX_OutboxDeliveries_Cleanup avoids
        // scanning recent/pending OutboxMessages and prevents eager-spool/READ-COMMITTED phantom deletes
        // of concurrently committed (OutboxMessage, OutboxDelivery) rows when RCSI is disabled.
        // Cascading FK removes child deliveries.
        _deletePublishedSql = $"""
            DECLARE @cutoff datetime2(7) = DATEADD(second, -@ageSec, DATEADD(millisecond, -@ageMs, {nowExpr}));

            ;WITH candidates AS (
                SELECT DISTINCT d.OutboxMessageId
                FROM [{validatedSchema}].[OutboxDeliveries] d WITH (INDEX(IX_OutboxDeliveries_Cleanup))
                WHERE d.Status = 2
                  AND d.PublishedAtUtc IS NOT NULL
                  AND d.PublishedAtUtc < @cutoff
                  AND NOT EXISTS (
                      SELECT 1
                      FROM [{validatedSchema}].[OutboxDeliveries] d2 WITH (INDEX(UX_OutboxDeliveries_Message_Transport_Destination), FORCESEEK, HOLDLOCK)
                      WHERE d2.OutboxMessageId = d.OutboxMessageId
                        AND (d2.Status <> 2 OR d2.PublishedAtUtc IS NULL OR d2.PublishedAtUtc >= @cutoff)
                  )
            ),
            targets AS (
                SELECT TOP (@batch) m.Id
                FROM candidates c
                INNER JOIN [{validatedSchema}].[OutboxMessages] m ON m.Id = c.OutboxMessageId
                ORDER BY m.CreatedAtUtc
            )
            DELETE m
            FROM [{validatedSchema}].[OutboxMessages] m
            INNER JOIN targets t ON t.Id = m.Id
            OPTION (NO_PERFORMANCE_SPOOL);
            """;

        _deleteInboxSql = $"""
            DECLARE @cutoff datetime2(7) = DATEADD(second, -@ageSec, DATEADD(millisecond, -@ageMs, {nowExpr}));

            ;WITH targets AS (
                SELECT TOP (@batch) ConsumerName, TransportName, MessageId
                FROM [{validatedSchema}].[InboxMessages]
                WHERE ProcessedAtUtc < @cutoff
                ORDER BY ProcessedAtUtc
            )
            DELETE i
            FROM [{validatedSchema}].[InboxMessages] i
            INNER JOIN targets t
                ON t.ConsumerName = i.ConsumerName
               AND t.TransportName = i.TransportName
               AND t.MessageId = i.MessageId;
            """;

        _deleteCompletedSagasSql = BuildDeleteCompletedSagasSql(validatedSchema, nowExpr);
    }

    public Task<int> DeletePublishedOlderThan(
        TimeSpan age,
        int batchSize,
        CancellationToken cancellationToken = default)
    {
        ValidateCleanupArgs(age, batchSize);
        SqlServerOutboxStore.SplitDuration(age, out var ageSec, out var ageMs);

        return SqlServerOutboxStore.ExecuteWithDeadlockRetry(
            ct => ExecuteDeleteAsync(_deletePublishedSql, ageSec, ageMs, batchSize, ct),
            cancellationToken);
    }

    public Task<int> DeleteProcessedInboxOlderThan(
        TimeSpan age,
        int batchSize,
        CancellationToken cancellationToken = default)
    {
        ValidateCleanupArgs(age, batchSize);
        SqlServerOutboxStore.SplitDuration(age, out var ageSec, out var ageMs);

        return SqlServerOutboxStore.ExecuteWithDeadlockRetry(
            ct => ExecuteDeleteAsync(_deleteInboxSql, ageSec, ageMs, batchSize, ct),
            cancellationToken);
    }

    private async Task<int> ExecuteDeleteAsync(
        string sql,
        int ageSec,
        int ageMs,
        int batchSize,
        CancellationToken cancellationToken)
    {
        var connection = new SqlConnection(_connectionString);
        await using (connection.ConfigureAwait(false))
        {
            await connection.OpenAsync(cancellationToken).ConfigureAwait(false);
            var command = connection.CreateCommand();
            await using (command.ConfigureAwait(false))
            {
                command.CommandText = sql;
                command.Parameters.Add("@batch", SqlDbType.Int).Value = batchSize;
                command.Parameters.Add("@ageSec", SqlDbType.Int).Value = ageSec;
                command.Parameters.Add("@ageMs", SqlDbType.Int).Value = ageMs;
                if (_timeProvider is not null)
                {
                    command.Parameters.Add("@now", SqlDbType.DateTime2).Value = _timeProvider.GetUtcNow().UtcDateTime;
                }

                return await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }
        }
    }

    private static void ValidateCleanupArgs(TimeSpan age, int batchSize)
    {
        if (age < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(age), age, "Retention age cannot be negative.");
        }

        if (batchSize < 1)
        {
            throw new ArgumentOutOfRangeException(nameof(batchSize), batchSize, "Batch size must be at least 1.");
        }
    }
}
