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

    internal string DeletePublishedSql => _deletePublishedSql;

    public SqlServerMessagingCleanupStore(string connectionString, string schema, TimeProvider? timeProvider = null)
    {
        _connectionString = SqlServerSchemaValidation.ValidateAndBuildStoreConnectionString(connectionString, disableEnlist: true);
        _timeProvider = timeProvider;
        var validatedSchema = SqlServerSchemaValidation.ValidateSchema(schema, nameof(schema));

        var nowExpr = _timeProvider is null ? "SYSUTCDATETIME()" : "@now";

        // Deletes messages only when they have at least one delivery and ALL deliveries are Published
        // with PublishedAtUtc strictly older than cutoff. Cascading FK removes child deliveries.
        // Under READ COMMITTED with RCSI OFF, Step 1's NOT EXISTS may probe an OutboxDeliveries
        // Index Spool / Hash Anti Semi Join built before a concurrent writer commits a pending message.
        // Step 2's NOT EXISTS recheck on @candidates runs after Step 1 completes and is alone sufficient
        // for correctness (deliveries insert atomically with the message; Status=2/PublishedAtUtc are
        // terminal). We intentionally omit m.CreatedAtUtc < @cutoff: CreatedAtUtc uses app TimeProvider
        // while PublishedAtUtc uses SYSUTCDATETIME(), and age=0 is allowed, so CreatedAtUtc >= @cutoff
        // can still be eligible (and CreatedAtUtc < @cutoff would not protect clock-behind rows).
        // SET NOCOUNT ON/OFF prevents ExecuteNonQueryAsync from summing the @candidates insert count.
        _deletePublishedSql = $"""
            DECLARE @cutoff datetime2(7) = DATEADD(second, -@ageSec, DATEADD(millisecond, -@ageMs, {nowExpr}));

            SET NOCOUNT ON;
            DECLARE @candidates TABLE (Id uniqueidentifier NOT NULL PRIMARY KEY);
            INSERT @candidates (Id)
            SELECT TOP (@batch) m.Id
            FROM [{validatedSchema}].[OutboxMessages] m
            WHERE EXISTS (
                SELECT 1
                FROM [{validatedSchema}].[OutboxDeliveries] d
                WHERE d.OutboxMessageId = m.Id
            )
            AND NOT EXISTS (
                SELECT 1
                FROM [{validatedSchema}].[OutboxDeliveries] d
                WHERE d.OutboxMessageId = m.Id
                  AND (d.Status <> 2 OR d.PublishedAtUtc IS NULL OR d.PublishedAtUtc >= @cutoff)
            )
            ORDER BY m.CreatedAtUtc;
            SET NOCOUNT OFF;

            DELETE m
            FROM [{validatedSchema}].[OutboxMessages] m
            INNER JOIN @candidates c ON c.Id = m.Id
            WHERE NOT EXISTS (
                SELECT 1
                FROM [{validatedSchema}].[OutboxDeliveries] d
                WHERE d.OutboxMessageId = m.Id
                  AND (d.Status <> 2 OR d.PublishedAtUtc IS NULL OR d.PublishedAtUtc >= @cutoff)
            );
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
