namespace Aster.Messaging.Persistence.SqlServer;

internal sealed partial class SqlServerMessagingCleanupStore
{
    public Task<int> DeleteCompletedSagasOlderThan(
        TimeSpan age,
        int batchSize,
        CancellationToken cancellationToken = default)
    {
        ValidateCleanupArgs(age, batchSize);
        SqlServerOutboxStore.SplitDuration(age, out var ageSec, out var ageMs);

        return SqlServerOutboxStore.ExecuteWithDeadlockRetry(
            ct => ExecuteDeleteAsync(_deleteCompletedSagasSql, ageSec, ageMs, batchSize, ct),
            cancellationToken);
    }

    private static string BuildDeleteCompletedSagasSql(string validatedSchema, string nowExpr) =>
        $"""
        DECLARE @cutoff datetime2(7) = DATEADD(second, -@ageSec, DATEADD(millisecond, -@ageMs, {nowExpr}));

        ;WITH targets AS (
            SELECT TOP (@batch) SagaName, CorrelationId
            FROM [{validatedSchema}].[SagaStates]
            WHERE CompletedAtUtc IS NOT NULL
              AND CompletedAtUtc < @cutoff
            ORDER BY CompletedAtUtc
        )
        DELETE s
        FROM [{validatedSchema}].[SagaStates] s
        INNER JOIN targets t
            ON t.SagaName = s.SagaName
           AND t.CorrelationId = s.CorrelationId;
        """;
}
