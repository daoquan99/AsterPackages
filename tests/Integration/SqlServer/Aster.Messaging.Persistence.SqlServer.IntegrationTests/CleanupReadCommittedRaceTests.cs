using System.Data;
using Microsoft.Data.SqlClient;

namespace Aster.Messaging.Persistence.SqlServer.IntegrationTests;

/// <summary>
/// p12-cleanup-fix: under READ COMMITTED with RCSI OFF the published-outbox cleanup must never delete a message
/// whose (pending) delivery committed while the cleanup statement was running. Deterministic interleaving:
/// an uncommitted blocker row parks the cleanup scan on a lock, the victim commits, then the blocker rolls back.
/// </summary>
[Collection(SqlServerTestGroup.Name)]
public sealed class CleanupReadCommittedRaceTests(SqlServerContainerFixture fixture)
{
    private const int SeedRows = 200_000;
    private const int StepSeconds = 5;

    // Rows older than the cutoff are i > AgeSeconds / StepSeconds; 98% of them are eligible => ~3,000 (< batch).
    private const int AgeSeconds = (SeedRows - 3_060) * StepSeconds;
    private const int BatchSize = 5_000;

    // The blocker sits inside the eligible window (older than the cutoff) so the scan reaches it with or without
    // the CreatedAtUtc < @cutoff range guard.
    private const int BlockerOffsetSeconds = AgeSeconds + 2_500;

    private static readonly Guid VictimId = Guid.Parse("11111111-2222-3333-4444-555555555555");

    [Theory]
    [Trait("Category", "Slow")]
    [InlineData(0)] // victim created "now" (the reported scenario)
    [InlineData(AgeSeconds + 1_000)] // victim CreatedAtUtc older than the cutoff (app clock behind the DB clock)
    public async Task DeletePublishedOlderThan_RcsiOff_NeverDeletesMessageWhosePendingDeliveryCommittedMidStatement(int victimOffsetSeconds)
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true, enableRcsi: false);
        Assert.False(await db.QueryScalarAsync<bool>(
            "SELECT is_read_committed_snapshot_on FROM sys.databases WHERE name = DB_NAME();"));

        await SeedAsync(db);
        var eligible = await db.QueryScalarAsync<int>($"""
            DECLARE @cutoff datetime2(7) = DATEADD(second, -{AgeSeconds}, SYSUTCDATETIME());
            SELECT COUNT(*) FROM [messaging].[OutboxMessages] m
            WHERE NOT EXISTS (SELECT 1 FROM [messaging].[OutboxDeliveries] d WHERE d.OutboxMessageId = m.Id
                              AND (d.Status <> 2 OR d.PublishedAtUtc IS NULL OR d.PublishedAtUtc >= @cutoff));
            """);
        Assert.InRange(eligible, 2_000, BatchSize - 1); // the sweep must scan up to the newest rows

        var store = new SqlServerMessagingCleanupStore(db.ConnectionString, "messaging");

        // Connection B: uncommitted blocker message inside the eligible window.
        await using var blocker = new SqlConnection(db.ConnectionString);
        await blocker.OpenAsync();
        var blockerSpid = await ScalarAsync<short>(blocker, null, "SELECT CAST(@@SPID AS smallint);");
        await using var blockerTx = (SqlTransaction)await blocker.BeginTransactionAsync();
        await ExecAsync(blocker, blockerTx, $"""
            INSERT [messaging].[OutboxMessages] (Id, MessageId, MessageType, SchemaVersion, ContentType, Payload, Headers, CreatedAtUtc)
            VALUES (NEWID(), N'blocker', N'T', 1, N'application/json', N'{"{}"}', N'{"{}"}', DATEADD(second, -{BlockerOffsetSeconds}, SYSUTCDATETIME()));
            """);

        var cleanup = Task.Run(() => store.DeletePublishedOlderThan(TimeSpan.FromSeconds(AgeSeconds), BatchSize));

        // Wait (no sleeps-as-synchronization) until the cleanup session is parked on the blocker's lock.
        await using (var monitor = new SqlConnection(db.ConnectionString))
        {
            await monitor.OpenAsync();
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(60);
            while (true)
            {
                var waiting = await ScalarAsync<int>(monitor, null, $"""
                    SELECT COUNT(*) FROM sys.dm_exec_requests
                    WHERE database_id = DB_ID() AND blocking_session_id = {blockerSpid} AND wait_type LIKE N'LCK_M_%';
                    """);
                if (waiting > 0)
                {
                    break;
                }

                if (cleanup.IsCompleted)
                {
                    await cleanup;
                    Assert.Fail("Cleanup completed without blocking on the uncommitted blocker row; the interleaving was not exercised.");
                }

                Assert.True(DateTime.UtcNow < deadline, "Cleanup session never waited on the blocker lock within 60 s.");
                await Task.Delay(20);
            }
        }

        // Connection C: victim message + pending delivery committed atomically while the cleanup statement is parked.
        await using (var writer = new SqlConnection(db.ConnectionString))
        {
            await writer.OpenAsync();
            await using var writerTx = (SqlTransaction)await writer.BeginTransactionAsync();
            await ExecAsync(writer, writerTx, $"""
                DECLARE @created datetime2(7) = DATEADD(second, -{victimOffsetSeconds}, SYSUTCDATETIME());
                INSERT [messaging].[OutboxMessages] (Id, MessageId, MessageType, SchemaVersion, ContentType, Payload, Headers, CreatedAtUtc)
                VALUES ('{VictimId}', N'victim', N'T', 1, N'application/json', N'{"{}"}', N'{"{}"}', @created);
                INSERT [messaging].[OutboxDeliveries] (Id, OutboxMessageId, TransportName, Destination, Status, AttemptCount, NextAttemptAtUtc, CreatedAtUtc)
                VALUES (NEWID(), '{VictimId}', N'mem', N'publish:T/v1', 0, 0, @created, @created);
                """);
            await writerTx.CommitAsync();
        }

        await blockerTx.RollbackAsync();
        var deleted = await cleanup.WaitAsync(TimeSpan.FromSeconds(60));

        // Precondition: the race-prone plan shape (OutboxDeliveries materialized before the OutboxMessages scan)
        // must still be what the optimizer picked, otherwise this test would pass vacuously.
        var plan = await db.QueryScalarAsync<string>("""
            SELECT TOP (1) CAST(p.query_plan AS nvarchar(max))
            FROM sys.dm_exec_query_stats qs
            CROSS APPLY sys.dm_exec_sql_text(qs.sql_handle) t
            CROSS APPLY sys.dm_exec_query_plan(qs.plan_handle) p
            WHERE t.dbid = DB_ID() AND t.text LIKE N'%TOP (@batch)%' AND t.text LIKE N'%OutboxDeliveries%' AND t.text NOT LIKE N'%dm_exec_query_stats%';
            """);
        Assert.False(string.IsNullOrEmpty(plan), "Cleanup plan not found in the plan cache.");
        Assert.True(
            plan!.Contains("PhysicalOp=\"Index Spool\"", StringComparison.Ordinal)
                || (plan.Contains("PhysicalOp=\"Hash Match\"", StringComparison.Ordinal) && plan.Contains("Anti Semi Join", StringComparison.Ordinal)),
            "Optimizer no longer builds an Index Spool / Hash anti semi join over OutboxDeliveries; this race test is no longer meaningful — re-derive the repro.");

        Assert.Equal(1, await db.QueryScalarAsync<int>($"SELECT COUNT(*) FROM [messaging].[OutboxMessages] WHERE Id = '{VictimId}';"));
        Assert.Equal(1, await db.QueryScalarAsync<int>($"SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] WHERE OutboxMessageId = '{VictimId}';"));

        // Defect class 5: the returned count must equal the rows actually deleted (no double counting).
        var remaining = await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages];");
        Assert.Equal(SeedRows + 1 - remaining, deleted);
        Assert.InRange(deleted, eligible, BatchSize - 1);
    }

    private static async Task SeedAsync(TestDatabase db)
    {
        await db.ExecuteSqlAsync($"""
            SET NOCOUNT ON;
            DECLARE @now datetime2(7) = SYSUTCDATETIME();
            CREATE TABLE #s (i int NOT NULL PRIMARY KEY, mid uniqueidentifier NOT NULL, did uniqueidentifier NOT NULL);
            INSERT #s (i, mid, did)
            SELECT TOP ({SeedRows}) ROW_NUMBER() OVER (ORDER BY (SELECT NULL)), NEWID(), NEWID()
            FROM sys.all_objects a CROSS JOIN sys.all_objects b;

            INSERT [messaging].[OutboxMessages] (Id, MessageId, MessageType, SchemaVersion, ContentType, Payload, Headers, CreatedAtUtc)
            SELECT mid, CONCAT(N'm', i), N'T', 1, N'application/json', N'{"{}"}', N'{"{}"}', DATEADD(second, -i * {StepSeconds}, @now) FROM #s;

            INSERT [messaging].[OutboxDeliveries] (Id, OutboxMessageId, TransportName, Destination, Status, AttemptCount, PublishedAtUtc, CreatedAtUtc, NextAttemptAtUtc)
            SELECT did, mid, N'mem', N'publish:T/v1',
                   CASE WHEN i % 100 < 98 THEN 2 WHEN i % 100 = 98 THEN 0 ELSE 1 END, 1,
                   CASE WHEN i % 100 < 98 THEN DATEADD(second, -i * {StepSeconds} + 1, @now) END,
                   DATEADD(second, -i * {StepSeconds}, @now), @now
            FROM #s;

            UPDATE STATISTICS [messaging].[OutboxDeliveries] WITH FULLSCAN;
            UPDATE STATISTICS [messaging].[OutboxMessages] WITH FULLSCAN;
            """);
    }

    private static async Task ExecAsync(SqlConnection conn, SqlTransaction? tx, string sql)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = sql;
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task<T> ScalarAsync<T>(SqlConnection conn, SqlTransaction? tx, string sql)
    {
        await using var cmd = conn.CreateCommand();
        cmd.Transaction = tx;
        cmd.CommandText = sql;
        var result = await cmd.ExecuteScalarAsync();
        return (T)Convert.ChangeType(result!, typeof(T), System.Globalization.CultureInfo.InvariantCulture);
    }
}
