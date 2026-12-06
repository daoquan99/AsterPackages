using System.Data;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Options;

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
            WHERE EXISTS (SELECT 1 FROM [messaging].[OutboxDeliveries] d WHERE d.OutboxMessageId = m.Id)
              AND NOT EXISTS (SELECT 1 FROM [messaging].[OutboxDeliveries] d WHERE d.OutboxMessageId = m.Id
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
            SELECT TOP (1) tp.query_plan
            FROM sys.dm_exec_query_stats qs
            CROSS APPLY sys.dm_exec_sql_text(qs.sql_handle) t
            CROSS APPLY sys.dm_exec_text_query_plan(qs.plan_handle, qs.statement_start_offset, qs.statement_end_offset) tp
            CROSS APPLY sys.dm_exec_plan_attributes(qs.plan_handle) pa
            WHERE pa.attribute = N'dbid'
              AND TRY_CAST(pa.value AS int) = DB_ID()
              AND SUBSTRING(
                    t.text,
                    (qs.statement_start_offset / 2) + 1,
                    ((CASE qs.statement_end_offset WHEN -1 THEN DATALENGTH(t.text) ELSE qs.statement_end_offset END - qs.statement_start_offset) / 2) + 1
                  ) LIKE N'%TOP (@batch)%'
              AND t.text LIKE N'%OutboxDeliveries%'
              AND t.text NOT LIKE N'%dm_exec_query_stats%'
            ORDER BY qs.last_execution_time DESC;
            """);
        Assert.False(string.IsNullOrEmpty(plan), "Cleanup plan not found in the plan cache.");
        Assert.True(
            plan!.Contains("PhysicalOp=\"Index Spool\"", StringComparison.Ordinal)
                || (plan.Contains("PhysicalOp=\"Hash Match\"", StringComparison.Ordinal) && plan.Contains("Right Anti Semi Join", StringComparison.Ordinal)),
            "Optimizer no longer builds an Index Spool / Hash Right Anti Semi Join over OutboxDeliveries; this race test is no longer meaningful — re-derive the repro.");

        Assert.Equal(1, await db.QueryScalarAsync<int>($"SELECT COUNT(*) FROM [messaging].[OutboxMessages] WHERE Id = '{VictimId}';"));
        Assert.Equal(1, await db.QueryScalarAsync<int>($"SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] WHERE OutboxMessageId = '{VictimId}';"));

        // Defect class 5: the returned count must equal the rows actually deleted (no double counting).
        var remaining = await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages];");
        Assert.Equal(SeedRows + 1 - remaining, deleted);
        Assert.InRange(deleted, eligible, BatchSize - 1);
    }

    [Fact]
    public async Task DeletePublishedOlderThan_ReturnedCount_EqualsActualDeletedRows_AndStopsPartialBatchLoop()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true, enableRcsi: false);

        // Seed 5 eligible old published messages + 1 pending + 1 recent published.
        await db.ExecuteSqlAsync("""
            SET NOCOUNT ON;
            DECLARE @now datetime2(7) = SYSUTCDATETIME();
            DECLARE @old datetime2(7) = DATEADD(hour, -2, @now);
            DECLARE @recent datetime2(7) = DATEADD(minute, -5, @now);

            DECLARE @i int = 1;
            WHILE @i <= 5
            BEGIN
                DECLARE @mid uniqueidentifier = NEWID();
                INSERT [messaging].[OutboxMessages] (Id, MessageId, MessageType, SchemaVersion, ContentType, Payload, Headers, CreatedAtUtc)
                VALUES (@mid, CONCAT(N'batch-old-', @i), N'T', 1, N'application/json', N'{}', N'{}', @old);
                INSERT [messaging].[OutboxDeliveries] (Id, OutboxMessageId, TransportName, Destination, Status, AttemptCount, PublishedAtUtc, CreatedAtUtc, NextAttemptAtUtc)
                VALUES (NEWID(), @mid, N'mem', N'publish:T/v1', 2, 1, @old, @old, @old);
                SET @i += 1;
            END;

            DECLARE @pend uniqueidentifier = NEWID();
            INSERT [messaging].[OutboxMessages] (Id, MessageId, MessageType, SchemaVersion, ContentType, Payload, Headers, CreatedAtUtc)
            VALUES (@pend, N'batch-pending', N'T', 1, N'application/json', N'{}', N'{}', @old);
            INSERT [messaging].[OutboxDeliveries] (Id, OutboxMessageId, TransportName, Destination, Status, AttemptCount, PublishedAtUtc, CreatedAtUtc, NextAttemptAtUtc)
            VALUES (NEWID(), @pend, N'mem', N'publish:T/v1', 0, 0, NULL, @old, @old);

            DECLARE @rec uniqueidentifier = NEWID();
            INSERT [messaging].[OutboxMessages] (Id, MessageId, MessageType, SchemaVersion, ContentType, Payload, Headers, CreatedAtUtc)
            VALUES (@rec, N'batch-recent', N'T', 1, N'application/json', N'{}', N'{}', @recent);
            INSERT [messaging].[OutboxDeliveries] (Id, OutboxMessageId, TransportName, Destination, Status, AttemptCount, PublishedAtUtc, CreatedAtUtc, NextAttemptAtUtc)
            VALUES (NEWID(), @rec, N'mem', N'publish:T/v1', 2, 1, @recent, @recent, @recent);
            """);

        var store = new SqlServerMessagingCleanupStore(db.ConnectionString, "messaging");

        // SET NOCOUNT ON must suppress the @candidates INSERT count so ExecuteNonQueryAsync returns only rows deleted.
        Assert.Equal(3, await store.DeletePublishedOlderThan(TimeSpan.FromHours(1), batchSize: 3));
        Assert.Equal(2, await store.DeletePublishedOlderThan(TimeSpan.FromHours(1), batchSize: 3));
        Assert.Equal(0, await store.DeletePublishedOlderThan(TimeSpan.FromHours(1), batchSize: 3));
        Assert.Equal(2, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages];"));

        // Seed 5 more eligible rows and verify MessagingCleanupService terminates on partial batch (2 < 3) with exact total 5.
        await db.ExecuteSqlAsync("""
            SET NOCOUNT ON;
            DECLARE @old datetime2(7) = DATEADD(hour, -2, SYSUTCDATETIME());
            DECLARE @i int = 1;
            WHILE @i <= 5
            BEGIN
                DECLARE @mid uniqueidentifier = NEWID();
                INSERT [messaging].[OutboxMessages] (Id, MessageId, MessageType, SchemaVersion, ContentType, Payload, Headers, CreatedAtUtc)
                VALUES (@mid, CONCAT(N'svc-old-', @i), N'T', 1, N'application/json', N'{}', N'{}', @old);
                INSERT [messaging].[OutboxDeliveries] (Id, OutboxMessageId, TransportName, Destination, Status, AttemptCount, PublishedAtUtc, CreatedAtUtc, NextAttemptAtUtc)
                VALUES (NEWID(), @mid, N'mem', N'publish:T/v1', 2, 1, @old, @old, @old);
                SET @i += 1;
            END;
            """);

        var service = new MessagingCleanupService(
            Options.Create(new MessagingCleanupOptions
            {
                Enabled = true,
                PublishedOutboxRetention = TimeSpan.FromHours(1),
                ProcessedInboxRetention = TimeSpan.FromHours(1),
                BatchSize = 3,
                MaxBatchesPerRun = 10,
            }),
            store);

        Assert.Equal(5, await service.RunOnceAsync(CancellationToken.None));
        Assert.Equal(2, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages];"));
        Assert.Equal(2, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxDeliveries];"));
    }

    [Fact]
    public async Task DeletePublishedOlderThan_AgeZero_AndCreatedAtUtcAheadOfCutoff_DeletesPublishedOnly()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true, enableRcsi: false);

        // OutboxMessages.CreatedAtUtc is stamped from app TimeProvider while PublishedAtUtc is stamped by SQL Server.
        // With age = 0 (allowed by IMessagingCleanupStore) or app clock ahead of DB clock, CreatedAtUtc can be >= @cutoff
        // even when every delivery is Published with PublishedAtUtc < @cutoff.
        await db.ExecuteSqlAsync("""
            SET NOCOUNT ON;
            DECLARE @now datetime2(7) = SYSUTCDATETIME();
            DECLARE @pastPub datetime2(7) = DATEADD(second, -10, @now);
            DECLARE @futureCreated datetime2(7) = DATEADD(minute, 5, @now);
            DECLARE @futurePub datetime2(7) = DATEADD(minute, 5, @now);

            DECLARE @mAhead uniqueidentifier = NEWID();
            INSERT [messaging].[OutboxMessages] (Id, MessageId, MessageType, SchemaVersion, ContentType, Payload, Headers, CreatedAtUtc)
            VALUES (@mAhead, N'age0-ahead-created', N'T', 1, N'application/json', N'{}', N'{}', @futureCreated);
            INSERT [messaging].[OutboxDeliveries] (Id, OutboxMessageId, TransportName, Destination, Status, AttemptCount, PublishedAtUtc, CreatedAtUtc, NextAttemptAtUtc)
            VALUES (NEWID(), @mAhead, N'mem', N'publish:T/v1', 2, 1, @pastPub, @futureCreated, @pastPub);

            DECLARE @mPast uniqueidentifier = NEWID();
            INSERT [messaging].[OutboxMessages] (Id, MessageId, MessageType, SchemaVersion, ContentType, Payload, Headers, CreatedAtUtc)
            VALUES (@mPast, N'age0-past-created', N'T', 1, N'application/json', N'{}', N'{}', @pastPub);
            INSERT [messaging].[OutboxDeliveries] (Id, OutboxMessageId, TransportName, Destination, Status, AttemptCount, PublishedAtUtc, CreatedAtUtc, NextAttemptAtUtc)
            VALUES (NEWID(), @mPast, N'mem', N'publish:T/v1', 2, 1, @pastPub, @pastPub, @pastPub);

            DECLARE @mPending uniqueidentifier = NEWID();
            INSERT [messaging].[OutboxMessages] (Id, MessageId, MessageType, SchemaVersion, ContentType, Payload, Headers, CreatedAtUtc)
            VALUES (@mPending, N'age0-pending', N'T', 1, N'application/json', N'{}', N'{}', DATEADD(hour, -1, @now));
            INSERT [messaging].[OutboxDeliveries] (Id, OutboxMessageId, TransportName, Destination, Status, AttemptCount, PublishedAtUtc, CreatedAtUtc, NextAttemptAtUtc)
            VALUES (NEWID(), @mPending, N'mem', N'publish:T/v1', 0, 0, NULL, DATEADD(hour, -1, @now), @now);

            DECLARE @mFuturePub uniqueidentifier = NEWID();
            INSERT [messaging].[OutboxMessages] (Id, MessageId, MessageType, SchemaVersion, ContentType, Payload, Headers, CreatedAtUtc)
            VALUES (@mFuturePub, N'age0-future-pub', N'T', 1, N'application/json', N'{}', N'{}', @pastPub);
            INSERT [messaging].[OutboxDeliveries] (Id, OutboxMessageId, TransportName, Destination, Status, AttemptCount, PublishedAtUtc, CreatedAtUtc, NextAttemptAtUtc)
            VALUES (NEWID(), @mFuturePub, N'mem', N'publish:T/v1', 2, 1, @futurePub, @pastPub, @pastPub);
            """);

        var store = new SqlServerMessagingCleanupStore(db.ConnectionString, "messaging");
        var deleted = await store.DeletePublishedOlderThan(TimeSpan.Zero, batchSize: 100);

        Assert.Equal(2, deleted);
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages] WHERE MessageId IN (N'age0-ahead-created', N'age0-past-created');"));
        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages] WHERE MessageId = N'age0-pending';"));
        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages] WHERE MessageId = N'age0-future-pub';"));
        Assert.Equal(2, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxDeliveries];"));
    }

    [Fact]
    public async Task DeletePublishedSql_Step2RecheckAlone_DeletesOnlyFullyEligibleCandidate()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true, enableRcsi: false);

        var cutoff = new DateTime(2026, 6, 15, 11, 0, 0, DateTimeKind.Utc);
        var createdOld = cutoff.AddHours(-1);
        var publishedOld = cutoff.AddMinutes(-10);

        var idPending = Guid.NewGuid();
        var idInFlight = Guid.NewGuid();
        var idRecentPublished = Guid.NewGuid();
        var idEligible = Guid.NewGuid();

        await using (var conn = new SqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = """
                SET NOCOUNT ON;
                INSERT [messaging].[OutboxMessages] (Id, MessageId, MessageType, SchemaVersion, ContentType, Payload, Headers, CreatedAtUtc)
                VALUES
                    (@idA, N'step2-status0', N'T', 1, N'application/json', N'{}', N'{}', @createdOld),
                    (@idB, N'step2-status1', N'T', 1, N'application/json', N'{}', N'{}', @createdOld),
                    (@idC, N'step2-status2-recent', N'T', 1, N'application/json', N'{}', N'{}', @createdOld),
                    (@idD, N'step2-status2-eligible', N'T', 1, N'application/json', N'{}', N'{}', @createdOld);

                INSERT [messaging].[OutboxDeliveries] (Id, OutboxMessageId, TransportName, Destination, Status, AttemptCount, PublishedAtUtc, CreatedAtUtc, NextAttemptAtUtc)
                VALUES
                    (NEWID(), @idA, N'mem', N'publish:T/v1', 0, 0, NULL, @createdOld, @createdOld),
                    (NEWID(), @idB, N'mem', N'publish:T/v1', 1, 1, NULL, @createdOld, @createdOld),
                    (NEWID(), @idC, N'mem', N'publish:T/v1', 2, 1, @cutoff, @createdOld, @createdOld),
                    (NEWID(), @idD, N'mem', N'publish:T/v1', 2, 1, @publishedOld, @createdOld, @createdOld);
                """;
            cmd.Parameters.Add("@idA", SqlDbType.UniqueIdentifier).Value = idPending;
            cmd.Parameters.Add("@idB", SqlDbType.UniqueIdentifier).Value = idInFlight;
            cmd.Parameters.Add("@idC", SqlDbType.UniqueIdentifier).Value = idRecentPublished;
            cmd.Parameters.Add("@idD", SqlDbType.UniqueIdentifier).Value = idEligible;
            cmd.Parameters.Add("@createdOld", SqlDbType.DateTime2).Value = createdOld;
            cmd.Parameters.Add("@cutoff", SqlDbType.DateTime2).Value = cutoff;
            cmd.Parameters.Add("@publishedOld", SqlDbType.DateTime2).Value = publishedOld;
            await cmd.ExecuteNonQueryAsync();
        }

        var store = new SqlServerMessagingCleanupStore(db.ConnectionString, "messaging");
        const string marker = "SET NOCOUNT OFF;";
        var markerIndex = store.DeletePublishedSql.IndexOf(marker, StringComparison.Ordinal);
        Assert.True(markerIndex >= 0, "Expected SET NOCOUNT OFF; marker in DeletePublishedSql.");
        var step2Sql = store.DeletePublishedSql[(markerIndex + marker.Length)..];

        int deleted;
        await using (var conn = new SqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = $"""
                SET NOCOUNT ON;
                DECLARE @candidates TABLE (Id uniqueidentifier NOT NULL PRIMARY KEY);
                INSERT @candidates (Id) VALUES (@idA), (@idB), (@idC), (@idD);
                SET NOCOUNT OFF;
                {step2Sql}
                """;
            cmd.Parameters.Add("@cutoff", SqlDbType.DateTime2).Value = cutoff;
            cmd.Parameters.Add("@idA", SqlDbType.UniqueIdentifier).Value = idPending;
            cmd.Parameters.Add("@idB", SqlDbType.UniqueIdentifier).Value = idInFlight;
            cmd.Parameters.Add("@idC", SqlDbType.UniqueIdentifier).Value = idRecentPublished;
            cmd.Parameters.Add("@idD", SqlDbType.UniqueIdentifier).Value = idEligible;
            deleted = await cmd.ExecuteNonQueryAsync();
        }

        Assert.Equal(1, deleted);

        foreach (var survivingId in new[] { idPending, idInFlight, idRecentPublished })
        {
            Assert.Equal(1, await db.QueryScalarAsync<int>($"SELECT COUNT(*) FROM [messaging].[OutboxMessages] WHERE Id = '{survivingId}';"));
            Assert.Equal(1, await db.QueryScalarAsync<int>($"SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] WHERE OutboxMessageId = '{survivingId}';"));
        }

        Assert.Equal(0, await db.QueryScalarAsync<int>($"SELECT COUNT(*) FROM [messaging].[OutboxMessages] WHERE Id = '{idEligible}';"));
        Assert.Equal(0, await db.QueryScalarAsync<int>($"SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] WHERE OutboxMessageId = '{idEligible}';"));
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
