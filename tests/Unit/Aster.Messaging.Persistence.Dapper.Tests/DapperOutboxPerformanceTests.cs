using System.Collections;
using System.Data;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using Aster.Messaging.Persistence.Dapper.PostgreSql;
using Aster.Messaging.Persistence.Dapper.SqlServer;
using Dapper;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Npgsql;
using Xunit;

namespace Aster.Messaging.Persistence.Dapper.Tests;

public sealed class DapperOutboxPerformanceTests
{
    [Fact]
    public async Task SqlServer_EnqueueSingle_ProducesByteIdenticalCommandText_AndDistinctSavepointParameters()
    {
        using var conn = new InspectingDbConnection(useSqlParams: true);
        conn.Open();
        using var tx = conn.BeginTransaction();
        var provider = new SqlServerDapperPersistenceProvider();

        var createdUtc = new DateTime(2026, 12, 7, 8, 0, 0, DateTimeKind.Utc);
        var msg1 = CreateMessage(1, createdUtc);
        var del1 = new[]
        {
            CreateDelivery(msg1.Id, 0, scheduledUtc: null, routingKey: "rk-1"),
            CreateDelivery(msg1.Id, 1, scheduledUtc: createdUtc.AddMinutes(5), routingKey: null),
        };
        var msg2 = CreateMessage(2, createdUtc.AddSeconds(1));
        var del2 = new[]
        {
            CreateDelivery(msg2.Id, 0, scheduledUtc: null, routingKey: "rk-2"),
            CreateDelivery(msg2.Id, 1, scheduledUtc: createdUtc.AddMinutes(10), routingKey: null),
        };

        await provider.EnqueueSingleAsync(conn, tx, "messaging", msg1, del1, TimeSpan.FromSeconds(30), CancellationToken.None);
        await provider.EnqueueSingleAsync(conn, tx, "messaging", msg2, del2, TimeSpan.FromSeconds(30), CancellationToken.None);

        Assert.Equal(2, conn.RecordedCommands.Count);
        var cmd1 = conn.RecordedCommands[0];
        var cmd2 = conn.RecordedCommands[1];

        Assert.Equal(cmd1.CommandText, cmd2.CommandText);
        Assert.DoesNotContain("aster_", cmd1.CommandText, StringComparison.Ordinal);
        Assert.Contains("@savepointName", cmd1.CommandText, StringComparison.Ordinal);

        var sp1 = Assert.Single(cmd1.Parameters, p => p.ParameterName == "@savepointName");
        var sp2 = Assert.Single(cmd2.Parameters, p => p.ParameterName == "@savepointName");
        Assert.Equal(DbType.String, sp1.DbType);
        Assert.Equal(32, sp1.Size);
        var sp1Name = Assert.IsType<string>(sp1.Value);
        var sp2Name = Assert.IsType<string>(sp2.Value);
        Assert.Matches(@"\Aaster_[0-9a-f]{24}\z", sp1Name);
        Assert.Matches(@"\Aaster_[0-9a-f]{24}\z", sp2Name);
        Assert.NotEqual(sp1Name, sp2Name);
    }

    [Fact]
    public async Task SqlServer_EnqueueBatchMultiRow_MergesSavepointIntoFirstInsert_WithConstantCommandText()
    {
        using var conn = new InspectingDbConnection(useSqlParams: true);
        conn.Open();
        using var tx = conn.BeginTransaction();
        var provider = new SqlServerDapperPersistenceProvider();

        var createdUtc = new DateTime(2026, 12, 7, 8, 0, 0, DateTimeKind.Utc);
        var (msgs1, dels1) = CreateBatch(16, createdUtc, startOrdinal: 0);
        var (msgs2, dels2) = CreateBatch(16, createdUtc.AddSeconds(1), startOrdinal: 100);

        await provider.EnqueueBatchMultiRowAsync(conn, tx, "messaging", msgs1, dels1, TimeSpan.FromSeconds(30), CancellationToken.None);
        await provider.EnqueueBatchMultiRowAsync(conn, tx, "messaging", msgs2, dels2, TimeSpan.FromSeconds(30), CancellationToken.None);

        // Merged savepoint into first INSERT batch => 2 commands per 16-message batch (4 total), not 3 per batch.
        Assert.Equal(4, conn.RecordedCommands.Count);

        var batch1MsgCmd = conn.RecordedCommands[0];
        var batch1DelCmd = conn.RecordedCommands[1];
        var batch2MsgCmd = conn.RecordedCommands[2];
        var batch2DelCmd = conn.RecordedCommands[3];

        Assert.Equal(batch1MsgCmd.CommandText, batch2MsgCmd.CommandText);
        Assert.Equal(batch1DelCmd.CommandText, batch2DelCmd.CommandText);
        Assert.Contains("SAVE TRANSACTION", batch1MsgCmd.CommandText, StringComparison.Ordinal);
        Assert.Contains("INSERT INTO [messaging].[OutboxMessages]", batch1MsgCmd.CommandText, StringComparison.Ordinal);
        Assert.Contains("INSERT INTO [messaging].[OutboxDeliveries]", batch1DelCmd.CommandText, StringComparison.Ordinal);
        Assert.DoesNotContain("aster_", batch1MsgCmd.CommandText, StringComparison.Ordinal);

        var sp1 = Assert.Single(batch1MsgCmd.Parameters, p => p.ParameterName == "@savepointName").Value as string;
        var sp2 = Assert.Single(batch2MsgCmd.Parameters, p => p.ParameterName == "@savepointName").Value as string;
        Assert.NotNull(sp1);
        Assert.NotNull(sp2);
        Assert.NotEqual(sp1, sp2);
    }

    [Fact]
    public async Task PostgreSql_EnqueueSingle_And_BatchMultiRow_DoNotPolluteDapperQueryCache_AndMergeSavepointInBatch()
    {
        const string isolatedSchema = "h2_pg_cache_probe";
        using var conn = new InspectingDbConnection(useSqlParams: false);
        conn.Open();
        using var tx = conn.BeginTransaction();
        var provider = new PostgreSqlDapperPersistenceProvider(
            Options.Create(new AsterDapperMessagingOptions { ConnectionString = "Host=localhost;Database=UnitTest;Include Error Detail=false" }),
            NullLogger<PostgreSqlDapperPersistenceProvider>.Instance);

        var createdUtc = new DateTime(2026, 12, 7, 8, 0, 0, DateTimeKind.Utc);

        for (var i = 0; i < 5; i++)
        {
            var msg = CreateMessage(i, createdUtc);
            var del = new[] { CreateDelivery(msg.Id, 0, scheduledUtc: null, routingKey: null) };
            await provider.EnqueueSingleAsync(conn, tx, isolatedSchema, msg, del, TimeSpan.FromSeconds(30), CancellationToken.None);
        }

        var singleCount = conn.RecordedCommands.Count;
        Assert.Equal(5, singleCount);

        var (batchMsgs, batchDels) = CreateBatch(16, createdUtc, startOrdinal: 50);
        await provider.EnqueueBatchMultiRowAsync(conn, tx, isolatedSchema, batchMsgs, batchDels, TimeSpan.FromSeconds(30), CancellationToken.None);

        // Multi-chunk path: merged SAVEPOINT into first INSERT, separate OutboxDeliveries INSERT, separate RELEASE SAVEPOINT => 3 commands.
        Assert.Equal(3, conn.RecordedCommands.Count - singleCount);
        Assert.StartsWith("SAVEPOINT aster_", conn.RecordedCommands[singleCount].CommandText, StringComparison.Ordinal);
        Assert.Contains($"INSERT INTO \"{isolatedSchema}\".\"OutboxMessages\"", conn.RecordedCommands[singleCount].CommandText, StringComparison.Ordinal);
        Assert.Contains($"INSERT INTO \"{isolatedSchema}\".\"OutboxDeliveries\"", conn.RecordedCommands[singleCount + 1].CommandText, StringComparison.Ordinal);
        Assert.DoesNotContain("RELEASE SAVEPOINT", conn.RecordedCommands[singleCount + 1].CommandText, StringComparison.Ordinal);
        Assert.StartsWith("RELEASE SAVEPOINT aster_", conn.RecordedCommands[singleCount + 2].CommandText, StringComparison.Ordinal);

        // Single-command batch path (<=500 messages, 0 deliveries): merges both SAVEPOINT and RELEASE SAVEPOINT => 1 command.
        var beforeSingleChunkBatch = conn.RecordedCommands.Count;
        await provider.EnqueueBatchMultiRowAsync(conn, tx, isolatedSchema, batchMsgs, [], TimeSpan.FromSeconds(30), CancellationToken.None);
        Assert.Equal(1, conn.RecordedCommands.Count - beforeSingleChunkBatch);
        Assert.StartsWith("SAVEPOINT aster_", conn.RecordedCommands[beforeSingleChunkBatch].CommandText, StringComparison.Ordinal);
        Assert.Contains($"INSERT INTO \"{isolatedSchema}\".\"OutboxMessages\"", conn.RecordedCommands[beforeSingleChunkBatch].CommandText, StringComparison.Ordinal);
        Assert.Contains("RELEASE SAVEPOINT aster_", conn.RecordedCommands[beforeSingleChunkBatch].CommandText, StringComparison.Ordinal);

        // Verify Dapper's static query cache did NOT accumulate any unique savepoint SQL strings for this schema.
        var cachedForSchema = SqlMapper.GetCachedSQL()
            .Where(t => t.Item2.Contains(isolatedSchema, StringComparison.Ordinal))
            .ToArray();
        Assert.Empty(cachedForSchema);
    }

    [Fact]
    public async Task SqlServer_SaveCarryingFirstChunk_PreCancelledRunsZeroCommands_And_Chunk0LateOceRollsBack()
    {
        using var innerConn = new InspectingDbConnection(useSqlParams: true);
        innerConn.Open();
        using var innerTx = innerConn.BeginTransaction();
        var provider = new SqlServerDapperPersistenceProvider();

        var createdUtc = new DateTime(2026, 12, 7, 8, 0, 0, DateTimeKind.Utc);
        var (msgs, dels) = CreateBatch(4, createdUtc, startOrdinal: 0);

        using var preCancelled = new CancellationTokenSource();
        preCancelled.Cancel();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            provider.EnqueueBatchMultiRowAsync(innerConn, innerTx, "messaging", msgs, dels, TimeSpan.FromSeconds(30), preCancelled.Token));

        Assert.Empty(innerConn.RecordedCommands);

        var singleMsg = CreateMessage(999, createdUtc);
        var largeDels = Enumerable.Range(0, 205)
            .Select(i => CreateDelivery(singleMsg.Id, i, scheduledUtc: null, routingKey: null))
            .ToArray();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            provider.EnqueueSingleAsync(innerConn, innerTx, "messaging", singleMsg, largeDels, TimeSpan.FromSeconds(30), preCancelled.Token));

        Assert.Empty(innerConn.RecordedCommands);

        // Chunk-0 late OCE after OutboxMessages executes on EnqueueBatchMultiRowAsync must still invoke TryRollbackSavepointAsync
        // (scoped SET XACT_ABORT OFF + ROLLBACK TRANSACTION @sp) so chunk-0 OutboxMessages are never orphaned.
        await using var hookConn1 = new HookedInspectingDbConnection(
            innerConn,
            shouldThrowOceAfterNonQuery: sql => sql.Contains("[OutboxMessages]", StringComparison.Ordinal));
        await using var hookTx1 = hookConn1.WrapExistingTransaction(innerTx);

        await Assert.ThrowsAsync<OperationCanceledException>(() =>
            provider.EnqueueBatchMultiRowAsync(hookConn1, hookTx1, "messaging", msgs, dels, TimeSpan.FromSeconds(30), CancellationToken.None));

        Assert.Equal(2, innerConn.RecordedCommands.Count);
        var batchSp = Assert.IsType<string>(Assert.Single(innerConn.RecordedCommands[0].Parameters, p => p.ParameterName == "@savepointName").Value);
        Assert.Contains("SET XACT_ABORT OFF;", innerConn.RecordedCommands[1].CommandText, StringComparison.Ordinal);
        Assert.Contains("ROLLBACK TRANSACTION @sp;", innerConn.RecordedCommands[1].CommandText, StringComparison.Ordinal);
        Assert.Equal(batchSp, Assert.Single(innerConn.RecordedCommands[1].Parameters, p => p.ParameterName == "@savepointName").Value);

        // Chunk-0 late OCE after OutboxMessages executes on >200-delivery EnqueueSingleAsync must also invoke TryRollbackSavepointAsync.
        innerConn.RecordedCommands.Clear();
        await using var hookConn2 = new HookedInspectingDbConnection(
            innerConn,
            shouldThrowOceAfterNonQuery: sql => sql.Contains("[OutboxMessages]", StringComparison.Ordinal));
        await using var hookTx2 = hookConn2.WrapExistingTransaction(innerTx);

        await Assert.ThrowsAsync<OperationCanceledException>(() =>
            provider.EnqueueSingleAsync(hookConn2, hookTx2, "messaging", singleMsg, largeDels, TimeSpan.FromSeconds(30), CancellationToken.None));

        Assert.Equal(2, innerConn.RecordedCommands.Count);
        var largeSp = Assert.IsType<string>(Assert.Single(innerConn.RecordedCommands[0].Parameters, p => p.ParameterName == "@savepointName").Value);
        Assert.Contains("SET XACT_ABORT OFF;", innerConn.RecordedCommands[1].CommandText, StringComparison.Ordinal);
        Assert.Contains("ROLLBACK TRANSACTION @sp;", innerConn.RecordedCommands[1].CommandText, StringComparison.Ordinal);
        Assert.Equal(largeSp, Assert.Single(innerConn.RecordedCommands[1].Parameters, p => p.ParameterName == "@savepointName").Value);
    }

    [Fact]
    public async Task PostgreSql_LateOceAfterLastChunkExecutes_RollsBackToActiveSavepoint_OnMultiChunk_AndSkipsRollbackOnSingleCommand()
    {
        using var innerConn = new InspectingDbConnection(useSqlParams: false);
        innerConn.Open();
        using var innerTx = innerConn.BeginTransaction();
        var provider = new PostgreSqlDapperPersistenceProvider(
            Options.Create(new AsterDapperMessagingOptions { ConnectionString = "Host=localhost;Database=UnitTest;Include Error Detail=false" }),
            NullLogger<PostgreSqlDapperPersistenceProvider>.Instance);

        var createdUtc = new DateTime(2026, 12, 7, 8, 0, 0, DateTimeKind.Utc);
        var (msgs, dels) = CreateBatch(4, createdUtc, startOrdinal: 0);

        // Multi-chunk batch: late OCE after OutboxDeliveries executes -> RELEASE was NOT merged, so ROLLBACK TO + RELEASE runs safely.
        await using var hookConn1 = new HookedInspectingDbConnection(
            innerConn,
            shouldThrowOceAfterNonQuery: sql => sql.Contains("\"OutboxDeliveries\"", StringComparison.Ordinal));
        await using var hookTx1 = hookConn1.WrapExistingTransaction(innerTx);

        await Assert.ThrowsAsync<OperationCanceledException>(() =>
            provider.EnqueueBatchMultiRowAsync(hookConn1, hookTx1, "messaging", msgs, dels, TimeSpan.FromSeconds(30), CancellationToken.None));

        Assert.Equal(3, innerConn.RecordedCommands.Count);
        Assert.DoesNotContain("RELEASE SAVEPOINT", innerConn.RecordedCommands[1].CommandText, StringComparison.Ordinal);
        Assert.StartsWith("ROLLBACK TO SAVEPOINT aster_", innerConn.RecordedCommands[2].CommandText, StringComparison.Ordinal);
        Assert.Contains("; RELEASE SAVEPOINT aster_", innerConn.RecordedCommands[2].CommandText, StringComparison.Ordinal);

        // Single-command enqueue: late OCE after single combined command executes -> SELECT 1 probe succeeds -> NO ROLLBACK TO issued.
        innerConn.RecordedCommands.Clear();
        var singleMsg = CreateMessage(500, createdUtc);
        var singleDel = new[] { CreateDelivery(singleMsg.Id, 0, scheduledUtc: null, routingKey: null) };
        await using var hookConn2 = new HookedInspectingDbConnection(
            innerConn,
            shouldThrowOceAfterNonQuery: sql => sql.Contains("WITH ins_msg AS", StringComparison.Ordinal));
        await using var hookTx2 = hookConn2.WrapExistingTransaction(innerTx);

        await Assert.ThrowsAsync<OperationCanceledException>(() =>
            provider.EnqueueSingleAsync(hookConn2, hookTx2, "messaging", singleMsg, singleDel, TimeSpan.FromSeconds(30), CancellationToken.None));

        Assert.Equal(2, innerConn.RecordedCommands.Count);
        Assert.Equal("SELECT 1;", innerConn.RecordedCommands[1].CommandText);
        Assert.DoesNotContain(innerConn.RecordedCommands, c => c.CommandText.Contains("ROLLBACK TO SAVEPOINT", StringComparison.Ordinal));

        // Large >500-delivery single enqueue (multi-chunk): late OCE after last deliveries chunk -> RELEASE was NOT merged, so ROLLBACK TO + RELEASE runs safely.
        innerConn.RecordedCommands.Clear();
        var largeDels = Enumerable.Range(0, 505)
            .Select(i => CreateDelivery(singleMsg.Id, i, scheduledUtc: null, routingKey: null))
            .ToArray();
        await using var hookConn3 = new HookedInspectingDbConnection(
            innerConn,
            shouldThrowOceAfterNonQuery: sql => sql.Contains("\"OutboxDeliveries\"", StringComparison.Ordinal) && innerConn.RecordedCommands.Count >= 3);
        await using var hookTx3 = hookConn3.WrapExistingTransaction(innerTx);

        await Assert.ThrowsAsync<OperationCanceledException>(() =>
            provider.EnqueueSingleAsync(hookConn3, hookTx3, "messaging", singleMsg, largeDels, TimeSpan.FromSeconds(30), CancellationToken.None));

        Assert.Equal(4, innerConn.RecordedCommands.Count);
        Assert.DoesNotContain("RELEASE SAVEPOINT", innerConn.RecordedCommands[2].CommandText, StringComparison.Ordinal);
        Assert.StartsWith("ROLLBACK TO SAVEPOINT aster_", innerConn.RecordedCommands[3].CommandText, StringComparison.Ordinal);
        Assert.Contains("; RELEASE SAVEPOINT aster_", innerConn.RecordedCommands[3].CommandText, StringComparison.Ordinal);

        // Chunk-0 late OCE after OutboxMessages executes on EnqueueBatchMultiRowAsync -> SELECT 1 is clean,
        // so OutboxMessages presence probe detects chunk 0 ran and rolls back savepoint to prevent orphaned OutboxMessages.
        innerConn.RecordedCommands.Clear();
        innerConn.ScalarHandlers.Enqueue(_ => 1);
        innerConn.ScalarHandlers.Enqueue(_ => 1);
        await using var hookConn4 = new HookedInspectingDbConnection(
            innerConn,
            shouldThrowOceAfterNonQuery: sql => sql.Contains("\"OutboxMessages\"", StringComparison.Ordinal));
        await using var hookTx4 = hookConn4.WrapExistingTransaction(innerTx);

        await Assert.ThrowsAsync<OperationCanceledException>(() =>
            provider.EnqueueBatchMultiRowAsync(hookConn4, hookTx4, "messaging", msgs, dels, TimeSpan.FromSeconds(30), CancellationToken.None));

        Assert.Equal(4, innerConn.RecordedCommands.Count);
        Assert.StartsWith("SAVEPOINT aster_", innerConn.RecordedCommands[0].CommandText, StringComparison.Ordinal);
        Assert.Equal("SELECT 1;", innerConn.RecordedCommands[1].CommandText);
        Assert.Contains("\"OutboxMessages\"", innerConn.RecordedCommands[2].CommandText, StringComparison.Ordinal);
        var chunk0Sp1 = innerConn.RecordedCommands[0].CommandText.Split(';', 2)[0]["SAVEPOINT ".Length..];
        Assert.Equal($"ROLLBACK TO SAVEPOINT {chunk0Sp1}; RELEASE SAVEPOINT {chunk0Sp1};", innerConn.RecordedCommands[3].CommandText);

        // Chunk-0 late OCE after OutboxMessages executes on >500-delivery EnqueueSingleAsync -> OutboxMessages probe detects chunk 0 ran and rolls back.
        innerConn.RecordedCommands.Clear();
        innerConn.ScalarHandlers.Enqueue(_ => 1);
        innerConn.ScalarHandlers.Enqueue(_ => 1);
        await using var hookConn5 = new HookedInspectingDbConnection(
            innerConn,
            shouldThrowOceAfterNonQuery: sql => sql.Contains("\"OutboxMessages\"", StringComparison.Ordinal));
        await using var hookTx5 = hookConn5.WrapExistingTransaction(innerTx);

        await Assert.ThrowsAsync<OperationCanceledException>(() =>
            provider.EnqueueSingleAsync(hookConn5, hookTx5, "messaging", singleMsg, largeDels, TimeSpan.FromSeconds(30), CancellationToken.None));

        Assert.Equal(4, innerConn.RecordedCommands.Count);
        Assert.StartsWith("SAVEPOINT aster_", innerConn.RecordedCommands[0].CommandText, StringComparison.Ordinal);
        Assert.Equal("SELECT 1;", innerConn.RecordedCommands[1].CommandText);
        Assert.Contains("\"OutboxMessages\"", innerConn.RecordedCommands[2].CommandText, StringComparison.Ordinal);
        var chunk0Sp2 = innerConn.RecordedCommands[0].CommandText.Split(';', 2)[0]["SAVEPOINT ".Length..];
        Assert.Equal($"ROLLBACK TO SAVEPOINT {chunk0Sp2}; RELEASE SAVEPOINT {chunk0Sp2};", innerConn.RecordedCommands[3].CommandText);

        // Pre-send cancel before Chunk 0 executes -> OutboxMessages probe returns null, so ROLLBACK TO SAVEPOINT is NOT attempted (avoids 3B001 -> 25P02).
        innerConn.RecordedCommands.Clear();
        innerConn.ScalarHandlers.Enqueue(_ => 1);
        innerConn.ScalarHandlers.Enqueue(_ => null);
        using var cts6 = new CancellationTokenSource();
        await using var hookConn6 = new HookedInspectingDbConnection(innerConn, beforeNonQuery: () => cts6.Cancel());
        await using var hookTx6 = hookConn6.WrapExistingTransaction(innerTx);

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            provider.EnqueueBatchMultiRowAsync(hookConn6, hookTx6, "messaging", msgs, dels, TimeSpan.FromSeconds(30), cts6.Token));

        Assert.Equal(2, innerConn.RecordedCommands.Count);
        Assert.Equal("SELECT 1;", innerConn.RecordedCommands[0].CommandText);
        Assert.Contains("\"OutboxMessages\"", innerConn.RecordedCommands[1].CommandText, StringComparison.Ordinal);
        Assert.DoesNotContain(innerConn.RecordedCommands, c => c.CommandText.Contains("ROLLBACK TO SAVEPOINT", StringComparison.Ordinal));
    }

    [Fact]
    public async Task SqlServer_BatchCommands_PopulateParametersWithoutLinearContainsScan()
    {
        using var conn = new InspectingDbConnection(useSqlParams: true);
        conn.Open();
        using var tx = conn.BeginTransaction();
        var provider = new SqlServerDapperPersistenceProvider();

        var createdUtc = new DateTime(2026, 12, 7, 8, 0, 0, DateTimeKind.Utc);
        var (msgs, dels) = CreateBatch(150, createdUtc, startOrdinal: 0);

        await provider.EnqueueBatchMultiRowAsync(conn, tx, "messaging", msgs, dels, TimeSpan.FromSeconds(30), CancellationToken.None);

        var refs = Enumerable.Range(0, 128)
            .Select(_ => new OutboxLeaseRef(Guid.NewGuid(), Guid.NewGuid()))
            .ToArray();
        _ = await provider.MarkPublishedBatchAsync(conn, "messaging", refs, TimeSpan.FromSeconds(30), CancellationToken.None);

        var replayIds = Enumerable.Range(0, 64).Select(_ => Guid.NewGuid()).ToArray();
        _ = await provider.ReplayAsync(conn, "messaging", replayIds, TimeSpan.FromSeconds(30), CancellationToken.None);

        Assert.Equal(0, conn.TotalStringLookupCount);
    }

    [Fact]
    public async Task PostgreSql_BatchCommands_PopulateParametersWithoutLinearContainsScan()
    {
        using var conn = new InspectingDbConnection(useSqlParams: false);
        conn.Open();
        using var tx = conn.BeginTransaction();
        var provider = new PostgreSqlDapperPersistenceProvider(
            Options.Create(new AsterDapperMessagingOptions { ConnectionString = "Host=localhost;Database=UnitTest;Include Error Detail=false" }),
            NullLogger<PostgreSqlDapperPersistenceProvider>.Instance);

        var createdUtc = new DateTime(2026, 12, 7, 8, 0, 0, DateTimeKind.Utc);
        var (msgs, dels) = CreateBatch(200, createdUtc, startOrdinal: 0);

        await provider.EnqueueBatchMultiRowAsync(conn, tx, "messaging", msgs, dels, TimeSpan.FromSeconds(30), CancellationToken.None);

        var refs = Enumerable.Range(0, 128)
            .Select(_ => new OutboxLeaseRef(Guid.NewGuid(), Guid.NewGuid()))
            .ToArray();
        _ = await provider.MarkPublishedBatchAsync(conn, "messaging", refs, TimeSpan.FromSeconds(30), CancellationToken.None);

        var replayIds = Enumerable.Range(0, 64).Select(_ => Guid.NewGuid()).ToArray();
        _ = await provider.ReplayAsync(conn, "messaging", replayIds, TimeSpan.FromSeconds(30), CancellationToken.None);

        Assert.Equal(0, conn.TotalStringLookupCount);
    }

    [Fact]
    public async Task SqlServer_ParameterSet_PreservesExactParameterNamesSqlDbTypesSizesAndValues()
    {
        using var conn = new InspectingDbConnection(useSqlParams: true);
        conn.Open();
        using var tx = conn.BeginTransaction();
        var provider = new SqlServerDapperPersistenceProvider();

        var createdUtc = new DateTime(2026, 12, 7, 8, 0, 0, DateTimeKind.Utc);

        // 1. Single message with 0 deliveries (including null optional fields)
        var msgNulls = new OutboxMessageRecord(
            Guid.NewGuid(),
            "single-nulls",
            "evt.type",
            2,
            "application/json",
            createdUtc,
            CorrelationId: null,
            CausationId: null,
            TraceParent: null,
            TenantId: null,
            PartitionKey: null,
            HeadersJson: "{}",
            PayloadText: """{"ok":true}""");
        await provider.EnqueueSingleAsync(conn, tx, "messaging", msgNulls, [], TimeSpan.FromSeconds(30), CancellationToken.None);

        var singleCmd = Assert.Single(conn.RecordedCommands);
        AssertSqlParam(singleCmd.Parameters, "@Id", SqlDbType.UniqueIdentifier, 0, msgNulls.Id);
        AssertSqlParam(singleCmd.Parameters, "@MessageId", SqlDbType.NVarChar, 128, msgNulls.MessageId);
        AssertSqlParam(singleCmd.Parameters, "@MessageType", SqlDbType.NVarChar, 256, msgNulls.MessageType);
        AssertSqlParam(singleCmd.Parameters, "@SchemaVersion", SqlDbType.Int, 0, 2);
        AssertSqlParam(singleCmd.Parameters, "@ContentType", SqlDbType.NVarChar, 128, "application/json");
        AssertSqlParam(singleCmd.Parameters, "@Payload", SqlDbType.NVarChar, -1, msgNulls.PayloadText);
        AssertSqlParam(singleCmd.Parameters, "@Headers", SqlDbType.NVarChar, -1, "{}");
        AssertSqlParam(singleCmd.Parameters, "@CreatedAtUtc", SqlDbType.DateTime2, 0, createdUtc);
        AssertSqlParam(singleCmd.Parameters, "@CorrelationId", SqlDbType.NVarChar, 128, DBNull.Value);
        AssertSqlParam(singleCmd.Parameters, "@CausationId", SqlDbType.NVarChar, 128, DBNull.Value);
        AssertSqlParam(singleCmd.Parameters, "@TraceParent", SqlDbType.NVarChar, 256, DBNull.Value);
        AssertSqlParam(singleCmd.Parameters, "@TenantId", SqlDbType.NVarChar, 128, DBNull.Value);
        AssertSqlParam(singleCmd.Parameters, "@PartitionKey", SqlDbType.NVarChar, 256, DBNull.Value);
        Assert.Equal(13, singleCmd.Parameters.Count);

        // 2. Multi-row batch with non-null optional fields + mixed scheduled/immediate deliveries
        conn.RecordedCommands.Clear();
        var m0 = new OutboxMessageRecord(
            Guid.NewGuid(), "mr-0", "evt.a", 1, "application/json", createdUtc,
            "corr-0", "caus-0", "00-tp-0", "ten-0", "pk-0", """{"k":"v"}""", """{"n":0}""");
        var m1 = new OutboxMessageRecord(
            Guid.NewGuid(), "mr-1", "evt.b", 3, "application/cloudevents+json", createdUtc.AddSeconds(1),
            null, null, null, null, null, "{}", """{"n":1}""");
        var d0 = CreateDelivery(m0.Id, 0, scheduledUtc: createdUtc.AddHours(1), routingKey: "route-a");
        var d1 = CreateDelivery(m1.Id, 1, scheduledUtc: null, routingKey: null);

        await provider.EnqueueBatchMultiRowAsync(conn, tx, "messaging", [m0, m1], [d0, d1], TimeSpan.FromSeconds(30), CancellationToken.None);

        var msgChunkCmd = conn.RecordedCommands[^2];
        var delChunkCmd = conn.RecordedCommands[^1];

        AssertSqlParam(msgChunkCmd.Parameters, "@id0", SqlDbType.UniqueIdentifier, 0, m0.Id);
        AssertSqlParam(msgChunkCmd.Parameters, "@mid0", SqlDbType.NVarChar, 128, m0.MessageId);
        AssertSqlParam(msgChunkCmd.Parameters, "@mty0", SqlDbType.NVarChar, 256, m0.MessageType);
        AssertSqlParam(msgChunkCmd.Parameters, "@sv0", SqlDbType.Int, 0, m0.SchemaVersion);
        AssertSqlParam(msgChunkCmd.Parameters, "@ct0", SqlDbType.NVarChar, 128, m0.ContentType);
        AssertSqlParam(msgChunkCmd.Parameters, "@pl0", SqlDbType.NVarChar, -1, m0.PayloadText);
        AssertSqlParam(msgChunkCmd.Parameters, "@hd0", SqlDbType.NVarChar, -1, m0.HeadersJson);
        AssertSqlParam(msgChunkCmd.Parameters, "@ca0", SqlDbType.DateTime2, 0, m0.CreatedAtUtc);
        AssertSqlParam(msgChunkCmd.Parameters, "@cid0", SqlDbType.NVarChar, 128, "corr-0");
        AssertSqlParam(msgChunkCmd.Parameters, "@cau0", SqlDbType.NVarChar, 128, "caus-0");
        AssertSqlParam(msgChunkCmd.Parameters, "@tp0", SqlDbType.NVarChar, 256, "00-tp-0");
        AssertSqlParam(msgChunkCmd.Parameters, "@tid0", SqlDbType.NVarChar, 128, "ten-0");
        AssertSqlParam(msgChunkCmd.Parameters, "@pk0", SqlDbType.NVarChar, 256, "pk-0");
        AssertSqlParam(msgChunkCmd.Parameters, "@cid1", SqlDbType.NVarChar, 128, DBNull.Value);
        AssertSqlParam(msgChunkCmd.Parameters, "@pk1", SqlDbType.NVarChar, 256, DBNull.Value);

        AssertSqlParam(delChunkCmd.Parameters, "@did0", SqlDbType.UniqueIdentifier, 0, d0.Id);
        AssertSqlParam(delChunkCmd.Parameters, "@omid0", SqlDbType.UniqueIdentifier, 0, d0.OutboxMessageId);
        AssertSqlParam(delChunkCmd.Parameters, "@tn0", SqlDbType.NVarChar, 128, d0.TransportName);
        AssertSqlParam(delChunkCmd.Parameters, "@dst0", SqlDbType.NVarChar, 512, d0.Destination);
        AssertSqlParam(delChunkCmd.Parameters, "@rk0", SqlDbType.NVarChar, 256, "route-a");
        AssertSqlParam(delChunkCmd.Parameters, "@st0", SqlDbType.TinyInt, 1, d0.Status);
        AssertSqlParam(delChunkCmd.Parameters, "@ac0", SqlDbType.Int, 0, d0.AttemptCount);
        AssertSqlParam(delChunkCmd.Parameters, "@na0", SqlDbType.DateTime2, 0, d0.ScheduledNextAttemptAtUtc!.Value);

        AssertSqlParam(delChunkCmd.Parameters, "@did1", SqlDbType.UniqueIdentifier, 0, d1.Id);
        AssertSqlParam(delChunkCmd.Parameters, "@rk1", SqlDbType.NVarChar, 256, DBNull.Value);
        Assert.DoesNotContain(delChunkCmd.Parameters, p => p.ParameterName == "@na1");
        Assert.Equal(15, delChunkCmd.Parameters.Count);
    }

    [Fact]
    public void SqlServer_And_PostgreSql_ParameterLists_PopulateRealDriverCommands_WithExactTypesSizesAndValues()
    {
        var createdUtc = new DateTime(2026, 12, 7, 8, 0, 0, DateTimeKind.Utc);
        var m0 = new OutboxMessageRecord(
            Guid.NewGuid(), "direct-0", "evt.a", 1, "application/json", createdUtc,
            "corr-0", null, "00-tp-0", null, "pk-0", """{"k":"v"}""", """{"n":0}""");
        var d0 = CreateDelivery(m0.Id, 0, scheduledUtc: createdUtc.AddMinutes(3), routingKey: null);
        var d1 = CreateDelivery(m0.Id, 1, scheduledUtc: null, routingKey: "rk-1");

        // SQL Server direct SqlCommand fast path (command is SqlCommand)
        var (msgSql, msgParams) = SqlServerDapperPersistenceProvider.BuildBatchMessagesCommand("messaging", [m0], 0, 1, "aster_0123456789abcdef01234567");
        Assert.Contains("SAVE TRANSACTION @sp;", msgSql, StringComparison.Ordinal);

        using var sqlConn = new SqlConnection();
        using var sqlMsgCmd = sqlConn.CreateCommand();
        sqlMsgCmd.CommandText = msgSql;
        msgParams.AddTo(sqlMsgCmd);

        Assert.Equal(14, sqlMsgCmd.Parameters.Count);
        Assert.Equal(SqlDbType.NVarChar, sqlMsgCmd.Parameters["@savepointName"].SqlDbType);
        Assert.Equal(32, sqlMsgCmd.Parameters["@savepointName"].Size);
        Assert.Equal(SqlDbType.UniqueIdentifier, sqlMsgCmd.Parameters["@id0"].SqlDbType);
        Assert.Equal(SqlDbType.NVarChar, sqlMsgCmd.Parameters["@mid0"].SqlDbType);
        Assert.Equal(128, sqlMsgCmd.Parameters["@mid0"].Size);
        Assert.Equal(SqlDbType.NVarChar, sqlMsgCmd.Parameters["@mty0"].SqlDbType);
        Assert.Equal(256, sqlMsgCmd.Parameters["@mty0"].Size);
        Assert.Equal(SqlDbType.NVarChar, sqlMsgCmd.Parameters["@pl0"].SqlDbType);
        Assert.Equal(-1, sqlMsgCmd.Parameters["@pl0"].Size);
        Assert.Equal(DBNull.Value, sqlMsgCmd.Parameters["@cau0"].Value);
        Assert.Equal(SqlDbType.NVarChar, sqlMsgCmd.Parameters["@cau0"].SqlDbType);
        Assert.Equal(128, sqlMsgCmd.Parameters["@cau0"].Size);

        var (delSql, delParams) = SqlServerDapperPersistenceProvider.BuildBatchDeliveriesCommand("messaging", [d0, d1], 0, 2);
        Assert.Contains("ORDER BY v.[_Ord];", delSql, StringComparison.Ordinal);

        using var sqlDelCmd = sqlConn.CreateCommand();
        sqlDelCmd.CommandText = delSql;
        delParams.AddTo(sqlDelCmd);

        Assert.Equal(15, sqlDelCmd.Parameters.Count);
        Assert.Equal(SqlDbType.UniqueIdentifier, sqlDelCmd.Parameters["@did0"].SqlDbType);
        Assert.Equal(SqlDbType.NVarChar, sqlDelCmd.Parameters["@dst0"].SqlDbType);
        Assert.Equal(512, sqlDelCmd.Parameters["@dst0"].Size);
        Assert.Equal(SqlDbType.TinyInt, sqlDelCmd.Parameters["@st0"].SqlDbType);
        Assert.Equal(1, sqlDelCmd.Parameters["@st0"].Size);
        Assert.Equal(SqlDbType.DateTime2, sqlDelCmd.Parameters["@na0"].SqlDbType);
        Assert.Equal(DBNull.Value, sqlDelCmd.Parameters["@rk0"].Value);
        Assert.Equal(256, sqlDelCmd.Parameters["@rk0"].Size);

        // PostgreSQL direct NpgsqlCommand fast path (command is NpgsqlCommand)
        var pgParams = new NpgsqlParameterList(8);
        pgParams.AddUuid("@id0", m0.Id);
        pgParams.AddText("@mid0", m0.MessageId);
        pgParams.AddInteger("@sv0", m0.SchemaVersion);
        pgParams.AddTimestampTz("@ca0", createdUtc);
        pgParams.AddText("@cau0", m0.CausationId);
        pgParams.AddSmallint("@st0", 0);

        using var npgCmd = new NpgsqlCommand();
        pgParams.AddTo(npgCmd);

        Assert.Equal(6, npgCmd.Parameters.Count);
        Assert.Equal(NpgsqlTypes.NpgsqlDbType.Uuid, npgCmd.Parameters["@id0"].NpgsqlDbType);
        Assert.Equal(NpgsqlTypes.NpgsqlDbType.Text, npgCmd.Parameters["@mid0"].NpgsqlDbType);
        Assert.Equal(NpgsqlTypes.NpgsqlDbType.Integer, npgCmd.Parameters["@sv0"].NpgsqlDbType);
        Assert.Equal(NpgsqlTypes.NpgsqlDbType.TimestampTz, npgCmd.Parameters["@ca0"].NpgsqlDbType);
        Assert.Equal(DBNull.Value, npgCmd.Parameters["@cau0"].Value);
        Assert.Equal(NpgsqlTypes.NpgsqlDbType.Smallint, npgCmd.Parameters["@st0"].NpgsqlDbType);
    }

    private static void AssertSqlParam(
        IReadOnlyList<CapturedParameter> parameters,
        string name,
        SqlDbType expectedSqlDbType,
        int expectedSize,
        object expectedValue)
    {
        var match = Assert.Single(parameters, p => p.ParameterName == name);
        Assert.Equal(expectedSqlDbType, match.SqlDbType);
        Assert.Equal(expectedSize, match.Size);
        Assert.Equal(ParameterDirection.Input, match.Direction);
        Assert.Equal(expectedValue, match.Value);
    }

    private static OutboxMessageRecord CreateMessage(int index, DateTime createdUtc) =>
        new(
            Guid.NewGuid(),
            $"perf-msg-{index}",
            "perf.event",
            1,
            "application/json",
            createdUtc,
            index % 2 == 0 ? $"corr-{index}" : null,
            null,
            null,
            index % 2 == 0 ? "tenant-1" : null,
            null,
            """{"x-seq":"1"}""",
            $$$"""{"index":{{{index}}}}""");

    private static OutboxDeliveryRecord CreateDelivery(
        Guid messageId,
        int ordinal,
        DateTime? scheduledUtc,
        string? routingKey) =>
        new(
            Guid.NewGuid(),
            messageId,
            "rabbit",
            $"publish:perf.event/v1:{ordinal}",
            routingKey,
            0,
            0,
            scheduledUtc);

    private static (List<OutboxMessageRecord> Messages, List<OutboxDeliveryRecord> Deliveries) CreateBatch(
        int count,
        DateTime createdUtc,
        int startOrdinal)
    {
        var messages = new List<OutboxMessageRecord>(count);
        var deliveries = new List<OutboxDeliveryRecord>(count);
        for (var i = 0; i < count; i++)
        {
            var msg = CreateMessage(startOrdinal + i, createdUtc);
            messages.Add(msg);
            deliveries.Add(CreateDelivery(msg.Id, 0, scheduledUtc: null, routingKey: i % 3 == 0 ? $"rk-{i}" : null));
        }

        return (messages, deliveries);
    }

    private sealed record CapturedParameter(
        string ParameterName,
        DbType DbType,
        SqlDbType? SqlDbType,
        NpgsqlTypes.NpgsqlDbType? NpgsqlDbType,
        int Size,
        ParameterDirection Direction,
        object? Value);

    private sealed record CapturedCommand(
        string CommandText,
        IReadOnlyList<CapturedParameter> Parameters);

    private sealed class InspectingDbConnection(bool useSqlParams) : DbConnection
    {
        private ConnectionState _state = ConnectionState.Closed;
        private string _connectionString = string.Empty;

        public List<CapturedCommand> RecordedCommands { get; } = [];
        public Queue<Func<string, object?>> ScalarHandlers { get; } = new();
        public int TotalStringLookupCount { get; private set; }
        internal void IncrementLookupCount() => TotalStringLookupCount++;

        [AllowNull]
        public override string ConnectionString { get => _connectionString; set => _connectionString = value ?? string.Empty; }
        public override string Database => "InspectDb";
        public override string DataSource => "InspectSource";
        public override string ServerVersion => "1.0";
        public override ConnectionState State => _state;
        public override void ChangeDatabase(string databaseName) { }
        public override void Close() => _state = ConnectionState.Closed;
        public override void Open() => _state = ConnectionState.Open;
        protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel) => new InspectingDbTransaction(this, isolationLevel);
        protected override DbCommand CreateDbCommand() => new InspectingDbCommand(this, useSqlParams);
    }

    private sealed class InspectingDbTransaction(InspectingDbConnection conn, IsolationLevel isolationLevel) : DbTransaction
    {
        public override IsolationLevel IsolationLevel => isolationLevel;
        protected override DbConnection DbConnection => conn;
        public override void Commit() { }
        public override void Rollback() { }
    }

    private sealed class InspectingDbCommand(InspectingDbConnection owner, bool useSqlParams) : DbCommand
    {
        private readonly InspectingParameterCollection _parameters = new(owner);
        private string _commandText = string.Empty;
        private DbConnection? _conn = owner;
        private DbTransaction? _tx;

        [AllowNull]
        public override string CommandText { get => _commandText; set => _commandText = value ?? string.Empty; }
        public override int CommandTimeout { get; set; } = 30;
        public override CommandType CommandType { get; set; } = CommandType.Text;
        public override bool DesignTimeVisible { get; set; }
        public override UpdateRowSource UpdatedRowSource { get; set; }
        protected override DbConnection? DbConnection { get => _conn; set => _conn = value; }
        protected override DbParameterCollection DbParameterCollection => _parameters;
        protected override DbTransaction? DbTransaction { get => _tx; set => _tx = value; }

        public override void Cancel() { }
        public override void Prepare() { }

        protected override DbParameter CreateDbParameter() =>
            useSqlParams ? new SqlParameter() : new NpgsqlParameter();

        private void Capture()
        {
            var list = new List<CapturedParameter>(_parameters.Count);
            foreach (DbParameter p in _parameters)
            {
                var sqlType = p is SqlParameter sp ? sp.SqlDbType : (SqlDbType?)null;
                var npgsqlType = p is NpgsqlParameter np ? np.NpgsqlDbType : (NpgsqlTypes.NpgsqlDbType?)null;
                list.Add(new CapturedParameter(p.ParameterName, p.DbType, sqlType, npgsqlType, p.Size, p.Direction, p.Value));
            }

            owner.RecordedCommands.Add(new CapturedCommand(_commandText, list));
        }

        public override int ExecuteNonQuery()
        {
            Capture();
            return 1;
        }

        public override Task<int> ExecuteNonQueryAsync(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.FromResult(ExecuteNonQuery());
        }

        public override object? ExecuteScalar()
        {
            Capture();
            return owner.ScalarHandlers.TryDequeue(out var handler) ? handler(_commandText) : 1;
        }

        public override Task<object?> ExecuteScalarAsync(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.FromResult(ExecuteScalar());
        }

        protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior)
        {
            Capture();
            return new Fakes.EmptyDbDataReader();
        }

        protected override Task<DbDataReader> ExecuteDbDataReaderAsync(CommandBehavior behavior, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.FromResult(ExecuteDbDataReader(behavior));
        }
    }

    private sealed class InspectingParameterCollection(InspectingDbConnection owner) : DbParameterCollection
    {
        private readonly List<DbParameter> _items = [];

        public override int Count => _items.Count;
        public override object SyncRoot => _items;
        public override int Add(object value) { _items.Add((DbParameter)value); return _items.Count - 1; }
        public override void AddRange(Array values) { foreach (var v in values) _items.Add((DbParameter)v); }
        public override void Clear() => _items.Clear();
        public override bool Contains(object value) => _items.Contains((DbParameter)value);
        public override bool Contains(string value)
        {
            owner.IncrementLookupCount();
            return IndexOfCore(value) >= 0;
        }
        public override void CopyTo(Array array, int index) => ((ICollection)_items).CopyTo(array, index);
        public override IEnumerator GetEnumerator() => _items.GetEnumerator();
        public override int IndexOf(object value) => _items.IndexOf((DbParameter)value);
        public override int IndexOf(string parameterName)
        {
            owner.IncrementLookupCount();
            return IndexOfCore(parameterName);
        }
        private int IndexOfCore(string parameterName) =>
            _items.FindIndex(p => string.Equals(p.ParameterName, parameterName, StringComparison.Ordinal));
        public override void Insert(int index, object value) => _items.Insert(index, (DbParameter)value);
        public override void Remove(object value) => _items.Remove((DbParameter)value);
        public override void RemoveAt(int index) => _items.RemoveAt(index);
        public override void RemoveAt(string parameterName)
        {
            var idx = IndexOfCore(parameterName);
            if (idx >= 0) _items.RemoveAt(idx);
        }
        protected override DbParameter GetParameter(int index) => _items[index];
        protected override DbParameter GetParameter(string parameterName) => _items[IndexOfCore(parameterName)];
        protected override void SetParameter(int index, DbParameter value) => _items[index] = value;
        protected override void SetParameter(string parameterName, DbParameter value) => _items[IndexOfCore(parameterName)] = value;
    }

    private sealed class HookedInspectingDbConnection(
        InspectingDbConnection inner,
        Action? beforeNonQuery = null,
        Func<string, bool>? shouldThrowOceAfterNonQuery = null) : DbConnection
    {
        [AllowNull]
        public override string ConnectionString { get => inner.ConnectionString; set => inner.ConnectionString = value ?? string.Empty; }
        public override string Database => inner.Database;
        public override string DataSource => inner.DataSource;
        public override string ServerVersion => inner.ServerVersion;
        public override ConnectionState State => inner.State;
        public override void ChangeDatabase(string databaseName) => inner.ChangeDatabase(databaseName);
        public override void Close() => inner.Close();
        public override void Open() => inner.Open();
        public DbTransaction WrapExistingTransaction(DbTransaction tx) => new HookedTx(this, tx);
        protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel) => new HookedTx(this, inner.BeginTransaction(isolationLevel));
        protected override DbCommand CreateDbCommand() => new HookedCmd(this, inner.CreateCommand(), beforeNonQuery, shouldThrowOceAfterNonQuery);

        private sealed class HookedTx(HookedInspectingDbConnection conn, DbTransaction innerTx) : DbTransaction
        {
            internal DbTransaction Inner => innerTx;
            public override IsolationLevel IsolationLevel => innerTx.IsolationLevel;
            protected override DbConnection DbConnection => conn;
            public override void Commit() => innerTx.Commit();
            public override void Rollback() => innerTx.Rollback();
        }

        private sealed class HookedCmd(
            HookedInspectingDbConnection conn,
            DbCommand innerCmd,
            Action? beforeNonQuery,
            Func<string, bool>? shouldThrowOceAfterNonQuery) : DbCommand
        {
            private DbConnection? _conn = conn;
            private DbTransaction? _tx;
            [AllowNull]
            public override string CommandText { get => innerCmd.CommandText; set => innerCmd.CommandText = value ?? string.Empty; }
            public override int CommandTimeout { get => innerCmd.CommandTimeout; set => innerCmd.CommandTimeout = value; }
            public override CommandType CommandType { get => innerCmd.CommandType; set => innerCmd.CommandType = value; }
            public override bool DesignTimeVisible { get => innerCmd.DesignTimeVisible; set => innerCmd.DesignTimeVisible = value; }
            public override UpdateRowSource UpdatedRowSource { get => innerCmd.UpdatedRowSource; set => innerCmd.UpdatedRowSource = value; }
            protected override DbConnection? DbConnection { get => _conn; set => _conn = value; }
            protected override DbParameterCollection DbParameterCollection => innerCmd.Parameters;
            protected override DbTransaction? DbTransaction
            {
                get => _tx;
                set { _tx = value; innerCmd.Transaction = value is HookedTx ht ? ht.Inner : value; }
            }
            public override void Cancel() => innerCmd.Cancel();
            public override void Prepare() => innerCmd.Prepare();
            public override int ExecuteNonQuery()
            {
                beforeNonQuery?.Invoke();
                var res = innerCmd.ExecuteNonQuery();
                if (shouldThrowOceAfterNonQuery?.Invoke(innerCmd.CommandText) == true)
                {
                    throw new OperationCanceledException("Simulated late OCE after command execution.");
                }

                return res;
            }
            public override async Task<int> ExecuteNonQueryAsync(CancellationToken cancellationToken)
            {
                beforeNonQuery?.Invoke();
                var res = await innerCmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                if (shouldThrowOceAfterNonQuery?.Invoke(innerCmd.CommandText) == true)
                {
                    throw new OperationCanceledException("Simulated late OCE after command execution.");
                }

                return res;
            }
            public override object? ExecuteScalar() => innerCmd.ExecuteScalar();
            public override Task<object?> ExecuteScalarAsync(CancellationToken cancellationToken) => innerCmd.ExecuteScalarAsync(cancellationToken);
            protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior) => innerCmd.ExecuteReader(behavior);
            protected override Task<DbDataReader> ExecuteDbDataReaderAsync(CommandBehavior behavior, CancellationToken cancellationToken) => innerCmd.ExecuteReaderAsync(behavior, cancellationToken);
            protected override DbParameter CreateDbParameter() => innerCmd.CreateParameter();
            protected override void Dispose(bool disposing)
            {
                if (disposing) innerCmd.Dispose();
                base.Dispose(disposing);
            }
        }
    }
}
