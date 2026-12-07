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
using NpgsqlTypes;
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

    [Fact]
    public async Task EnqueueSingle_Publisher_FastPath_And_Provider_ZeroOneScheduledDeliveries_PreserveSqlParametersTimeoutsAndValidation()
    {
        var createdAt = new DateTimeOffset(2026, 12, 7, 9, 30, 0, TimeSpan.Zero);
        var timeProvider = new StaticTimeProvider(createdAt);
        var envelopeFactory = new StaticEnvelopeFactory(createdAt);

        // 1. SQL Server provider (0, 1 immediate, 1 scheduled) + Publisher fast path
        using (var conn = new InspectingDbConnection(useSqlParams: true))
        {
            conn.Open();
            using var tx = conn.BeginTransaction();
            var sqlProvider = new SqlServerDapperPersistenceProvider();
            var options = Options.Create(new AsterDapperMessagingOptions
            {
                Schema = "messaging",
                DefaultTransport = "rabbit",
                CommandTimeout = TimeSpan.FromSeconds(17),
            });
            var publisher = new DapperOutboxPublisher(
                sqlProvider,
                options,
                envelopeFactory,
                timeProvider,
                NullLogger<DapperOutboxPublisher>.Instance);

            // Immediate single publish via publisher
            await publisher.EnqueueAsync(conn, tx, "payload-a");
            // Second immediate publish via publisher — destination & SQL text must reuse deterministically
            await publisher.EnqueueAsync(conn, tx, "payload-b");
            // Scheduled single publish via publisher (NotBefore in future => @na0 present)
            await publisher.EnqueueAsync(
                conn,
                tx,
                "payload-c",
                new DapperOutboxPublishOptions { NotBefore = createdAt.AddMinutes(5), SendTo = "orders.cmd" });
            // Zero deliveries via provider
            var msg0 = CreateMessage(99, createdAt.UtcDateTime);
            await sqlProvider.EnqueueSingleAsync(conn, tx, "messaging", msg0, [], TimeSpan.FromSeconds(19), CancellationToken.None);

            Assert.Equal(4, conn.RecordedCommands.Count);
            Assert.Equal(conn.RecordedCommands[0].CommandText, conn.RecordedCommands[1].CommandText);
            Assert.NotEqual(conn.RecordedCommands[0].CommandText, conn.RecordedCommands[2].CommandText);
            Assert.DoesNotContain("aster_", conn.RecordedCommands[0].CommandText, StringComparison.Ordinal);
            Assert.Contains("@na0", conn.RecordedCommands[2].CommandText, StringComparison.Ordinal);
            Assert.DoesNotContain("@na0", conn.RecordedCommands[0].CommandText, StringComparison.Ordinal);
            Assert.Equal(21, conn.RecordedCommands[0].Parameters.Count);
            Assert.Equal(22, conn.RecordedCommands[2].Parameters.Count);
            Assert.Equal(13, conn.RecordedCommands[3].Parameters.Count);

            // CommandTimeout & Transaction propagated on every single-enqueue command
            Assert.Equal(17, conn.RecordedMeta[0].CommandTimeout);
            Assert.True(conn.RecordedMeta[0].HasTransaction);
            Assert.Equal(19, conn.RecordedMeta[3].CommandTimeout);
            Assert.True(conn.RecordedMeta[3].HasTransaction);
            Assert.Equal(4, conn.DisposedCommandCount);

            // Verify SendTo destination & immediate SQL parameter types/sizes
            AssertSqlParam(conn.RecordedCommands[0].Parameters, "@savepointName", SqlDbType.NVarChar, 32,
                conn.RecordedCommands[0].Parameters.Single(p => p.ParameterName == "@savepointName").Value!);
            AssertSqlParam(conn.RecordedCommands[0].Parameters, "@MessageType", SqlDbType.NVarChar, 256, "perf.event");
            AssertSqlParam(conn.RecordedCommands[0].Parameters, "@dst0", SqlDbType.NVarChar, 512, "publish:perf.event/v1");
            AssertSqlParam(conn.RecordedCommands[2].Parameters, "@dst0", SqlDbType.NVarChar, 512, "send:orders.cmd");
            AssertSqlParam(conn.RecordedCommands[2].Parameters, "@na0", SqlDbType.DateTime2, 0, createdAt.UtcDateTime.AddMinutes(5));

            // Pre-cancelled executes 0 commands; invalid schema throws before creating commands
            var countBeforeErrors = conn.RecordedCommands.Count;
            using var cts = new CancellationTokenSource();
            await cts.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(
                () => publisher.EnqueueAsync(conn, tx, "payload-cancel", null, cts.Token));
            await Assert.ThrowsAsync<ArgumentException>(
                () => sqlProvider.EnqueueSingleAsync(
                    conn,
                    tx,
                    "invalid-schema!",
                    msg0,
                    [],
                    TimeSpan.FromSeconds(10),
                    CancellationToken.None));
            Assert.Equal(countBeforeErrors, conn.RecordedCommands.Count);
        }

        // 2. PostgreSQL provider + publisher fast path (0 Dapper cache entries, distinct savepoints)
        const string pgIsolatedSchema = "p13_pg_fast_probe";
        using (var conn = new InspectingDbConnection(useSqlParams: false))
        {
            conn.Open();
            using var tx = conn.BeginTransaction();
            var pgProvider = new PostgreSqlDapperPersistenceProvider(
                Options.Create(new AsterDapperMessagingOptions { ConnectionString = "Host=localhost;Database=UnitTest;Include Error Detail=false" }),
                NullLogger<PostgreSqlDapperPersistenceProvider>.Instance);
            var publisher = new DapperOutboxPublisher(
                pgProvider,
                Options.Create(new AsterDapperMessagingOptions
                {
                    Schema = pgIsolatedSchema,
                    DefaultTransport = "rabbit",
                    CommandTimeout = TimeSpan.FromSeconds(23),
                }),
                envelopeFactory,
                timeProvider,
                NullLogger<DapperOutboxPublisher>.Instance);

            await publisher.EnqueueAsync(conn, tx, "pg-a");
            await publisher.EnqueueAsync(conn, tx, "pg-b");
            await publisher.EnqueueAsync(
                conn,
                tx,
                "pg-sched",
                new DapperOutboxPublishOptions { NotBefore = createdAt.AddMinutes(3) });
            await pgProvider.EnqueueSingleAsync(
                conn,
                tx,
                pgIsolatedSchema,
                CreateMessage(100, createdAt.UtcDateTime),
                [],
                TimeSpan.FromSeconds(23),
                CancellationToken.None);

            Assert.Equal(4, conn.RecordedCommands.Count);
            Assert.StartsWith("SAVEPOINT aster_", conn.RecordedCommands[0].CommandText, StringComparison.Ordinal);
            Assert.Contains("RELEASE SAVEPOINT aster_", conn.RecordedCommands[0].CommandText, StringComparison.Ordinal);
            Assert.NotEqual(conn.RecordedCommands[0].CommandText, conn.RecordedCommands[1].CommandText);
            Assert.Equal(19, conn.RecordedCommands[0].Parameters.Count);
            Assert.Equal(20, conn.RecordedCommands[2].Parameters.Count);
            Assert.Equal(13, conn.RecordedCommands[3].Parameters.Count);
            Assert.Equal(23, conn.RecordedMeta[0].CommandTimeout);
            Assert.True(conn.RecordedMeta[0].HasTransaction);
            Assert.Equal(4, conn.DisposedCommandCount);

            var cachedForSchema = SqlMapper.GetCachedSQL()
                .Where(t => t.Item2.Contains(pgIsolatedSchema, StringComparison.Ordinal))
                .ToArray();
            Assert.Empty(cachedForSchema);
        }
    }

    [Fact]
    public async Task CreateSavepointName_DoesNotWrapOverFiveThousandCalls_And_NullSchemaEmptyTransportsPreCancelHandledSafely()
    {
        var seen = new HashSet<string>(5_000, StringComparer.Ordinal);
        for (var i = 0; i < 5_000; i++)
        {
            var sp = DapperGuidGenerator.CreateSavepointName();
            Assert.Matches(@"\Aaster_[0-9a-f]{24}\z", sp);
            Assert.True(seen.Add(sp), $"Duplicate savepoint '{sp}' at call {i}.");
        }

        var sqlProvider = new SqlServerDapperPersistenceProvider();
        var pgProvider = new PostgreSqlDapperPersistenceProvider(
            Options.Create(new AsterDapperMessagingOptions { ConnectionString = "Host=localhost;Database=UnitTest;Include Error Detail=false" }),
            NullLogger<PostgreSqlDapperPersistenceProvider>.Instance);

        using var conn = new InspectingDbConnection(useSqlParams: true);
        conn.Open();
        using var tx = conn.BeginTransaction();
        var msg = CreateMessage(1, DateTime.UtcNow);

        // Null schema throws ArgumentException consistently (not ArgumentNullException from dictionary lookup)
        var sqlEx = await Assert.ThrowsAsync<ArgumentException>(() =>
            sqlProvider.EnqueueSingleAsync(conn, tx, null!, msg, [], TimeSpan.FromSeconds(10), CancellationToken.None));
        Assert.DoesNotContain("key", sqlEx.ParamName ?? string.Empty, StringComparison.OrdinalIgnoreCase);

        var pgEx = await Assert.ThrowsAsync<ArgumentException>(() =>
            pgProvider.EnqueueSingleAsync(conn, tx, null!, msg, [], TimeSpan.FromSeconds(10), CancellationToken.None));
        Assert.DoesNotContain("key", pgEx.ParamName ?? string.Empty, StringComparison.OrdinalIgnoreCase);

        // Empty transportNames on direct ClaimAsync returns [] without throwing IndexOutOfRangeException
        Assert.Empty(await sqlProvider.ClaimAsync(conn, "messaging", 10, TimeSpan.FromSeconds(30), [], TimeSpan.FromSeconds(10), CancellationToken.None));
        Assert.Empty(await pgProvider.ClaimAsync(conn, "messaging", 10, TimeSpan.FromSeconds(30), [], TimeSpan.FromSeconds(10), CancellationToken.None));

        // Pre-canceled 0-delivery SQL Server enqueue throws before creating commands/parameters
        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
            sqlProvider.EnqueueSingleAsync(conn, tx, "messaging", msg, [], TimeSpan.FromSeconds(10), cts.Token));
        Assert.Empty(conn.RecordedCommands);
    }

    [Fact]
    public async Task ClaimAsync_RawReader_MapsAllColumns_HandlesNullOptionalAndSentinelRows_AndEmptyPoll()
    {
        var sqlProvider = new SqlServerDapperPersistenceProvider();
        var pgProvider = new PostgreSqlDapperPersistenceProvider(
            Options.Create(new AsterDapperMessagingOptions { ConnectionString = "Host=localhost;Database=UnitTest;Include Error Detail=false" }),
            NullLogger<PostgreSqlDapperPersistenceProvider>.Instance);

        var createdUtc = new DateTime(2026, 12, 7, 10, 0, 0, DateTimeKind.Utc);
        var id1 = Guid.NewGuid();
        var tok1 = Guid.NewGuid();
        var id2 = Guid.NewGuid();
        var tok2 = Guid.NewGuid();
        var id3 = Guid.NewGuid();
        var tok3 = Guid.NewGuid();

        foreach (IDapperPersistenceProvider provider in new IDapperPersistenceProvider[] { sqlProvider, pgProvider })
        {
            // Empty poll returns empty without error
            using (var emptyConn = new Fakes.FakeDbConnection())
            {
                emptyConn.Open();
                emptyConn.ReaderHandlers.Enqueue(_ => new Fakes.EmptyDbDataReader());
                var emptyClaimed = await provider.ClaimAsync(
                    emptyConn, "messaging", 50, TimeSpan.FromSeconds(30), ["rabbit"], TimeSpan.FromSeconds(15), CancellationToken.None);
                Assert.Empty(emptyClaimed);
                Assert.Single(emptyConn.Transactions);
                Assert.True(emptyConn.Transactions[0].IsCommitted);
            }

            // Mixed rows: 1 valid (nullable fields present), 1 left-join null MessageId (sentinel), 1 malformed Headers JSON (sentinel)
            using var conn = new Fakes.FakeDbConnection();
            conn.Open();
            conn.ReaderHandlers.Enqueue(_ => new RowsDbDataReader(
            [
                [
                    id1, tok1, 2, "rabbit", "publish:orders/v1", "rk.orders",
                    "msg-1", "orders.created", 3, "application/json", """{"x":1}""", """{"h":"v"}""", createdUtc,
                    "corr-1", null, "00-tp-1", "ten-1", null,
                ],
                [
                    id2, tok2, 1, "rabbit", "publish:orders/v1", null,
                    null, null, null, null, null, null, null,
                    null, null, null, null, null,
                ],
                [
                    id3, tok3, 1, "rabbit", "publish:orders/v1", null,
                    "msg-3", "orders.created", 1, "application/json", """{"x":3}""", "{invalid-json", createdUtc,
                    null, null, null, null, null,
                ],
            ],
            [
                "Id", "LeaseToken", "AttemptCount", "TransportName", "Destination", "RoutingKey",
                "MessageId", "MessageType", "SchemaVersion", "ContentType", "Payload", "Headers", "CreatedAtUtc",
                "CorrelationId", "CausationId", "TraceParent", "TenantId", "PartitionKey",
            ]));

            var claimed = await provider.ClaimAsync(
                conn, "messaging", 50, TimeSpan.FromSeconds(30), ["rabbit", "kafka"], TimeSpan.FromSeconds(18), CancellationToken.None);

            Assert.Equal(3, claimed.Count);

            var first = claimed[0];
            Assert.Equal(id1, first.DeliveryId);
            Assert.Equal(tok1, first.LeaseToken);
            Assert.Equal(2, first.AttemptCount);
            Assert.Equal("rabbit", first.TransportName);
            Assert.Equal("publish:orders/v1", first.Destination);
            Assert.Equal("rk.orders", first.RoutingKey);
            Assert.Equal("msg-1", first.Envelope.MessageId);
            Assert.Equal("orders.created", first.Envelope.MessageType);
            Assert.Equal(3, first.Envelope.SchemaVersion);
            Assert.Equal("corr-1", first.Envelope.CorrelationId);
            Assert.Null(first.Envelope.CausationId);
            Assert.Equal("00-tp-1", first.Envelope.TraceParent);
            Assert.Equal("ten-1", first.Envelope.TenantId);
            Assert.Null(first.Envelope.PartitionKey);
            Assert.Equal("v", first.Envelope.Headers["h"]);
            Assert.Equal("""{"x":1}""", System.Text.Encoding.UTF8.GetString(first.Envelope.Body.Span));

            Assert.Equal(string.Empty, claimed[1].Envelope.MessageId);
            Assert.Equal(0, claimed[1].Envelope.SchemaVersion);
            Assert.True(claimed[1].Envelope.Body.IsEmpty);

            Assert.Equal(string.Empty, claimed[2].Envelope.MessageId);
            Assert.Equal(0, claimed[2].Envelope.SchemaVersion);
            Assert.True(claimed[2].Envelope.Body.IsEmpty);
        }
    }

    [Fact]
    public void SequentialAccessDbDataReader_RejectsOutOfOrderBackwardAndDuplicateColumnReads()
    {
        using var reader = new SequentialAccessDbDataReader(
        [
            [Guid.NewGuid(), "alpha", "beta", null],
        ]);
        Assert.True(reader.Read());

        Assert.Equal("alpha", reader.GetString(1));
        Assert.Throws<InvalidOperationException>(() => reader.GetGuid(0));
        Assert.Throws<InvalidOperationException>(() => reader.IsDBNull(0));
        Assert.Throws<InvalidOperationException>(() => reader.GetString(1));
        Assert.Throws<InvalidOperationException>(() => reader.IsDBNull(1));

        Assert.True(reader.IsDBNull(3));
        Assert.Throws<InvalidOperationException>(() => reader.IsDBNull(3));
        Assert.Throws<InvalidOperationException>(() => reader.GetString(2));
        Assert.Throws<InvalidOperationException>(() => reader.IsDBNull(2));
    }

    [Fact]
    public async Task ClaimAsync_SequentialAccess_UsesSequentialAccessBehaviorOnSqlServer_AndReadsColumnsStrictlyInOrder()
    {
        var sqlProvider = new SqlServerDapperPersistenceProvider();
        var pgProvider = new PostgreSqlDapperPersistenceProvider(
            Options.Create(new AsterDapperMessagingOptions { ConnectionString = "Host=localhost;Database=UnitTest;Include Error Detail=false" }),
            NullLogger<PostgreSqlDapperPersistenceProvider>.Instance);

        var createdUtc = new DateTime(2026, 12, 8, 4, 30, 0, DateTimeKind.Utc);
        var idFull = Guid.NewGuid();
        var tokFull = Guid.NewGuid();
        var idMissingMsg = Guid.NewGuid();
        var tokMissingMsg = Guid.NewGuid();
        var idBadHeaders = Guid.NewGuid();
        var tokBadHeaders = Guid.NewGuid();
        var idBadHeadersArray = Guid.NewGuid();
        var tokBadHeadersArray = Guid.NewGuid();
        var idBadHeadersNonString = Guid.NewGuid();
        var tokBadHeadersNonString = Guid.NewGuid();
        var idNullableCols = Guid.NewGuid();
        var tokNullableCols = Guid.NewGuid();
        var idPartialNullReq = Guid.NewGuid();
        var tokPartialNullReq = Guid.NewGuid();

        object?[][] BuildRows() =>
        [
            // (a) Full row with all 18 columns populated
            [
                idFull, tokFull, 3, "rabbit", "publish:orders.created/v2", "rk.orders",
                "msg-full", "orders.created", 2, "application/json", """{"orderId":42}""", """{"h1":"v1","h2":"v2"}""", createdUtc,
                "corr-full", "caus-full", "00-trace-full", "tenant-full", "pk-full",
            ],
            // (b) LEFT JOIN miss: message columns 6..17 are all null -> InvalidEnvelopeSentinel
            [
                idMissingMsg, tokMissingMsg, 1, "rabbit", "publish:orders.created/v2", "rk.missing",
                null, null, null, null, null, null, null,
                null, null, null, null, null,
            ],
            // (c1) Malformed Headers JSON -> InvalidEnvelopeSentinel
            [
                idBadHeaders, tokBadHeaders, 1, "rabbit", "publish:orders.created/v2", null,
                "msg-bad-json", "orders.created", 1, "application/json", """{"x":1}""", "{not-json", createdUtc,
                "corr-ignored", null, null, null, null,
            ],
            // (c2) Non-object Headers JSON -> InvalidEnvelopeSentinel
            [
                idBadHeadersArray, tokBadHeadersArray, 1, "rabbit", "publish:orders.created/v2", null,
                "msg-bad-arr", "orders.created", 1, "application/json", """{"x":2}""", "[1,2]", createdUtc,
                null, null, null, null, null,
            ],
            // (c3) Non-string Header value -> InvalidEnvelopeSentinel
            [
                idBadHeadersNonString, tokBadHeadersNonString, 1, "rabbit", "publish:orders.created/v2", null,
                "msg-bad-val", "orders.created", 1, "application/json", """{"x":3}""", """{"n":123}""", createdUtc,
                null, null, null, null, null,
            ],
            // (d) All nullable columns null + empty {} headers (follows sentinel rows cleanly)
            [
                idNullableCols, tokNullableCols, 4, "kafka", "send:payments/v1", null,
                "msg-nulls", "payments.authorized", 1, "application/json", """{"ok":true}""", "{}", createdUtc.AddSeconds(10),
                null, null, null, null, null,
            ],
            // (e) Partial-null required column (CreatedAtUtc is null) -> InvalidEnvelopeSentinel
            [
                idPartialNullReq, tokPartialNullReq, 1, "kafka", "send:payments/v1", null,
                "msg-partial-null", "payments.authorized", 1, "application/json", """{"ok":false}""", "{}", null,
                "corr-p", null, null, null, null,
            ],
        ];

        string[] colNames =
        [
            "Id", "LeaseToken", "AttemptCount", "TransportName", "Destination", "RoutingKey",
            "MessageId", "MessageType", "SchemaVersion", "ContentType", "Payload", "Headers", "CreatedAtUtc",
            "CorrelationId", "CausationId", "TraceParent", "TenantId", "PartitionKey",
        ];

        foreach (IDapperPersistenceProvider provider in new IDapperPersistenceProvider[] { sqlProvider, pgProvider })
        {
            using var conn = new Fakes.FakeDbConnection();
            conn.Open();
            conn.ReaderHandlers.Enqueue(_ => new SequentialAccessDbDataReader(BuildRows(), colNames));

            var claimed = await provider.ClaimAsync(
                conn, "messaging", 50, TimeSpan.FromSeconds(30), ["rabbit", "kafka"], TimeSpan.FromSeconds(18), CancellationToken.None);

            if (provider is SqlServerDapperPersistenceProvider)
            {
                var behavior = Assert.Single(conn.ReaderBehaviors);
                Assert.True((behavior & CommandBehavior.SequentialAccess) != 0, $"Expected SequentialAccess, got {behavior}.");
                Assert.True((behavior & CommandBehavior.SingleResult) != 0, $"Expected SingleResult, got {behavior}.");
            }

            Assert.Equal(7, claimed.Count);

            // (a) Full row
            var full = claimed[0];
            Assert.Equal(idFull, full.DeliveryId);
            Assert.Equal(tokFull, full.LeaseToken);
            Assert.Equal(3, full.AttemptCount);
            Assert.Equal("rabbit", full.TransportName);
            Assert.Equal("publish:orders.created/v2", full.Destination);
            Assert.Equal("rk.orders", full.RoutingKey);
            Assert.Equal("msg-full", full.Envelope.MessageId);
            Assert.Equal("orders.created", full.Envelope.MessageType);
            Assert.Equal(2, full.Envelope.SchemaVersion);
            Assert.Equal("application/json", full.Envelope.ContentType);
            Assert.Equal(new DateTimeOffset(createdUtc, TimeSpan.Zero), full.Envelope.CreatedAtUtc);
            Assert.Equal("corr-full", full.Envelope.CorrelationId);
            Assert.Equal("caus-full", full.Envelope.CausationId);
            Assert.Equal("00-trace-full", full.Envelope.TraceParent);
            Assert.Equal("tenant-full", full.Envelope.TenantId);
            Assert.Equal("pk-full", full.Envelope.PartitionKey);
            Assert.Equal("v1", full.Envelope.Headers["h1"]);
            Assert.Equal("v2", full.Envelope.Headers["h2"]);
            Assert.Equal("""{"orderId":42}""", System.Text.Encoding.UTF8.GetString(full.Envelope.Body.Span));

            // (b), (c1), (c2), (c3), (e) -> InvalidEnvelopeSentinel
            foreach (var sentinelIdx in new[] { 1, 2, 3, 4, 6 })
            {
                var item = claimed[sentinelIdx];
                Assert.Equal(string.Empty, item.Envelope.MessageId);
                Assert.Equal(string.Empty, item.Envelope.MessageType);
                Assert.Equal(0, item.Envelope.SchemaVersion);
                Assert.Equal(string.Empty, item.Envelope.ContentType);
                Assert.Equal(DateTimeOffset.UnixEpoch, item.Envelope.CreatedAtUtc);
                Assert.Null(item.Envelope.CorrelationId);
                Assert.Null(item.Envelope.CausationId);
                Assert.Null(item.Envelope.TraceParent);
                Assert.Null(item.Envelope.TenantId);
                Assert.Null(item.Envelope.PartitionKey);
                Assert.Empty(item.Envelope.Headers);
                Assert.True(item.Envelope.Body.IsEmpty);
            }

            Assert.Equal("rk.missing", claimed[1].RoutingKey);

            // (d) Nullable fields null + empty headers
            var nullableRow = claimed[5];
            Assert.Equal(idNullableCols, nullableRow.DeliveryId);
            Assert.Equal(tokNullableCols, nullableRow.LeaseToken);
            Assert.Equal(4, nullableRow.AttemptCount);
            Assert.Equal("kafka", nullableRow.TransportName);
            Assert.Equal("send:payments/v1", nullableRow.Destination);
            Assert.Null(nullableRow.RoutingKey);
            Assert.Equal("msg-nulls", nullableRow.Envelope.MessageId);
            Assert.Equal("payments.authorized", nullableRow.Envelope.MessageType);
            Assert.Equal(1, nullableRow.Envelope.SchemaVersion);
            Assert.Equal("application/json", nullableRow.Envelope.ContentType);
            Assert.Equal(new DateTimeOffset(createdUtc.AddSeconds(10), TimeSpan.Zero), nullableRow.Envelope.CreatedAtUtc);
            Assert.Null(nullableRow.Envelope.CorrelationId);
            Assert.Null(nullableRow.Envelope.CausationId);
            Assert.Null(nullableRow.Envelope.TraceParent);
            Assert.Null(nullableRow.Envelope.TenantId);
            Assert.Null(nullableRow.Envelope.PartitionKey);
            Assert.Empty(nullableRow.Envelope.Headers);
            Assert.Equal("""{"ok":true}""", System.Text.Encoding.UTF8.GetString(nullableRow.Envelope.Body.Span));
        }
    }

    [Fact]
    public async Task MarkPublishedBatchAsync_RawReader_HandlesAllUpdated_PartialLost_AndEmpty()
    {
        var sqlProvider = new SqlServerDapperPersistenceProvider();
        var pgProvider = new PostgreSqlDapperPersistenceProvider(
            Options.Create(new AsterDapperMessagingOptions { ConnectionString = "Host=localhost;Database=UnitTest;Include Error Detail=false" }),
            NullLogger<PostgreSqlDapperPersistenceProvider>.Instance);

        var items = Enumerable.Range(0, 5)
            .Select(_ => new OutboxLeaseRef(Guid.NewGuid(), Guid.NewGuid()))
            .ToArray();

        foreach (IDapperPersistenceProvider provider in new IDapperPersistenceProvider[] { sqlProvider, pgProvider })
        {
            // All updated -> empty lost list
            using (var conn = new Fakes.FakeDbConnection())
            {
                conn.Open();
                conn.ReaderHandlers.Enqueue(_ => new RowsDbDataReader(
                    items.Select(i => new object?[] { i.DeliveryId }).ToArray()));

                var lostAllOk = await provider.MarkPublishedBatchAsync(
                    conn, "messaging", items, TimeSpan.FromSeconds(15), CancellationToken.None);
                Assert.Empty(lostAllOk);
            }

            // Partial update -> items 1 and 3 lost in original order
            using (var conn = new Fakes.FakeDbConnection())
            {
                conn.Open();
                conn.ReaderHandlers.Enqueue(_ => new RowsDbDataReader(
                [
                    [items[0].DeliveryId],
                    [items[2].DeliveryId],
                    [items[4].DeliveryId],
                ]));

                var lostPartial = await provider.MarkPublishedBatchAsync(
                    conn, "messaging", items, TimeSpan.FromSeconds(15), CancellationToken.None);
                Assert.Equal([items[1].DeliveryId, items[3].DeliveryId], lostPartial);
            }

            // All lost (empty reader)
            using (var conn = new Fakes.FakeDbConnection())
            {
                conn.Open();
                var lostAll = await provider.MarkPublishedBatchAsync(
                    conn, "messaging", items, TimeSpan.FromSeconds(15), CancellationToken.None);
                Assert.Equal(items.Select(i => i.DeliveryId).ToArray(), lostAll);
            }
        }
    }

    [Fact]
    public async Task ExistsInbox_TryInsertInboxFirst_And_Reschedule_RawAdo_PreserveSemantics()
    {
        var sqlProvider = new SqlServerDapperPersistenceProvider();
        var pgProvider = new PostgreSqlDapperPersistenceProvider(
            Options.Create(new AsterDapperMessagingOptions { ConnectionString = "Host=localhost;Database=UnitTest;Include Error Detail=false" }),
            NullLogger<PostgreSqlDapperPersistenceProvider>.Instance);

        foreach (IDapperPersistenceProvider provider in new IDapperPersistenceProvider[] { sqlProvider, pgProvider })
        {
            using var conn = new Fakes.FakeDbConnection();
            conn.Open();
            using var tx = conn.BeginTransaction();

            conn.ScalarHandlers.Enqueue(_ => 1);
            conn.ScalarHandlers.Enqueue(_ => null);
            Assert.True(await provider.ExistsInboxAsync(conn, null, "messaging", "c1", "rabbit", "m1", TimeSpan.FromSeconds(10), CancellationToken.None));
            Assert.False(await provider.ExistsInboxAsync(conn, tx, "messaging", "c1", "rabbit", "m2", TimeSpan.FromSeconds(10), CancellationToken.None));
            Assert.False(conn.Commands[0].HasTransaction);
            Assert.True(conn.Commands[1].HasTransaction);

            var rec = new InboxInsertRecord("c1", "rabbit", "m1", "evt", DateTime.UtcNow);
            conn.ScalarHandlers.Enqueue(_ => 1);
            conn.ScalarHandlers.Enqueue(_ => DBNull.Value);
            Assert.True(await provider.TryInsertInboxFirstAsync(conn, tx, "messaging", rec, TimeSpan.FromSeconds(10), CancellationToken.None));
            Assert.False(await provider.TryInsertInboxFirstAsync(conn, tx, "messaging", rec, TimeSpan.FromSeconds(10), CancellationToken.None));

            conn.NonQueryHandlers.Enqueue(_ => 1);
            conn.NonQueryHandlers.Enqueue(_ => 0);
            Assert.True(await provider.RescheduleAsync(conn, "messaging", Guid.NewGuid(), Guid.NewGuid(), TimeSpan.FromSeconds(5), "boom", TimeSpan.FromSeconds(10), CancellationToken.None));
            Assert.False(await provider.RescheduleAsync(conn, "messaging", Guid.NewGuid(), Guid.NewGuid(), TimeSpan.FromSeconds(5), "boom", TimeSpan.FromSeconds(10), CancellationToken.None));
        }

        // SQL Server overflows DATEADD integer seconds range cleanly before executing SQL
        using var checkConn = new InspectingDbConnection(useSqlParams: true);
        checkConn.Open();
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() =>
            sqlProvider.RescheduleAsync(
                checkConn, "messaging", Guid.NewGuid(), Guid.NewGuid(), TimeSpan.FromDays(30_000), "err", TimeSpan.FromSeconds(10), CancellationToken.None));
        Assert.Empty(checkConn.RecordedCommands);
    }

    [Fact]
    public void RealDriver_PooledParameters_DetachAndClearSensitiveValuesAcrossReuses()
    {
        var createdUtc = new DateTime(2026, 12, 7, 11, 0, 0, DateTimeKind.Utc);
        var msgSensitive = new OutboxMessageRecord(
            Guid.NewGuid(), "secret-mid", "orders.paid", 2, "application/json", createdUtc,
            "secret-corr", "secret-caus", "00-secret-tp", "secret-tenant", "secret-pk",
            """{"x-secret":"token"}""", """{"ssn":"123-45-6789"}""");
        var delSensitive = new OutboxDeliveryRecord(
            Guid.NewGuid(), msgSensitive.Id, "rabbit", "publish:orders.paid/v2", "rk-secret", 0, 0, createdUtc.AddMinutes(2));

        // 1. SQL Server real SqlParameter[] pool detach + clear + zero stale-leak on null reuse
        var sqlPool = new FixedObjectPool<SqlParameter[]>(4);
        var sqlArr = SqlServerHotPath.CreateSingleOneScheduledParams();
        using (var sqlCmd1 = new SqlCommand())
        {
            SqlServerHotPath.PopulateSingleOneSqlParams(sqlArr, "aster_0123456789abcdef01234567", msgSensitive, delSensitive, isScheduled: true);
            foreach (var p in sqlArr)
            {
                sqlCmd1.Parameters.Add(p);
            }

            Assert.Equal("secret-corr", sqlCmd1.Parameters["@CorrelationId"].Value);
            SqlServerHotPath.ReleasePooledParams(sqlCmd1, sqlArr, sqlPool);
            Assert.Empty(sqlCmd1.Parameters);
        }

        // While sitting in pool, every slot must be scrubbed to DBNull.Value (no payload/PII retention).
        foreach (var p in sqlArr)
        {
            Assert.Equal(DBNull.Value, p.Value);
        }

        var sqlReused = sqlPool.TryRent();
        Assert.Same(sqlArr, sqlReused);
        var msgNulls = new OutboxMessageRecord(
            Guid.NewGuid(), "nulls-mid", "orders.paid", 2, "application/json", createdUtc,
            null, null, null, null, null, "{}", """{"ok":true}""");
        var delNulls = new OutboxDeliveryRecord(
            Guid.NewGuid(), msgNulls.Id, "rabbit", "publish:orders.paid/v2", null, 0, 0, createdUtc.AddMinutes(3));
        using (var sqlCmd2 = new SqlCommand())
        {
            SqlServerHotPath.PopulateSingleOneSqlParams(sqlReused!, "aster_fedcba9876543210fedcba98", msgNulls, delNulls, isScheduled: true);
            foreach (var p in sqlReused!)
            {
                sqlCmd2.Parameters.Add(p);
            }

            Assert.Equal(DBNull.Value, sqlCmd2.Parameters["@CorrelationId"].Value);
            Assert.Equal(DBNull.Value, sqlCmd2.Parameters["@CausationId"].Value);
            Assert.Equal(DBNull.Value, sqlCmd2.Parameters["@TraceParent"].Value);
            Assert.Equal(DBNull.Value, sqlCmd2.Parameters["@TenantId"].Value);
            Assert.Equal(DBNull.Value, sqlCmd2.Parameters["@PartitionKey"].Value);
            Assert.Equal(DBNull.Value, sqlCmd2.Parameters["@rk0"].Value);
            Assert.Equal(SqlDbType.NVarChar, sqlCmd2.Parameters["@CorrelationId"].SqlDbType);
            Assert.Equal(128, sqlCmd2.Parameters["@CorrelationId"].Size);
            SqlServerHotPath.ReleasePooledParams(sqlCmd2, sqlReused, sqlPool);
        }

        // 2. PostgreSQL real NpgsqlParameter[] pool detach + clear + zero stale-leak on null reuse
        var pgPool = new FixedObjectPool<NpgsqlParameter[]>(4);
        var pgArr = PostgreSqlHotPath.CreateSingleOneScheduledParams();
        using (var pgCmd1 = new NpgsqlCommand())
        {
            PostgreSqlHotPath.PopulateSingleOneNpgsqlParams(pgArr, msgSensitive, delSensitive, isScheduled: true);
            foreach (var p in pgArr)
            {
                pgCmd1.Parameters.Add(p);
            }

            Assert.Equal("secret-tenant", pgCmd1.Parameters["@TenantId"].Value);
            PostgreSqlHotPath.ReleasePooledParams(pgCmd1, pgArr, pgPool);
            Assert.Empty(pgCmd1.Parameters);
        }

        foreach (var p in pgArr)
        {
            Assert.Equal(DBNull.Value, p.Value);
        }

        var pgReused = pgPool.TryRent();
        Assert.Same(pgArr, pgReused);
        using (var pgCmd2 = new NpgsqlCommand())
        {
            PostgreSqlHotPath.PopulateSingleOneNpgsqlParams(pgReused!, msgNulls, delNulls, isScheduled: true);
            foreach (var p in pgReused!)
            {
                pgCmd2.Parameters.Add(p);
            }

            Assert.Equal(DBNull.Value, pgCmd2.Parameters["@CorrelationId"].Value);
            Assert.Equal(DBNull.Value, pgCmd2.Parameters["@TenantId"].Value);
            Assert.Equal(DBNull.Value, pgCmd2.Parameters["@rk0"].Value);
            Assert.Equal(NpgsqlTypes.NpgsqlDbType.Uuid, pgCmd2.Parameters["@Id"].NpgsqlDbType);
            Assert.Equal(NpgsqlTypes.NpgsqlDbType.TimestampTz, pgCmd2.Parameters["@na0"].NpgsqlDbType);
            PostgreSqlHotPath.ReleasePooledParams(pgCmd2, pgReused, pgPool);
        }
    }

    private sealed class StaticTimeProvider(DateTimeOffset utcNow) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => utcNow;
    }

    private sealed class StaticEnvelopeFactory(DateTimeOffset createdAtUtc) : IMessageEnvelopeFactory
    {
        private static readonly IReadOnlyDictionary<string, string> Headers = new Dictionary<string, string>(StringComparer.Ordinal);
        private static readonly ReadOnlyMemory<byte> Payload = """{"ok":true}"""u8.ToArray();

        public MessageEnvelope Create(object message, MessageOptions? options = null) =>
            new(
                MessageId: "env-" + message.ToString(),
                MessageType: "perf.event",
                SchemaVersion: 1,
                ContentType: "application/json",
                CreatedAtUtc: createdAtUtc,
                CorrelationId: "corr-env",
                CausationId: null,
                TraceParent: "00-trace-01",
                TenantId: "tenant-env",
                PartitionKey: null,
                Headers: Headers,
                Body: Payload);
    }

    private sealed class RowsDbDataReader(object?[][] rows, string[]? columnNames = null) : DbDataReader
    {
        private int _index = -1;

        public override int Depth => 0;
        public override int FieldCount => rows.Length > 0 ? rows[0].Length : (columnNames?.Length ?? 0);
        public override bool HasRows => rows.Length > 0;
        public override bool IsClosed => false;
        public override int RecordsAffected => 0;
        public override object this[int ordinal] => GetValue(ordinal);
        public override object this[string name] => throw new NotSupportedException();
        public override bool Read() => ++_index < rows.Length;
        public override Task<bool> ReadAsync(CancellationToken cancellationToken) => Task.FromResult(Read());
        public override bool NextResult() => false;
        public override Task<bool> NextResultAsync(CancellationToken cancellationToken) => Task.FromResult(false);
        public override bool IsDBNull(int ordinal) => rows[_index][ordinal] is null or DBNull;
        public override object GetValue(int ordinal) => rows[_index][ordinal] ?? DBNull.Value;
        public override Guid GetGuid(int ordinal) => (Guid)rows[_index][ordinal]!;
        public override int GetInt32(int ordinal) => (int)rows[_index][ordinal]!;
        public override string GetString(int ordinal) => (string)rows[_index][ordinal]!;
        public override DateTime GetDateTime(int ordinal) => (DateTime)rows[_index][ordinal]!;
        public override bool GetBoolean(int ordinal) => (bool)rows[_index][ordinal]!;
        public override byte GetByte(int ordinal) => (byte)rows[_index][ordinal]!;
        public override long GetInt64(int ordinal) => (long)rows[_index][ordinal]!;
        public override short GetInt16(int ordinal) => (short)rows[_index][ordinal]!;
        public override decimal GetDecimal(int ordinal) => (decimal)rows[_index][ordinal]!;
        public override double GetDouble(int ordinal) => (double)rows[_index][ordinal]!;
        public override float GetFloat(int ordinal) => (float)rows[_index][ordinal]!;
        public override char GetChar(int ordinal) => (char)rows[_index][ordinal]!;
        public override long GetBytes(int ordinal, long dataOffset, byte[]? buffer, int bufferOffset, int length) => 0;
        public override long GetChars(int ordinal, long dataOffset, char[]? buffer, int bufferOffset, int length) => 0;
        public override string GetDataTypeName(int ordinal) => string.Empty;
        public override Type GetFieldType(int ordinal)
        {
            var rowIdx = _index >= 0 && _index < rows.Length ? _index : 0;
            return rows.Length > 0 ? rows[rowIdx][ordinal]?.GetType() ?? typeof(object) : typeof(object);
        }
        public override string GetName(int ordinal) => columnNames is not null ? columnNames[ordinal] : $"col{ordinal}";
        public override int GetOrdinal(string name) => columnNames is not null ? Array.IndexOf(columnNames, name) : -1;
        public override int GetValues(object[] values) => 0;
        public override IEnumerator GetEnumerator() => Array.Empty<object>().GetEnumerator();
    }

    private sealed class SequentialAccessDbDataReader(object?[][] rows, string[]? columnNames = null) : DbDataReader
    {
        private int _index = -1;
        private int _lastReadOrdinal = -1;
        private int _lastCheckedOrdinal = -1;

        public override int Depth => 0;
        public override int FieldCount => rows.Length > 0 ? rows[0].Length : (columnNames?.Length ?? 0);
        public override bool HasRows => rows.Length > 0;
        public override bool IsClosed => false;
        public override int RecordsAffected => 0;
        public override object this[int ordinal] => GetValue(ordinal);
        public override object this[string name] => throw new NotSupportedException();

        public override bool Read()
        {
            _lastReadOrdinal = -1;
            _lastCheckedOrdinal = -1;
            return ++_index < rows.Length;
        }

        public override Task<bool> ReadAsync(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.FromResult(Read());
        }

        public override bool NextResult() => false;
        public override Task<bool> NextResultAsync(CancellationToken cancellationToken) => Task.FromResult(false);

        public override bool IsDBNull(int ordinal)
        {
            ValidateRowAndOrdinal(ordinal);
            if (ordinal <= _lastReadOrdinal || ordinal <= _lastCheckedOrdinal)
            {
                throw new InvalidOperationException(
                    $"Invalid sequential IsDBNull({ordinal}) after checked={_lastCheckedOrdinal}, read={_lastReadOrdinal}.");
            }

            _lastCheckedOrdinal = ordinal;
            return rows[_index][ordinal] is null or DBNull;
        }

        private object? ReadColumnRaw(int ordinal)
        {
            ValidateRowAndOrdinal(ordinal);
            if (ordinal <= _lastReadOrdinal || ordinal < _lastCheckedOrdinal)
            {
                throw new InvalidOperationException(
                    $"Invalid sequential Get({ordinal}) after checked={_lastCheckedOrdinal}, read={_lastReadOrdinal}.");
            }

            _lastReadOrdinal = ordinal;
            _lastCheckedOrdinal = ordinal;
            return rows[_index][ordinal];
        }

        private T ReadTyped<T>(int ordinal)
        {
            var value = ReadColumnRaw(ordinal);
            if (value is null or DBNull)
            {
                throw new InvalidCastException($"Column {ordinal} is DBNull.");
            }

            return (T)value;
        }

        private void ValidateRowAndOrdinal(int ordinal)
        {
            if (_index < 0 || _index >= rows.Length)
            {
                throw new InvalidOperationException("Reader is not positioned on a valid row.");
            }

            if ((uint)ordinal >= (uint)FieldCount)
            {
                throw new ArgumentOutOfRangeException(nameof(ordinal));
            }
        }

        public override object GetValue(int ordinal) => ReadColumnRaw(ordinal) ?? DBNull.Value;
        public override Guid GetGuid(int ordinal) => ReadTyped<Guid>(ordinal);
        public override int GetInt32(int ordinal) => ReadTyped<int>(ordinal);
        public override string GetString(int ordinal) => ReadTyped<string>(ordinal);
        public override DateTime GetDateTime(int ordinal) => ReadTyped<DateTime>(ordinal);
        public override bool GetBoolean(int ordinal) => ReadTyped<bool>(ordinal);
        public override byte GetByte(int ordinal) => ReadTyped<byte>(ordinal);
        public override long GetInt64(int ordinal) => ReadTyped<long>(ordinal);
        public override short GetInt16(int ordinal) => ReadTyped<short>(ordinal);
        public override decimal GetDecimal(int ordinal) => ReadTyped<decimal>(ordinal);
        public override double GetDouble(int ordinal) => ReadTyped<double>(ordinal);
        public override float GetFloat(int ordinal) => ReadTyped<float>(ordinal);
        public override char GetChar(int ordinal) => ReadTyped<char>(ordinal);
        public override long GetBytes(int ordinal, long dataOffset, byte[]? buffer, int bufferOffset, int length)
        {
            _ = ReadColumnRaw(ordinal);
            return 0;
        }
        public override long GetChars(int ordinal, long dataOffset, char[]? buffer, int bufferOffset, int length)
        {
            _ = ReadColumnRaw(ordinal);
            return 0;
        }
        public override string GetDataTypeName(int ordinal) => string.Empty;
        public override Type GetFieldType(int ordinal)
        {
            var rowIdx = _index >= 0 && _index < rows.Length ? _index : 0;
            return rows.Length > 0 ? rows[rowIdx][ordinal]?.GetType() ?? typeof(object) : typeof(object);
        }
        public override string GetName(int ordinal) => columnNames is not null ? columnNames[ordinal] : $"col{ordinal}";
        public override int GetOrdinal(string name) => columnNames is not null ? Array.IndexOf(columnNames, name) : -1;
        public override int GetValues(object[] values) => throw new InvalidOperationException("Use sequential per-column getters.");
        public override IEnumerator GetEnumerator() => Array.Empty<object>().GetEnumerator();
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

    private sealed record CapturedCommandMeta(
        int CommandTimeout,
        bool HasTransaction);

    private sealed class InspectingDbConnection(bool useSqlParams) : DbConnection
    {
        private ConnectionState _state = ConnectionState.Closed;
        private string _connectionString = string.Empty;

        public List<CapturedCommand> RecordedCommands { get; } = [];
        public List<CapturedCommandMeta> RecordedMeta { get; } = [];
        public int DisposedCommandCount { get; private set; }
        public Queue<Func<string, object?>> ScalarHandlers { get; } = new();
        public int TotalStringLookupCount { get; private set; }
        internal void IncrementLookupCount() => TotalStringLookupCount++;
        internal void IncrementDisposedCommandCount() => DisposedCommandCount++;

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
            owner.RecordedMeta.Add(new CapturedCommandMeta(CommandTimeout, _tx is not null));
        }

        protected override void Dispose(bool disposing)
        {
            if (disposing)
            {
                owner.IncrementDisposedCommandCount();
            }

            base.Dispose(disposing);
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

    [Fact]
    public async Task SqlServerHotPath_WhenCommandDisposeThrows_ReturnsPooledArrayExactlyOnce()
    {
        var createdUtc = new DateTime(2026, 12, 7, 12, 0, 0, DateTimeKind.Utc);
        var msg = CreateMessage(1, createdUtc);
        var del = CreateDelivery(msg.Id, 0, scheduledUtc: null, routingKey: "rk");
        var schemaCache = SqlServerHotPath.GetSchemaCache("messaging");
        var inbox = new InboxInsertRecord("c1", "rabbit", "m1", "evt", createdUtc);
        var leaseRefs = new[] { new OutboxLeaseRef(Guid.NewGuid(), Guid.NewGuid()) };

        async Task AssertSingleReturn(Func<PooledLifecycleTestDbConnection, DbTransaction, FixedObjectPool<SqlParameter[]>, Task> invoke)
        {
            var pool = new FixedObjectPool<SqlParameter[]>(4);
            using var conn = new PooledLifecycleTestDbConnection { ThrowOnDispose = true };
            conn.Open();
            using var tx = conn.BeginTransaction();

            await Assert.ThrowsAsync<InvalidOperationException>(() => invoke(conn, tx, pool));

            Assert.Equal(1, conn.DisposeCallCount);
            var first = pool.TryRent();
            var second = pool.TryRent();
            Assert.NotNull(first);
            Assert.Null(second);
        }

        await AssertSingleReturn((c, tx, p) => SqlServerHotPath.EnqueueSingleDeliveryFastAsync(
            c, tx, "messaging", msg, del, TimeSpan.FromSeconds(10), CancellationToken.None, p));
        await AssertSingleReturn((c, tx, p) => SqlServerHotPath.EnqueueSingleZeroFastAsync(
            c, tx, schemaCache, msg, 10, CancellationToken.None, p));
        await AssertSingleReturn((c, tx, p) => SqlServerHotPath.ExistsInboxAsync(
            c, tx, "messaging", "c1", "rabbit", "m1", TimeSpan.FromSeconds(10), CancellationToken.None, p));
        await AssertSingleReturn((c, tx, p) => SqlServerHotPath.TryInsertInboxFirstAsync(
            c, tx, "messaging", inbox, TimeSpan.FromSeconds(10), CancellationToken.None, p));
        await AssertSingleReturn((c, _, p) => SqlServerHotPath.RescheduleAsync(
            c, "messaging", Guid.NewGuid(), Guid.NewGuid(), TimeSpan.FromSeconds(5), "err", TimeSpan.FromSeconds(10), CancellationToken.None, p));
        await AssertSingleReturn((c, _, p) => SqlServerHotPath.ClaimAsync(
            c, "messaging", 10, TimeSpan.FromSeconds(30), ["rabbit"], TimeSpan.FromSeconds(10), CancellationToken.None, p));
        await AssertSingleReturn((c, _, p) => SqlServerHotPath.MarkPublishedBatchAsync(
            c, "messaging", leaseRefs, TimeSpan.FromSeconds(10), CancellationToken.None, p));
    }

    [Fact]
    public async Task PostgreSqlHotPath_WhenCommandDisposeThrows_ReturnsPooledArrayExactlyOnce()
    {
        var createdUtc = new DateTime(2026, 12, 7, 12, 0, 0, DateTimeKind.Utc);
        var msg = CreateMessage(1, createdUtc);
        var del = CreateDelivery(msg.Id, 0, scheduledUtc: null, routingKey: "rk");
        var schemaCache = PostgreSqlHotPath.GetSchemaCache("messaging");
        var inbox = new InboxInsertRecord("c1", "rabbit", "m1", "evt", createdUtc);
        var leaseRefs = new[] { new OutboxLeaseRef(Guid.NewGuid(), Guid.NewGuid()) };

        async Task AssertSingleReturn(Func<PooledLifecycleTestDbConnection, DbTransaction, FixedObjectPool<NpgsqlParameter[]>, Task> invoke)
        {
            var pool = new FixedObjectPool<NpgsqlParameter[]>(4);
            using var conn = new PooledLifecycleTestDbConnection { ThrowOnDispose = true };
            conn.Open();
            using var tx = conn.BeginTransaction();

            await Assert.ThrowsAsync<InvalidOperationException>(() => invoke(conn, tx, pool));

            Assert.Equal(1, conn.DisposeCallCount);
            var first = pool.TryRent();
            var second = pool.TryRent();
            Assert.NotNull(first);
            Assert.Null(second);
        }

        await AssertSingleReturn((c, tx, p) => PostgreSqlHotPath.EnqueueSingleDeliveryFastAsync(
            c, tx, "messaging", msg, del, TimeSpan.FromSeconds(10), CancellationToken.None, p));
        await AssertSingleReturn((c, tx, p) => PostgreSqlHotPath.EnqueueSingleZeroFastAsync(
            c, tx, schemaCache, msg, 10, CancellationToken.None, p));
        await AssertSingleReturn((c, tx, p) => PostgreSqlHotPath.ExistsInboxAsync(
            c, tx, "messaging", "c1", "rabbit", "m1", TimeSpan.FromSeconds(10), CancellationToken.None, p));
        await AssertSingleReturn((c, tx, p) => PostgreSqlHotPath.TryInsertInboxFirstAsync(
            c, tx, "messaging", inbox, TimeSpan.FromSeconds(10), CancellationToken.None, p));
        await AssertSingleReturn((c, _, p) => PostgreSqlHotPath.RescheduleAsync(
            c, "messaging", Guid.NewGuid(), Guid.NewGuid(), TimeSpan.FromSeconds(5), "err", TimeSpan.FromSeconds(10), CancellationToken.None, p));
        await AssertSingleReturn((c, _, p) => PostgreSqlHotPath.ClaimAsync(
            c, "messaging", 10, TimeSpan.FromSeconds(30), ["rabbit"], TimeSpan.FromSeconds(10), CancellationToken.None, p));
        await AssertSingleReturn((c, _, p) => PostgreSqlHotPath.MarkPublishedBatchAsync(
            c, "messaging", leaseRefs, TimeSpan.FromSeconds(10), CancellationToken.None, p));
    }

    [Fact]
    public async Task SqlServerHotPath_PendingExecuteTask_DoesNotReturnPooledArrayUntilTaskCompletes()
    {
        var createdUtc = new DateTime(2026, 12, 7, 12, 0, 0, DateTimeKind.Utc);
        var msg = CreateMessage(1, createdUtc);
        var del = CreateDelivery(msg.Id, 0, scheduledUtc: null, routingKey: "rk");
        var schemaCache = SqlServerHotPath.GetSchemaCache("messaging");
        var inbox = new InboxInsertRecord("c1", "rabbit", "m1", "evt", createdUtc);
        var leaseRefs = new[] { new OutboxLeaseRef(Guid.NewGuid(), Guid.NewGuid()) };

        async Task AssertPendingHoldsPool<TResult>(
            Func<PooledLifecycleTestDbConnection, DbTransaction, FixedObjectPool<SqlParameter[]>, Task> invoke,
            Action<PooledLifecycleTestDbConnection, TaskCompletionSource<TResult>> attachTcs,
            Action<TaskCompletionSource<TResult>> completeTcs,
            bool expectFault = false)
        {
            var pool = new FixedObjectPool<SqlParameter[]>(4);
            using var warmupConn = new PooledLifecycleTestDbConnection();
            warmupConn.Open();
            using var warmupTx = warmupConn.BeginTransaction();
            await invoke(warmupConn, warmupTx, pool);

            var seeded = pool.TryRent();
            Assert.NotNull(seeded);
            pool.Return(seeded);

            var tcs = new TaskCompletionSource<TResult>(TaskCreationOptions.RunContinuationsAsynchronously);
            using var conn = new PooledLifecycleTestDbConnection();
            conn.Open();
            using var tx = conn.BeginTransaction();
            attachTcs(conn, tcs);

            var inFlight = invoke(conn, tx, pool);
            Assert.False(inFlight.IsCompleted);
            Assert.Null(pool.TryRent());

            completeTcs(tcs);
            if (expectFault)
            {
                await Assert.ThrowsAsync<InvalidOperationException>(() => inFlight);
            }
            else
            {
                await inFlight;
            }

            var returned = pool.TryRent();
            Assert.Same(seeded, returned);
            Assert.Null(pool.TryRent());
        }

        await AssertPendingHoldsPool<int>(
            (c, tx, p) => SqlServerHotPath.EnqueueSingleDeliveryFastAsync(c, tx, "messaging", msg, del, TimeSpan.FromSeconds(10), CancellationToken.None, p),
            (c, tcs) => c.PendingNonQueryTasks.Enqueue(tcs.Task),
            tcs => tcs.SetResult(1));

        await AssertPendingHoldsPool<int>(
            (c, tx, p) => SqlServerHotPath.EnqueueSingleDeliveryFastAsync(c, tx, "messaging", msg, del, TimeSpan.FromSeconds(10), CancellationToken.None, p),
            (c, tcs) => c.PendingNonQueryTasks.Enqueue(tcs.Task),
            tcs => tcs.SetException(new InvalidOperationException("Simulated async failure")),
            expectFault: true);

        await AssertPendingHoldsPool<int>(
            (c, tx, p) => SqlServerHotPath.EnqueueSingleZeroFastAsync(c, tx, schemaCache, msg, 10, CancellationToken.None, p),
            (c, tcs) => c.PendingNonQueryTasks.Enqueue(tcs.Task),
            tcs => tcs.SetResult(1));

        await AssertPendingHoldsPool<object?>(
            (c, tx, p) => SqlServerHotPath.ExistsInboxAsync(c, tx, "messaging", "c1", "rabbit", "m1", TimeSpan.FromSeconds(10), CancellationToken.None, p),
            (c, tcs) => c.PendingScalarTasks.Enqueue(tcs.Task),
            tcs => tcs.SetResult(1));

        await AssertPendingHoldsPool<object?>(
            (c, tx, p) => SqlServerHotPath.TryInsertInboxFirstAsync(c, tx, "messaging", inbox, TimeSpan.FromSeconds(10), CancellationToken.None, p),
            (c, tcs) => c.PendingScalarTasks.Enqueue(tcs.Task),
            tcs => tcs.SetResult(1));

        await AssertPendingHoldsPool<int>(
            (c, _, p) => SqlServerHotPath.RescheduleAsync(c, "messaging", Guid.NewGuid(), Guid.NewGuid(), TimeSpan.FromSeconds(5), "err", TimeSpan.FromSeconds(10), CancellationToken.None, p),
            (c, tcs) => c.PendingNonQueryTasks.Enqueue(tcs.Task),
            tcs => tcs.SetResult(1));

        await AssertPendingHoldsPool<DbDataReader>(
            (c, _, p) => SqlServerHotPath.ClaimAsync(c, "messaging", 10, TimeSpan.FromSeconds(30), ["rabbit"], TimeSpan.FromSeconds(10), CancellationToken.None, p),
            (c, tcs) => c.PendingReaderTasks.Enqueue(tcs.Task),
            tcs => tcs.SetResult(new Fakes.EmptyDbDataReader()));

        await AssertPendingHoldsPool<DbDataReader>(
            (c, _, p) => SqlServerHotPath.MarkPublishedBatchAsync(c, "messaging", leaseRefs, TimeSpan.FromSeconds(10), CancellationToken.None, p),
            (c, tcs) => c.PendingReaderTasks.Enqueue(tcs.Task),
            tcs => tcs.SetResult(new Fakes.EmptyDbDataReader()));
    }

    [Fact]
    public async Task PostgreSqlHotPath_PendingExecuteTask_DoesNotReturnPooledArrayUntilTaskCompletes()
    {
        var createdUtc = new DateTime(2026, 12, 7, 12, 0, 0, DateTimeKind.Utc);
        var msg = CreateMessage(1, createdUtc);
        var del = CreateDelivery(msg.Id, 0, scheduledUtc: null, routingKey: "rk");
        var schemaCache = PostgreSqlHotPath.GetSchemaCache("messaging");
        var inbox = new InboxInsertRecord("c1", "rabbit", "m1", "evt", createdUtc);
        var leaseRefs = new[] { new OutboxLeaseRef(Guid.NewGuid(), Guid.NewGuid()) };

        async Task AssertPendingHoldsPool<TResult>(
            Func<PooledLifecycleTestDbConnection, DbTransaction, FixedObjectPool<NpgsqlParameter[]>, Task> invoke,
            Action<PooledLifecycleTestDbConnection, TaskCompletionSource<TResult>> attachTcs,
            Action<TaskCompletionSource<TResult>> completeTcs,
            bool expectFault = false)
        {
            var pool = new FixedObjectPool<NpgsqlParameter[]>(4);
            using var warmupConn = new PooledLifecycleTestDbConnection();
            warmupConn.Open();
            using var warmupTx = warmupConn.BeginTransaction();
            await invoke(warmupConn, warmupTx, pool);

            var seeded = pool.TryRent();
            Assert.NotNull(seeded);
            pool.Return(seeded);

            var tcs = new TaskCompletionSource<TResult>(TaskCreationOptions.RunContinuationsAsynchronously);
            using var conn = new PooledLifecycleTestDbConnection();
            conn.Open();
            using var tx = conn.BeginTransaction();
            attachTcs(conn, tcs);

            var inFlight = invoke(conn, tx, pool);
            Assert.False(inFlight.IsCompleted);
            Assert.Null(pool.TryRent());

            completeTcs(tcs);
            if (expectFault)
            {
                await Assert.ThrowsAsync<InvalidOperationException>(() => inFlight);
            }
            else
            {
                await inFlight;
            }

            var returned = pool.TryRent();
            Assert.Same(seeded, returned);
            Assert.Null(pool.TryRent());
        }

        await AssertPendingHoldsPool<int>(
            (c, tx, p) => PostgreSqlHotPath.EnqueueSingleDeliveryFastAsync(c, tx, "messaging", msg, del, TimeSpan.FromSeconds(10), CancellationToken.None, p),
            (c, tcs) => c.PendingNonQueryTasks.Enqueue(tcs.Task),
            tcs => tcs.SetResult(1));

        await AssertPendingHoldsPool<int>(
            (c, tx, p) => PostgreSqlHotPath.EnqueueSingleDeliveryFastAsync(c, tx, "messaging", msg, del, TimeSpan.FromSeconds(10), CancellationToken.None, p),
            (c, tcs) => c.PendingNonQueryTasks.Enqueue(tcs.Task),
            tcs => tcs.SetException(new InvalidOperationException("Simulated async failure")),
            expectFault: true);

        await AssertPendingHoldsPool<int>(
            (c, tx, p) => PostgreSqlHotPath.EnqueueSingleZeroFastAsync(c, tx, schemaCache, msg, 10, CancellationToken.None, p),
            (c, tcs) => c.PendingNonQueryTasks.Enqueue(tcs.Task),
            tcs => tcs.SetResult(1));

        await AssertPendingHoldsPool<object?>(
            (c, tx, p) => PostgreSqlHotPath.ExistsInboxAsync(c, tx, "messaging", "c1", "rabbit", "m1", TimeSpan.FromSeconds(10), CancellationToken.None, p),
            (c, tcs) => c.PendingScalarTasks.Enqueue(tcs.Task),
            tcs => tcs.SetResult(1));

        await AssertPendingHoldsPool<object?>(
            (c, tx, p) => PostgreSqlHotPath.TryInsertInboxFirstAsync(c, tx, "messaging", inbox, TimeSpan.FromSeconds(10), CancellationToken.None, p),
            (c, tcs) => c.PendingScalarTasks.Enqueue(tcs.Task),
            tcs => tcs.SetResult(1));

        await AssertPendingHoldsPool<int>(
            (c, _, p) => PostgreSqlHotPath.RescheduleAsync(c, "messaging", Guid.NewGuid(), Guid.NewGuid(), TimeSpan.FromSeconds(5), "err", TimeSpan.FromSeconds(10), CancellationToken.None, p),
            (c, tcs) => c.PendingNonQueryTasks.Enqueue(tcs.Task),
            tcs => tcs.SetResult(1));

        await AssertPendingHoldsPool<DbDataReader>(
            (c, _, p) => PostgreSqlHotPath.ClaimAsync(c, "messaging", 10, TimeSpan.FromSeconds(30), ["rabbit"], TimeSpan.FromSeconds(10), CancellationToken.None, p),
            (c, tcs) => c.PendingReaderTasks.Enqueue(tcs.Task),
            tcs => tcs.SetResult(new Fakes.EmptyDbDataReader()));

        await AssertPendingHoldsPool<DbDataReader>(
            (c, _, p) => PostgreSqlHotPath.MarkPublishedBatchAsync(c, "messaging", leaseRefs, TimeSpan.FromSeconds(10), CancellationToken.None, p),
            (c, tcs) => c.PendingReaderTasks.Enqueue(tcs.Task),
            tcs => tcs.SetResult(new Fakes.EmptyDbDataReader()));
    }

    [Fact]
    public async Task DapperOutboxPublisher_EnqueueAsync_PreservesOperationCanceledExceptionInstanceAndToken()
    {
        using var conn = new InspectingDbConnection(useSqlParams: true);
        conn.Open();
        using var tx = conn.BeginTransaction();
        var provider = new SqlServerDapperPersistenceProvider();
        var options = Options.Create(new AsterDapperMessagingOptions { Schema = "messaging", DefaultTransport = "rabbit" });
        var timeProvider = new StaticTimeProvider(DateTimeOffset.UtcNow);

        // 1. Pre-canceled token throws exact OperationCanceledException (not TaskCanceledException) with matching token
        var publisher = new DapperOutboxPublisher(
            provider,
            options,
            new StaticEnvelopeFactory(timeProvider.GetUtcNow()),
            timeProvider,
            NullLogger<DapperOutboxPublisher>.Instance);
        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();

        var preCanceledTask = publisher.EnqueueAsync(conn, tx, "cancelled-payload", null, cts.Token);
        Assert.True(preCanceledTask.IsCanceled);
        Assert.False(preCanceledTask.IsFaulted);
        var preEx = await Assert.ThrowsAsync<OperationCanceledException>(() => preCanceledTask);
        Assert.Equal(cts.Token, preEx.CancellationToken);

        // 2. Custom OperationCanceledException thrown inside factory preserves exact instance, Canceled status, and token
        using var customCts = new CancellationTokenSource();
        await customCts.CancelAsync();
        var customOce = new OperationCanceledException("Factory canceled with inner token", customCts.Token);
        var customFactoryPublisher = new DapperOutboxPublisher(
            provider,
            options,
            new ThrowingEnvelopeFactory(customOce),
            timeProvider,
            NullLogger<DapperOutboxPublisher>.Instance);

        var customTask = customFactoryPublisher.EnqueueAsync(conn, tx, "custom-oce", null, CancellationToken.None);
        Assert.True(customTask.IsCanceled);
        Assert.False(customTask.IsFaulted);
        var caughtCustom = await Assert.ThrowsAsync<OperationCanceledException>(() => customTask);
        Assert.Same(customOce, caughtCustom);
        Assert.Equal(customCts.Token, caughtCustom.CancellationToken);

        // 3. OperationCanceledException with CancellationToken.None preserves Canceled status and exact instance
        var noneTokenOce = new OperationCanceledException("Canceled without token");
        var noneTokenPublisher = new DapperOutboxPublisher(
            provider,
            options,
            new ThrowingEnvelopeFactory(noneTokenOce),
            timeProvider,
            NullLogger<DapperOutboxPublisher>.Instance);

        var noneTask = noneTokenPublisher.EnqueueAsync(conn, tx, "none-oce", null, CancellationToken.None);
        Assert.True(noneTask.IsCanceled);
        Assert.False(noneTask.IsFaulted);
        var caughtNone = await Assert.ThrowsAsync<OperationCanceledException>(() => noneTask);
        Assert.Same(noneTokenOce, caughtNone);
        Assert.Equal(CancellationToken.None, caughtNone.CancellationToken);
    }

    [Fact]
    public async Task PostgreSqlHotPath_EnqueueSingle_UsesUniqueNonRepeatingSavepointNamesAcrossOver64Calls()
    {
        using var conn = new InspectingDbConnection(useSqlParams: false);
        conn.Open();
        using var tx = conn.BeginTransaction();
        var schemaCache = PostgreSqlHotPath.GetSchemaCache("pg_sp_unique_probe");
        var createdUtc = new DateTime(2026, 12, 7, 13, 0, 0, DateTimeKind.Utc);

        var seenSavepoints = new HashSet<string>(100, StringComparer.Ordinal);
        for (var i = 0; i < 100; i++)
        {
            var msg = CreateMessage(i, createdUtc);
            if (i % 3 == 0)
            {
                await PostgreSqlHotPath.EnqueueSingleZeroFastAsync(conn, tx, schemaCache, msg, 15, CancellationToken.None);
            }
            else
            {
                var del = CreateDelivery(msg.Id, i, scheduledUtc: i % 2 == 0 ? createdUtc.AddMinutes(1) : null, routingKey: null);
                await PostgreSqlHotPath.EnqueueSingleDeliveryFastAsync(
                    conn, tx, "pg_sp_unique_probe", msg, del, TimeSpan.FromSeconds(15), CancellationToken.None);
            }

            var sql = conn.RecordedCommands[^1].CommandText;
            var semi = sql.IndexOf(';', StringComparison.Ordinal);
            Assert.True(semi > "SAVEPOINT ".Length);
            var spName = sql["SAVEPOINT ".Length..semi];
            Assert.Matches(@"\Aaster_[0-9a-f]{24}\z", spName);
            Assert.EndsWith($"RELEASE SAVEPOINT {spName};", sql, StringComparison.Ordinal);
            Assert.True(seenSavepoints.Add(spName), $"Savepoint '{spName}' was reused at iteration {i}.");
        }

        Assert.Equal(100, seenSavepoints.Count);
    }

    [Fact]
    public void PostgreSqlHotPath_PooledParameters_AllUseExplicitNpgsqlDbType_WithoutInference()
    {
        NpgsqlParameter[][] sets =
        [
            PostgreSqlHotPath.CreateSingleZeroParams(),
            PostgreSqlHotPath.CreateSingleOneImmediateParams(),
            PostgreSqlHotPath.CreateSingleOneScheduledParams(),
            PostgreSqlHotPath.CreateClaimNativeParams(),
            PostgreSqlHotPath.CreateMarkNativeParams(),
            PostgreSqlHotPath.CreateExistsInboxParams(),
            PostgreSqlHotPath.CreateTryInsertInboxParams(),
            PostgreSqlHotPath.CreateRescheduleNativeParams(),
        ];

        foreach (var set in sets)
        {
            foreach (var param in set)
            {
                Assert.NotEqual(NpgsqlDbType.Unknown, param.NpgsqlDbType);
                param.Value = DBNull.Value;
                Assert.NotEqual(NpgsqlDbType.Unknown, param.NpgsqlDbType);
            }
        }
    }

    private sealed class ThrowingEnvelopeFactory(Exception toThrow) : IMessageEnvelopeFactory
    {
        public MessageEnvelope Create(object message, MessageOptions? options = null) => throw toThrow;
    }

    private sealed class PooledLifecycleTestDbConnection : DbConnection
    {
        private ConnectionState _state = ConnectionState.Closed;
        private string _connectionString = string.Empty;

        public bool ThrowOnDispose { get; set; }
        public int DisposeCallCount { get; private set; }
        public Queue<Task<int>> PendingNonQueryTasks { get; } = new();
        public Queue<Task<object?>> PendingScalarTasks { get; } = new();
        public Queue<Task<DbDataReader>> PendingReaderTasks { get; } = new();

        internal void OnCommandDispose()
        {
            DisposeCallCount++;
            if (ThrowOnDispose)
            {
                throw new InvalidOperationException("Simulated Dispose failure.");
            }
        }

        [AllowNull]
        public override string ConnectionString { get => _connectionString; set => _connectionString = value ?? string.Empty; }
        public override string Database => "PoolTestDb";
        public override string DataSource => "PoolTestSource";
        public override string ServerVersion => "1.0";
        public override ConnectionState State => _state;
        public override void ChangeDatabase(string databaseName) { }
        public override void Close() => _state = ConnectionState.Closed;
        public override void Open() => _state = ConnectionState.Open;
        protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel) => new PooledTestTx(this, isolationLevel);
        protected override DbCommand CreateDbCommand() => new PooledTestCmd(this);

        private sealed class PooledTestTx(PooledLifecycleTestDbConnection conn, IsolationLevel level) : DbTransaction
        {
            public override IsolationLevel IsolationLevel => level;
            protected override DbConnection DbConnection => conn;
            public override void Commit() { }
            public override Task CommitAsync(CancellationToken cancellationToken = default) => Task.CompletedTask;
            public override void Rollback() { }
        }

        private sealed class PooledTestCmd(PooledLifecycleTestDbConnection owner) : DbCommand
        {
            private readonly Fakes.FakeDbParameterCollection _parameters = new();
            private string _commandText = string.Empty;

            [AllowNull]
            public override string CommandText { get => _commandText; set => _commandText = value ?? string.Empty; }
            public override int CommandTimeout { get; set; } = 30;
            public override CommandType CommandType { get; set; } = CommandType.Text;
            public override bool DesignTimeVisible { get; set; }
            public override UpdateRowSource UpdatedRowSource { get; set; }
            protected override DbConnection? DbConnection { get; set; } = owner;
            protected override DbParameterCollection DbParameterCollection => _parameters;
            protected override DbTransaction? DbTransaction { get; set; }
            public override void Cancel() { }
            public override void Prepare() { }
            protected override DbParameter CreateDbParameter() => new Fakes.FakeDbParameter();
            public override int ExecuteNonQuery() => 1;
            public override Task<int> ExecuteNonQueryAsync(CancellationToken cancellationToken) =>
                owner.PendingNonQueryTasks.TryDequeue(out var pending) ? pending : Task.FromResult(1);
            public override object? ExecuteScalar() => 1;
            public override Task<object?> ExecuteScalarAsync(CancellationToken cancellationToken) =>
                owner.PendingScalarTasks.TryDequeue(out var pending) ? pending : Task.FromResult<object?>(1);
            protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior) => new Fakes.EmptyDbDataReader();
            protected override Task<DbDataReader> ExecuteDbDataReaderAsync(CommandBehavior behavior, CancellationToken cancellationToken) =>
                owner.PendingReaderTasks.TryDequeue(out var pending) ? pending : Task.FromResult<DbDataReader>(new Fakes.EmptyDbDataReader());
            protected override void Dispose(bool disposing)
            {
                if (disposing)
                {
                    owner.OnCommandDispose();
                }

                base.Dispose(disposing);
            }
        }
    }
}
