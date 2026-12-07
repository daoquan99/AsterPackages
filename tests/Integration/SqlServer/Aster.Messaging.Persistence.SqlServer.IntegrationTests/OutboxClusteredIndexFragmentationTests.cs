using Aster.Messaging.Persistence.EntityFrameworkCore;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Xunit.Abstractions;

namespace Aster.Messaging.Persistence.SqlServer.IntegrationTests;

[Collection(SqlServerTestGroup.Name)]
public sealed class OutboxClusteredIndexFragmentationTests(SqlServerContainerFixture fixture, ITestOutputHelper output)
{
    [Fact]
    public async Task Enqueue50kMessages_ClusteredPrimaryKeys_StayBelow10PercentFragmentation()
    {
        await using var db = await fixture.CreateDatabaseAsync();

        var services = new ServiceCollection();
        services.AddDbContext<OrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<Aster.Messaging.Transport.InMemory.InMemoryTransport>("inmemory");
            m.AddMessageContract<FragmentationTestEvent>();
        });
        services.AddAsterOutbox<OrdersDbContext>(o => o.DefaultTransport = "inmemory");
        services.AddAsterSqlServerOutboxStore(db.ConnectionString);

        await using var sp = services.BuildServiceProvider();

        // Sequential single-row SaveChangesAsync calls verify SqlServerOutboxIdGenerator's SQL-Server-monotonic
        // ordering end-to-end through EF Core: grouping 500 single-row saves per transaction avoids 50k WAL flushes
        // and avoids EF Core's multi-row CommandBatchPreparer sorting multiple Guid PKs by .NET Guid order.
        // Note: concurrent writers assigning client-side IDs can still split hot tail pages (~45-61% logical
        // fragmentation vs ~99% table-wide random splits under UUIDv7), whereas sequential generation yields < 1%.
        const int totalMessages = 50_000;
        const int txBatchSize = 500;

        for (var offset = 0; offset < totalMessages; offset += txBatchSize)
        {
            await using var scope = sp.CreateAsyncScope();
            var ctx = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();
            var publisher = scope.ServiceProvider.GetRequiredService<IOutboxPublisher<OrdersDbContext>>();

            await using var tx = await ctx.Database.BeginTransactionAsync();
            for (var i = 0; i < txBatchSize; i++)
            {
                await publisher.EnqueueAsync(ctx, new FragmentationTestEvent(offset + i));
                await ctx.SaveChangesAsync();
                ctx.ChangeTracker.Clear();
            }

            await tx.CommitAsync();
        }

        var msgFrag = await QueryFragmentationAsync(db.ConnectionString, "[messaging].[OutboxMessages]", "PK_OutboxMessages");
        var delFrag = await QueryFragmentationAsync(db.ConnectionString, "[messaging].[OutboxDeliveries]", "PK_OutboxDeliveries");

        Assert.True(msgFrag.PageCount > 50, $"Expected > 50 leaf pages for 50k OutboxMessages, saw {msgFrag.PageCount}.");
        Assert.True(delFrag.PageCount > 50, $"Expected > 50 leaf pages for 50k OutboxDeliveries, saw {delFrag.PageCount}.");

        Assert.True(
            msgFrag.AvgFragmentationPercent < 10.0,
            $"Expected PK_OutboxMessages fragmentation < 10%, observed {msgFrag.AvgFragmentationPercent:F2}% across {msgFrag.PageCount} pages.");
        Assert.True(
            delFrag.AvgFragmentationPercent < 10.0,
            $"Expected PK_OutboxDeliveries fragmentation < 10%, observed {delFrag.AvgFragmentationPercent:F2}% across {delFrag.PageCount} pages.");
    }

    [Fact]
    public async Task Enqueue50kMessages_Concurrent8Writers_LowerLogicalFragmentationThanUuidV7_AtComparablePageDensity()
    {
        var (msgStats, delStats) = await RunConcurrent8WritersAsync(useLegacyUuidV7: false);
        var (legacyMsgStats, legacyDelStats) = await RunConcurrent8WritersAsync(useLegacyUuidV7: true);

        output.WriteLine(
            $"SqlServerOutboxIdGenerator: Msg(frag={msgStats.AvgFragmentationPercent:F2}%, spaceUsed={msgStats.AvgPageSpaceUsedPercent:F2}%, pages={msgStats.PageCount}, allocs={msgStats.LeafAllocationCount}, inserts={msgStats.LeafInsertCount}), " +
            $"Del(frag={delStats.AvgFragmentationPercent:F2}%, spaceUsed={delStats.AvgPageSpaceUsedPercent:F2}%, pages={delStats.PageCount}, allocs={delStats.LeafAllocationCount}, inserts={delStats.LeafInsertCount})");
        output.WriteLine(
            $"LegacyUuidV7: Msg(frag={legacyMsgStats.AvgFragmentationPercent:F2}%, spaceUsed={legacyMsgStats.AvgPageSpaceUsedPercent:F2}%, pages={legacyMsgStats.PageCount}, allocs={legacyMsgStats.LeafAllocationCount}, inserts={legacyMsgStats.LeafInsertCount}), " +
            $"Del(frag={legacyDelStats.AvgFragmentationPercent:F2}%, spaceUsed={legacyDelStats.AvgPageSpaceUsedPercent:F2}%, pages={legacyDelStats.PageCount}, allocs={legacyDelStats.LeafAllocationCount}, inserts={legacyDelStats.LeafInsertCount})");

        Assert.True(msgStats.PageCount > 50, $"Expected > 50 leaf pages for 50k OutboxMessages, saw {msgStats.PageCount}.");
        Assert.True(delStats.PageCount > 50, $"Expected > 50 leaf pages for 50k OutboxDeliveries, saw {delStats.PageCount}.");

        // Concurrent writers contend on the rightmost B-tree tail pages (~55-70% density under heavy host load
        // and ~45-61% logical fragmentation vs ~99% random table-wide splits under UUIDv7).
        Assert.True(
            msgStats.AvgPageSpaceUsedPercent >= 55.0,
            $"Expected PK_OutboxMessages SAMPLED avg_page_space_used_in_percent >= 55%, observed {msgStats.AvgPageSpaceUsedPercent:F2}% (legacy={legacyMsgStats.AvgPageSpaceUsedPercent:F2}%, frag={msgStats.AvgFragmentationPercent:F2}%, pages={msgStats.PageCount} vs legacy {legacyMsgStats.PageCount}).");
        Assert.True(
            delStats.AvgPageSpaceUsedPercent >= 55.0,
            $"Expected PK_OutboxDeliveries SAMPLED avg_page_space_used_in_percent >= 55%, observed {delStats.AvgPageSpaceUsedPercent:F2}% (legacy={legacyDelStats.AvgPageSpaceUsedPercent:F2}%, frag={delStats.AvgFragmentationPercent:F2}%, pages={delStats.PageCount} vs legacy {legacyDelStats.PageCount}).");
        Assert.True(
            msgStats.AvgFragmentationPercent < 75.0 && msgStats.AvgFragmentationPercent + 15.0 <= legacyMsgStats.AvgFragmentationPercent,
            $"Expected PK_OutboxMessages SAMPLED fragmentation < 75% and >= 15 pp below UUIDv7 ({legacyMsgStats.AvgFragmentationPercent:F2}%), observed {msgStats.AvgFragmentationPercent:F2}%.");
        Assert.True(
            delStats.AvgFragmentationPercent < 75.0 && delStats.AvgFragmentationPercent + 15.0 <= legacyDelStats.AvgFragmentationPercent,
            $"Expected PK_OutboxDeliveries SAMPLED fragmentation < 75% and >= 15 pp below UUIDv7 ({legacyDelStats.AvgFragmentationPercent:F2}%), observed {delStats.AvgFragmentationPercent:F2}%.");
        Assert.True(
            msgStats.PageCount <= legacyMsgStats.PageCount * 1.10,
            $"Expected PK_OutboxMessages page count <= 1.10x legacy ({legacyMsgStats.PageCount}), observed {msgStats.PageCount}.");
        Assert.True(
            delStats.PageCount <= legacyDelStats.PageCount * 1.10,
            $"Expected PK_OutboxDeliveries page count <= 1.10x legacy ({legacyDelStats.PageCount}), observed {delStats.PageCount}.");
    }

    private async Task<(IndexPhysicalAndOpStats Messages, IndexPhysicalAndOpStats Deliveries)> RunConcurrent8WritersAsync(bool useLegacyUuidV7)
    {
        await using var db = await fixture.CreateDatabaseAsync();

        var services = new ServiceCollection();
        services.AddDbContext<OrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<Aster.Messaging.Transport.InMemory.InMemoryTransport>("inmemory");
            m.AddMessageContract<FragmentationTestEvent>();
        });
        services.AddAsterOutbox<OrdersDbContext>(o =>
        {
            o.DefaultTransport = "inmemory";
            if (useLegacyUuidV7)
            {
                o.IdGeneratorOverride = UuidV7EfOutboxIdGenerator.Instance;
            }
        });
        services.AddAsterSqlServerOutboxStore(db.ConnectionString);

        await using var sp = services.BuildServiceProvider();

        const int writerCount = 8;
        const int txBatchesPerWriter = 25;
        const int txBatchSize = 250;

        var startGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var writers = new Task[writerCount];
        for (var w = 0; w < writerCount; w++)
        {
            var writerId = w;
            writers[w] = Task.Run(async () =>
            {
                await startGate.Task.ConfigureAwait(false);
                var baseSeq = writerId * txBatchesPerWriter * txBatchSize;
                for (var b = 0; b < txBatchesPerWriter; b++)
                {
                    await using var scope = sp.CreateAsyncScope();
                    var ctx = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();
                    var publisher = scope.ServiceProvider.GetRequiredService<IOutboxPublisher<OrdersDbContext>>();

                    await using var tx = await ctx.Database.BeginTransactionAsync();
                    for (var i = 0; i < txBatchSize; i++)
                    {
                        await publisher.EnqueueAsync(ctx, new FragmentationTestEvent(baseSeq + (b * txBatchSize) + i));
                        await ctx.SaveChangesAsync();
                        ctx.ChangeTracker.Clear();
                    }

                    await tx.CommitAsync();
                }
            });
        }

        startGate.SetResult();
        await Task.WhenAll(writers);

        var msgStats = await QuerySampledAndOperationalStatsAsync(db.ConnectionString, "[messaging].[OutboxMessages]", "PK_OutboxMessages");
        var delStats = await QuerySampledAndOperationalStatsAsync(db.ConnectionString, "[messaging].[OutboxDeliveries]", "PK_OutboxDeliveries");
        return (msgStats, delStats);
    }

    private static async Task<(double AvgFragmentationPercent, long PageCount)> QueryFragmentationAsync(
        string connectionString,
        string objectName,
        string indexName)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT
                CAST(ips.avg_fragmentation_in_percent AS float) AS AvgFrag,
                CAST(ips.page_count AS bigint) AS PageCnt
            FROM sys.indexes AS i
            CROSS APPLY sys.dm_db_index_physical_stats(DB_ID(), i.object_id, i.index_id, NULL, 'LIMITED') AS ips
            WHERE i.object_id = OBJECT_ID(@obj)
              AND i.name = @idx
              AND ips.index_level = 0;
            """;
        cmd.Parameters.AddWithValue("@obj", objectName);
        cmd.Parameters.AddWithValue("@idx", indexName);

        await using var reader = await cmd.ExecuteReaderAsync();
        Assert.True(await reader.ReadAsync(), $"Expected DMV physical stats row for {objectName}.{indexName}.");
        return (reader.GetDouble(0), reader.GetInt64(1));
    }

    private sealed record IndexPhysicalAndOpStats(
        double AvgFragmentationPercent,
        double AvgPageSpaceUsedPercent,
        long PageCount,
        long LeafAllocationCount,
        long LeafInsertCount);

    private static async Task<IndexPhysicalAndOpStats>
        QuerySampledAndOperationalStatsAsync(
            string connectionString,
            string objectName,
            string indexName)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT
                CAST(ips.avg_fragmentation_in_percent AS float) AS AvgFrag,
                CAST(ips.avg_page_space_used_in_percent AS float) AS AvgSpaceUsed,
                CAST(ips.page_count AS bigint) AS PageCnt,
                CAST(ISNULL(ios.leaf_allocation_count, 0) AS bigint) AS LeafAllocations,
                CAST(ISNULL(ios.leaf_insert_count, 0) AS bigint) AS LeafInserts
            FROM sys.indexes AS i
            CROSS APPLY sys.dm_db_index_physical_stats(DB_ID(), i.object_id, i.index_id, NULL, 'SAMPLED') AS ips
            OUTER APPLY sys.dm_db_index_operational_stats(DB_ID(), i.object_id, i.index_id, NULL) AS ios
            WHERE i.object_id = OBJECT_ID(@obj)
              AND i.name = @idx
              AND ips.index_level = 0;
            """;
        cmd.Parameters.AddWithValue("@obj", objectName);
        cmd.Parameters.AddWithValue("@idx", indexName);

        await using var reader = await cmd.ExecuteReaderAsync();
        Assert.True(await reader.ReadAsync(), $"Expected DMV SAMPLED physical/operational stats row for {objectName}.{indexName}.");
        return new IndexPhysicalAndOpStats(
            reader.GetDouble(0),
            reader.GetDouble(1),
            reader.GetInt64(2),
            reader.GetInt64(3),
            reader.GetInt64(4));
    }

    [AsterMessage("frag.test.ef", 1)]
    private sealed record FragmentationTestEvent(int Sequence);
}
