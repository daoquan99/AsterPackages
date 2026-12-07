using Aster.Messaging.Persistence.EntityFrameworkCore;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Messaging.Persistence.SqlServer.IntegrationTests;

[Collection(SqlServerTestGroup.Name)]
public sealed class OutboxClusteredIndexFragmentationTests(SqlServerContainerFixture fixture)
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

    [AsterMessage("frag.test.ef", 1)]
    private sealed record FragmentationTestEvent(int Sequence);
}
