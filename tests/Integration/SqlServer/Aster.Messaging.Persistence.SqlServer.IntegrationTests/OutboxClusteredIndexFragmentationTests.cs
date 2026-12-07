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

        // Single-message SaveChanges per transaction mirrors real transactional outbox producers
        // (avoids EF Core's multi-row CommandBatchPreparer sorting Guid PKs by .NET Guid order).
        const int workerCount = 8;
        const int perWorker = 6_250; // 8 * 6,250 = 50,000 messages + 50,000 deliveries

        var workers = Enumerable.Range(0, workerCount).Select(w => Task.Run(async () =>
        {
            var baseSeq = w * perWorker;
            for (var i = 0; i < perWorker; i++)
            {
                await using var scope = sp.CreateAsyncScope();
                var ctx = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();
                var publisher = scope.ServiceProvider.GetRequiredService<IOutboxPublisher<OrdersDbContext>>();
                await publisher.EnqueueAsync(ctx, new FragmentationTestEvent(baseSeq + i));
                await ctx.SaveChangesAsync();
            }
        }));

        await Task.WhenAll(workers);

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
