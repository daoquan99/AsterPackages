using Aster.Messaging.Persistence.Dapper;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Messaging.Persistence.Dapper.SqlServer.IntegrationTests;

[Collection(DapperSqlServerTestGroup.Name)]
public sealed class DapperOutboxClusteredIndexFragmentationTests(DapperSqlServerContainerFixture fixture)
{
    [Fact]
    public async Task Enqueue50kMessages_ClusteredPrimaryKeys_StayBelow10PercentFragmentation()
    {
        // Multi-row SQL path (< BulkInsertThreshold): 2000 x 25 = 50,000 messages + 50,000 deliveries.
        await using var dbMulti = await fixture.CreateDatabaseAsync();
        await SeedBatchesAsync(dbMulti.ConnectionString, batchCount: 2000, batchSize: 25);
        var multiMsg = await QueryFragmentationAsync(dbMulti.ConnectionString, "[messaging].[OutboxMessages]", "PK_OutboxMessages");
        var multiDel = await QueryFragmentationAsync(dbMulti.ConnectionString, "[messaging].[OutboxDeliveries]", "PK_OutboxDeliveries");

        Assert.True(multiMsg.PageCount > 50);
        Assert.True(multiDel.PageCount > 50);
        Assert.True(
            multiMsg.AvgFragmentationPercent < 10.0,
            $"Expected Dapper multi-row PK_OutboxMessages fragmentation < 10%, observed {multiMsg.AvgFragmentationPercent:F2}% across {multiMsg.PageCount} pages.");
        Assert.True(
            multiDel.AvgFragmentationPercent < 10.0,
            $"Expected Dapper multi-row PK_OutboxDeliveries fragmentation < 10%, observed {multiDel.AvgFragmentationPercent:F2}% across {multiDel.PageCount} pages.");

        // Bulk path (>= BulkInsertThreshold): 50 x 1000 = 50,000 messages + 50,000 deliveries.
        await using var dbBulk = await fixture.CreateDatabaseAsync();
        await SeedBatchesAsync(dbBulk.ConnectionString, batchCount: 50, batchSize: 1000);
        var bulkMsg = await QueryFragmentationAsync(dbBulk.ConnectionString, "[messaging].[OutboxMessages]", "PK_OutboxMessages");
        var bulkDel = await QueryFragmentationAsync(dbBulk.ConnectionString, "[messaging].[OutboxDeliveries]", "PK_OutboxDeliveries");

        Assert.True(bulkMsg.PageCount > 50);
        Assert.True(bulkDel.PageCount > 50);
        Assert.True(
            bulkMsg.AvgFragmentationPercent < 10.0,
            $"Expected Dapper bulk PK_OutboxMessages fragmentation < 10%, observed {bulkMsg.AvgFragmentationPercent:F2}% across {bulkMsg.PageCount} pages.");
        Assert.True(
            bulkDel.AvgFragmentationPercent < 10.0,
            $"Expected Dapper bulk PK_OutboxDeliveries fragmentation < 10%, observed {bulkDel.AvgFragmentationPercent:F2}% across {bulkDel.PageCount} pages.");
    }

    private static async Task SeedBatchesAsync(string connectionString, int batchCount, int batchSize)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<Aster.Messaging.Transport.InMemory.InMemoryTransport>("inmemory");
            m.AddMessageContract<DapperFragEvent>();
        });
        services.AddAsterDapperSqlServer(connectionString, o =>
        {
            o.DefaultTransport = "inmemory";
        });

        await using var sp = services.BuildServiceProvider();
        var batchPublisher = sp.GetRequiredService<IDapperOutboxBatchPublisher>();

        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync();
        for (var b = 0; b < batchCount; b++)
        {
            var batch = new DapperFragEvent[batchSize];
            for (var i = 0; i < batchSize; i++)
            {
                batch[i] = new DapperFragEvent((b * batchSize) + i);
            }

            await using var tx = await conn.BeginTransactionAsync();
            await batchPublisher.EnqueueBatchAsync(conn, tx, batch);
            await tx.CommitAsync();
        }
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

    [AsterMessage("frag.test.dapper", 1)]
    private sealed record DapperFragEvent(int Sequence);
}
