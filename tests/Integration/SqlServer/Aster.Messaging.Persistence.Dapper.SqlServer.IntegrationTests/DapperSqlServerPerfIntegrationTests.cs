using System.Diagnostics;
using System.Globalization;
using Aster.Messaging;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Data.SqlClient;
using Microsoft.Extensions.DependencyInjection;
using Xunit.Abstractions;

namespace Aster.Messaging.Persistence.Dapper.SqlServer.IntegrationTests;

[Collection(DapperSqlServerTestGroup.Name)]
public sealed class DapperSqlServerPerfIntegrationTests(
    DapperSqlServerContainerFixture fixture,
    ITestOutputHelper output)
{
    [AsterMessage("dapper.sql.perf-event", 1)]
    public sealed record PerfOrderEvent(Guid OrderId, string OrderNumber, decimal Amount);

    [Fact]
    public async Task EnqueueSingle_200Calls_ReusesSingleQueryPlanInSqlServerPlanCache()
    {
        var uniqueSchema = $"p_{Guid.NewGuid():N}"[..16];
        await using var db = await fixture.CreateDatabaseAsync(initializeDapperSchema: true, schema: uniqueSchema);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddMessageContract<PerfOrderEvent>();
        });
        services.AddAsterDapperSqlServer(db.ConnectionString, o =>
        {
            o.Schema = uniqueSchema;
            o.DefaultTransport = "mem";
        });
        await using var sp = services.BuildServiceProvider();

        var publisher = sp.GetRequiredService<IDapperOutboxPublisher>();

        const int totalCalls = 200;
        await using (var conn = new SqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            for (var i = 0; i < totalCalls; i++)
            {
                await using var tx = await conn.BeginTransactionAsync();
                await publisher.EnqueueAsync(
                    conn,
                    tx,
                    new PerfOrderEvent(Guid.NewGuid(), $"PLAN-{i:D4}", 10m + i),
                    new DapperOutboxPublishOptions { MessageId = $"plan-msg-{i:D4}" });
                await tx.CommitAsync();
            }
        }

        await using var inspectConn = new SqlConnection(db.ConnectionString);
        await inspectConn.OpenAsync();
        await using var cmd = inspectConn.CreateCommand();
        cmd.CommandText = """
            SELECT COUNT(DISTINCT qs.plan_handle) AS DistinctPlans,
                   COUNT(*) AS StatsRows
            FROM sys.dm_exec_query_stats qs
            CROSS APPLY sys.dm_exec_sql_text(qs.sql_handle) st
            WHERE st.text LIKE @schemaFilter ESCAPE N'\'
              AND st.text LIKE N'%OutboxDeliveries%'
              AND st.text NOT LIKE N'%sys.dm_exec_query_stats%'
              AND st.text NOT LIKE N'%CREATE TABLE%';
            """;
        cmd.Parameters.Add("@schemaFilter", System.Data.SqlDbType.NVarChar, 128).Value = $"%\\[{uniqueSchema}\\].\\[OutboxMessages\\]%";

        await using var reader = await cmd.ExecuteReaderAsync();
        Assert.True(await reader.ReadAsync());
        var distinctPlans = reader.GetInt32(0);
        var statsRows = reader.GetInt32(1);

        output.WriteLine($"N={totalCalls} single enqueues ({uniqueSchema}): DistinctPlans={distinctPlans}, StatsRows={statsRows}");
        Assert.InRange(distinctPlans, 1, 3);
    }

    [Fact]
    public async Task EnqueueBatchAsync_RoundTrips_MultiRowAndBulk_For16_31_64_150()
    {
        await using var db = await fixture.CreateDatabaseAsync(initializeDapperSchema: true);

        int[] sizes = [16, 31, 64, 150];
        var multiRowRoundTrips = new Dictionary<int, long>();
        var bulkRoundTrips = new Dictionary<int, long>();

        foreach (var useBulk in new[] { false, true })
        {
            var services = new ServiceCollection();
            services.AddLogging();
            services.AddAsterMessaging(m =>
            {
                m.AddTransport<InMemoryTransport>("mem");
                m.AddMessageContract<PerfOrderEvent>();
            });
            services.AddAsterDapperSqlServer(db.ConnectionString, o =>
            {
                o.DefaultTransport = "mem";
                o.BulkInsertThreshold = useBulk ? 1 : 10_000;
            });
            await using var sp = services.BuildServiceProvider();
            var batchPublisher = sp.GetRequiredService<IDapperOutboxBatchPublisher>();

            // Warm up plan compilation / bulk metadata once on a fresh connection.
            await using (var warmConn = new SqlConnection(db.ConnectionString))
            {
                await warmConn.OpenAsync();
                await using var warmTx = await warmConn.BeginTransactionAsync();
                var warmBatch = CreateEvents(8, useBulk ? "warm-b" : "warm-m");
                await batchPublisher.EnqueueBatchAsync(warmConn, warmTx, warmBatch, e => new DapperOutboxPublishOptions { MessageId = e.OrderNumber });
                await warmTx.CommitAsync();
            }

            foreach (var size in sizes)
            {
                var modeLabel = useBulk ? "bulk" : "multirow";
                var batch = CreateEvents(size, $"{modeLabel}-{size}");

                await using var conn = new SqlConnection(db.ConnectionString);
                await conn.OpenAsync();
                await using var tx = await conn.BeginTransactionAsync();

                conn.ResetStatistics();
                conn.StatisticsEnabled = true;
                var sw = Stopwatch.StartNew();
                await batchPublisher.EnqueueBatchAsync(conn, tx, batch, e => new DapperOutboxPublishOptions { MessageId = e.OrderNumber });
                sw.Stop();
                var stats = conn.RetrieveStatistics();
                conn.StatisticsEnabled = false;

                var roundTrips = Convert.ToInt64(stats["ServerRoundtrips"], CultureInfo.InvariantCulture);
                await tx.CommitAsync();

                output.WriteLine($"mode={modeLabel}, size={size}, ServerRoundtrips={roundTrips}, elapsedMs={sw.Elapsed.TotalMilliseconds:F2}");

                if (useBulk)
                {
                    bulkRoundTrips[size] = roundTrips;
                }
                else
                {
                    multiRowRoundTrips[size] = roundTrips;
                }
            }
        }

        Assert.True(multiRowRoundTrips[16] <= 2, $"Expected multi-row batch of 16 to take <= 2 round trips, got {multiRowRoundTrips[16]}.");
        Assert.Equal(2, multiRowRoundTrips[31]);
        Assert.Equal(2, multiRowRoundTrips[64]);
        Assert.Equal(2, multiRowRoundTrips[150]);
        Assert.All(bulkRoundTrips.Values, rt => Assert.True(rt >= 2, $"Expected bulk copy round trips >= 2, got {rt}."));
    }

    private static PerfOrderEvent[] CreateEvents(int count, string prefix) =>
        Enumerable.Range(0, count)
            .Select(i => new PerfOrderEvent(Guid.NewGuid(), $"{prefix}-{i:D4}", 10m + i))
            .ToArray();
}
