using System.Data;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.Messaging.Persistence.SqlServer.IntegrationTests;

[Collection(SqlServerTestGroup.Name)]
public sealed class CleanupConcurrencyTests(SqlServerContainerFixture fixture)
{
    [Fact]
    public async Task DeletePublishedOlderThan_DoesNotDeleteConcurrentInserts_UnderDefaultReadCommitted()
    {
        // SQL Server default READ COMMITTED (RCSI off): cleanup sweeping concurrently with
        // new OutboxMessage/OutboxDelivery inserts must never observe a newly committed
        // OutboxMessage without seeing its co-committed OutboxDelivery row.
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true, enableRcsi: false);
        await db.EnsureBusinessTablesAsync();

        var services = new ServiceCollection();
        services.AddDbContext<OrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddMessageContract<OrderCreatedEvent>();
        });
        services.AddAsterOutbox<OrdersDbContext>(o => o.DefaultTransport = "mem");

        await using var sp = services.BuildServiceProvider();

        // Seed 5,000 recent pending outbox messages + deliveries so SQL Server has non-trivial
        // cardinality when compiling the cleanup execution plan.
        const int seedBatches = 50;
        const int batchCount = 100;
        for (var b = 0; b < seedBatches; b++)
        {
            await SeedBatchAsync(sp, $"seed-{b}", batchCount);
        }

        var cleanupStore = new SqlServerMessagingCleanupStore(db.ConnectionString, "messaging");
        var totalInserted = seedBatches * batchCount;
        var deletedTotal = 0;

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));

        var writers = Enumerable.Range(0, 4).Select(async writerId =>
        {
            var localInserted = 0;
            var batch = 0;
            while (!cts.IsCancellationRequested)
            {
                await SeedBatchAsync(sp, $"w{writerId}-b{batch++}", 25);
                localInserted += 25;
            }

            return localInserted;
        }).ToArray();

        var sweeper = Task.Run(async () =>
        {
            var sweeps = 0;
            while (!cts.IsCancellationRequested || sweeps < 10)
            {
                var deleted = await cleanupStore.DeletePublishedOlderThan(
                    TimeSpan.FromHours(1),
                    batchSize: 5000,
                    CancellationToken.None);
                Interlocked.Add(ref deletedTotal, deleted);
                sweeps++;
                if (cts.IsCancellationRequested && sweeps >= 10)
                {
                    break;
                }
            }
        });

        var writerCounts = await Task.WhenAll(writers);
        await sweeper;
        totalInserted += writerCounts.Sum();

        var remaining = await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages];");
        Assert.Equal(0, deletedTotal);
        Assert.Equal(totalInserted, remaining);
    }

    [Fact]
    public async Task DeletePublishedOlderThan_RespectsMixedMultiDeliveryAges()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true, enableRcsi: false);
        var cleanupStore = new SqlServerMessagingCleanupStore(db.ConnectionString, "messaging");

        var messageIdOldBoth = Guid.NewGuid();
        var messageIdMixed = Guid.NewGuid();

        // messageIdOldBoth: 2 published deliveries, both 2h old -> MUST be deleted.
        // messageIdMixed: 1 published delivery 2h old + 1 published delivery 5m old -> MUST NOT be deleted.
        await using (var conn = new SqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = """
                DECLARE @now datetime2(7) = SYSUTCDATETIME();
                DECLARE @old datetime2(7) = DATEADD(hour, -2, @now);
                DECLARE @recent datetime2(7) = DATEADD(minute, -5, @now);

                INSERT INTO [messaging].[OutboxMessages] ([Id], [MessageId], [MessageType], [SchemaVersion], [ContentType], [Payload], [Headers], [CreatedAtUtc])
                VALUES
                    (@m1, N'multi-old', N'OrderCreatedEvent', 1, N'application/json', N'{}', N'{}', @old),
                    (@m2, N'multi-mixed', N'OrderCreatedEvent', 1, N'application/json', N'{}', N'{}', @old);

                INSERT INTO [messaging].[OutboxDeliveries] ([Id], [OutboxMessageId], [TransportName], [Destination], [Status], [AttemptCount], [NextAttemptAtUtc], [PublishedAtUtc], [CreatedAtUtc])
                VALUES
                    (NEWID(), @m1, N't1', N'q1', 2, 1, @old, @old, @old),
                    (NEWID(), @m1, N't2', N'q2', 2, 1, @old, @old, @old),
                    (NEWID(), @m2, N't1', N'q1', 2, 1, @old, @old, @old),
                    (NEWID(), @m2, N't2', N'q2', 2, 1, @recent, @recent, @old);
                """;
            cmd.Parameters.Add("@m1", SqlDbType.UniqueIdentifier).Value = messageIdOldBoth;
            cmd.Parameters.Add("@m2", SqlDbType.UniqueIdentifier).Value = messageIdMixed;
            await cmd.ExecuteNonQueryAsync();
        }

        var deleted = await cleanupStore.DeletePublishedOlderThan(TimeSpan.FromHours(1), batchSize: 100);
        Assert.Equal(1, deleted);

        var remaining = await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages];");
        Assert.Equal(1, remaining);
    }

    private static async Task SeedBatchAsync(IServiceProvider rootServices, string prefix, int count)
    {
        await using var scope = rootServices.CreateAsyncScope();
        var ordersDb = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();
        var outbox = scope.ServiceProvider.GetRequiredService<IOutboxBatchPublisher<OrdersDbContext>>();

        var orderId = Guid.NewGuid();
        var events = Enumerable.Range(0, count)
            .Select(i => new OrderCreatedEvent(orderId, $"{prefix}-{i:D4}", 10m))
            .ToArray();

        await outbox.EnqueueBatchAsync(
            ordersDb,
            events,
            e => new OutboxPublishOptions { MessageId = $"conc:{e.OrderNumber}" });

        await ordersDb.SaveChangesAsync();
    }
}
