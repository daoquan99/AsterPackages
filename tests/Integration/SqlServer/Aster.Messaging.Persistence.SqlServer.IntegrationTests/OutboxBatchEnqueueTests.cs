using System.Collections.Concurrent;
using System.Globalization;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using Aster.Messaging.Transport.InMemory;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Aster.Messaging.Persistence.SqlServer.IntegrationTests;

[Collection(SqlServerTestGroup.Name)]
public sealed class OutboxBatchEnqueueTests(SqlServerContainerFixture fixture)
{
    [Fact]
    public async Task OutboxBatch_BusinessAndOutbox_CommitTogether()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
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
        await using var scope = sp.CreateAsyncScope();
        var ordersDb = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();
        var outbox = scope.ServiceProvider.GetRequiredService<IOutboxBatchPublisher<OrdersDbContext>>();

        const int count = 25;
        var orderId = Guid.NewGuid();
        ordersDb.Orders.Add(new OrderRecord { Id = orderId, OrderNumber = "ORD-BATCH-1", Amount = 250m });

        var events = Enumerable.Range(0, count)
            .Select(i => new OrderCreatedEvent(orderId, $"ORD-BATCH-1-{i:D2}", 10m + i))
            .ToArray();

        await outbox.EnqueueBatchAsync(
            ordersDb,
            events,
            e => new OutboxPublishOptions { MessageId = $"sql-batch-commit:{e.OrderNumber}" });

        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [orders].[OrderRecords];"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages];"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxDeliveries];"));

        await ordersDb.SaveChangesAsync();

        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [orders].[OrderRecords];"));
        Assert.Equal(count, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages];"));
        Assert.Equal(count, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxDeliveries];"));
    }

    [Fact]
    public async Task OutboxBatch_BusinessAndOutbox_RollbackTogether()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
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
        await using var scope = sp.CreateAsyncScope();
        var ordersDb = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();
        var outbox = scope.ServiceProvider.GetRequiredService<IOutboxBatchPublisher<OrdersDbContext>>();

        await using var tx = await ordersDb.Database.BeginTransactionAsync();
        var orderId = Guid.NewGuid();
        ordersDb.Orders.Add(new OrderRecord { Id = orderId, OrderNumber = "ORD-BATCH-RB", Amount = 55m });

        var events = Enumerable.Range(0, 20)
            .Select(i => new OrderCreatedEvent(orderId, $"ORD-RB-{i:D2}", 5m))
            .ToArray();
        await outbox.EnqueueBatchAsync(ordersDb, events);

        await ordersDb.SaveChangesAsync();
        await tx.RollbackAsync();

        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [orders].[OrderRecords];"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages];"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxDeliveries];"));
    }

    [Fact]
    public async Task OutboxBatch_ValidationFailureOnOneItem_WritesZeroOutboxRows()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        var services = new ServiceCollection();
        services.AddDbContext<OrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddMessageContract<OrderCreatedEvent>();
        });
        services.AddAsterOutbox<OrdersDbContext>(o => o.DefaultTransport = "mem");

        await using var sp = services.BuildServiceProvider();
        await using var scope = sp.CreateAsyncScope();
        var ordersDb = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();
        var outbox = scope.ServiceProvider.GetRequiredService<IOutboxBatchPublisher<OrdersDbContext>>();

        var events = Enumerable.Range(0, 5)
            .Select(i => new OrderCreatedEvent(Guid.NewGuid(), $"ORD-ERR-{i}", 1m))
            .ToArray();

        await Assert.ThrowsAsync<ArgumentException>(() =>
            outbox.EnqueueBatchAsync(
                ordersDb,
                events,
                e => e.OrderNumber == "ORD-ERR-3" ? new OutboxPublishOptions { SendTo = "INVALID ENDPOINT!" } : null));

        await ordersDb.SaveChangesAsync();

        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages];"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxDeliveries];"));
    }

    // Note: SQL Server OutboxDeliveries intra-batch claim tie-breaking (Sequence IDENTITY column) is implemented in p11-stability.
    [Fact]
    public async Task OutboxBatch_StagesNonDecreasingCreatedAt_AndDispatcherDrainsAll()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        const int count = 50;
        var consumed = new ConcurrentQueue<string>();
        var allConsumed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<OrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
                services.AddSingleton(new DrainTracker(count, consumed, allConsumed));
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddMessageContract<OrderCreatedEvent>();
                    m.AddConsumer<BatchDrainConsumer>();
                    m.ConfigureEndpoint<BatchDrainConsumer>(e => e.Name = "sql-batch-drain");
                });
                services.AddAsterOutbox<OrdersDbContext>(o => o.DefaultTransport = "mem");
                services.AddAsterSqlServerOutboxStore(db.ConnectionString);
                services.AddAsterOutboxDispatcher(o =>
                {
                    o.PollInterval = TimeSpan.FromMilliseconds(25);
                    o.BatchSize = 20;
                });
            })
            .Build();

        // Seed via EnqueueBatchAsync before starting dispatcher to assert CreatedAt order cleanly.
        await using (var scope = host.Services.CreateAsyncScope())
        {
            var ordersDb = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();
            var outbox = scope.ServiceProvider.GetRequiredService<IOutboxBatchPublisher<OrdersDbContext>>();

            var events = Enumerable.Range(0, count)
                .Select(i => new OrderCreatedEvent(Guid.NewGuid(), i.ToString("D4", CultureInfo.InvariantCulture), 10m + i))
                .ToArray();

            await outbox.EnqueueBatchAsync(
                ordersDb,
                events,
                e => new OutboxPublishOptions { MessageId = $"sql-drain:{e.OrderNumber}" });

            await ordersDb.SaveChangesAsync();

            var storedMsgs = await ordersDb.Set<OutboxMessage>()
                .OrderBy(m => m.MessageId)
                .ToListAsync();
            Assert.Equal(count, storedMsgs.Count);
            for (var i = 1; i < storedMsgs.Count; i++)
            {
                Assert.True(storedMsgs[i].CreatedAtUtc >= storedMsgs[i - 1].CreatedAtUtc);
            }
        }

        await host.StartAsync();
        try
        {
            await allConsumed.Task.WaitAsync(TimeSpan.FromSeconds(30));

            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(15);
            while (DateTime.UtcNow < deadline)
            {
                var published = await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] WHERE Status = 2;");
                if (published == count)
                {
                    break;
                }

                await Task.Delay(25);
            }

            Assert.Equal(count, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] WHERE Status = 2;"));
            Assert.Equal(count, consumed.Distinct().Count());
        }
        finally
        {
            await host.StopAsync();
        }
    }

    private sealed class DrainTracker(int expected, ConcurrentQueue<string> consumed, TaskCompletionSource allDone)
    {
        private int _count;

        public void Record(string orderNumber)
        {
            consumed.Enqueue(orderNumber);
            if (Interlocked.Increment(ref _count) >= expected)
            {
                allDone.TrySetResult();
            }
        }
    }

    private sealed class BatchDrainConsumer(DrainTracker tracker) : IConsumer<OrderCreatedEvent>
    {
        public Task Consume(ConsumeContext<OrderCreatedEvent> context)
        {
            tracker.Record(context.Message.OrderNumber);
            return Task.CompletedTask;
        }
    }
}
