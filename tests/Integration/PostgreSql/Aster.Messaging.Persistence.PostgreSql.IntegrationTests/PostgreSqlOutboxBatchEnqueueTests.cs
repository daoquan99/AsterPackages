using System.Collections.Concurrent;
using System.Globalization;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.PostgreSql;
using Aster.Messaging.Transport.InMemory;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Aster.Messaging.Persistence.PostgreSql.IntegrationTests;

[Collection(PostgreSqlTestGroup.Name)]
public sealed class PostgreSqlOutboxBatchEnqueueTests(PostgreSqlContainerFixture fixture)
{
    [Fact]
    public async Task OutboxBatch_BusinessAndOutbox_CommitTogether()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        var services = new ServiceCollection();
        services.AddDbContext<PgOrdersDbContext>(o => o.UseNpgsql(db.ConnectionString));
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddMessageContract<PostgreSqlIntegrationTests.PgOrderCreatedEvent>();
        });
        services.AddAsterOutbox<PgOrdersDbContext>(o => o.DefaultTransport = "mem");

        await using var sp = services.BuildServiceProvider();
        await using var scope = sp.CreateAsyncScope();
        var ordersDb = scope.ServiceProvider.GetRequiredService<PgOrdersDbContext>();
        var outbox = scope.ServiceProvider.GetRequiredService<IOutboxBatchPublisher<PgOrdersDbContext>>();

        const int count = 25;
        var orderId = Guid.NewGuid();
        ordersDb.Orders.Add(new PgOrderRecord { Id = orderId, OrderNumber = "PG-BATCH-1", Amount = 250m, CreatedAtUtc = DateTime.UtcNow });

        var events = Enumerable.Range(0, count)
            .Select(i => new PostgreSqlIntegrationTests.PgOrderCreatedEvent(orderId, $"PG-BATCH-1-{i:D2}", 10m + i))
            .ToArray();

        await outbox.EnqueueBatchAsync(
            ordersDb,
            events,
            e => new OutboxPublishOptions { MessageId = $"pg-batch-commit:{e.OrderNumber}" });

        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"orders\".\"OrderRecords\";"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxMessages\";"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxDeliveries\";"));

        await ordersDb.SaveChangesAsync();

        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"orders\".\"OrderRecords\";"));
        Assert.Equal(count, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxMessages\";"));
        Assert.Equal(count, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxDeliveries\";"));
    }

    [Fact]
    public async Task OutboxBatch_BusinessAndOutbox_RollbackTogether()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        var services = new ServiceCollection();
        services.AddDbContext<PgOrdersDbContext>(o => o.UseNpgsql(db.ConnectionString));
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddMessageContract<PostgreSqlIntegrationTests.PgOrderCreatedEvent>();
        });
        services.AddAsterOutbox<PgOrdersDbContext>(o => o.DefaultTransport = "mem");

        await using var sp = services.BuildServiceProvider();
        await using var scope = sp.CreateAsyncScope();
        var ordersDb = scope.ServiceProvider.GetRequiredService<PgOrdersDbContext>();
        var outbox = scope.ServiceProvider.GetRequiredService<IOutboxBatchPublisher<PgOrdersDbContext>>();

        await using var tx = await ordersDb.Database.BeginTransactionAsync();
        var orderId = Guid.NewGuid();
        ordersDb.Orders.Add(new PgOrderRecord { Id = orderId, OrderNumber = "PG-BATCH-RB", Amount = 55m, CreatedAtUtc = DateTime.UtcNow });

        var events = Enumerable.Range(0, 20)
            .Select(i => new PostgreSqlIntegrationTests.PgOrderCreatedEvent(orderId, $"PG-RB-{i:D2}", 5m))
            .ToArray();
        await outbox.EnqueueBatchAsync(ordersDb, events);

        await ordersDb.SaveChangesAsync();
        await tx.RollbackAsync();

        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"orders\".\"OrderRecords\";"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxMessages\";"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxDeliveries\";"));
    }

    [Fact]
    public async Task OutboxBatch_ValidationFailureOnOneItem_WritesZeroOutboxRows()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        var services = new ServiceCollection();
        services.AddDbContext<PgOrdersDbContext>(o => o.UseNpgsql(db.ConnectionString));
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddMessageContract<PostgreSqlIntegrationTests.PgOrderCreatedEvent>();
        });
        services.AddAsterOutbox<PgOrdersDbContext>(o => o.DefaultTransport = "mem");

        await using var sp = services.BuildServiceProvider();
        await using var scope = sp.CreateAsyncScope();
        var ordersDb = scope.ServiceProvider.GetRequiredService<PgOrdersDbContext>();
        var outbox = scope.ServiceProvider.GetRequiredService<IOutboxBatchPublisher<PgOrdersDbContext>>();

        var events = Enumerable.Range(0, 5)
            .Select(i => new PostgreSqlIntegrationTests.PgOrderCreatedEvent(Guid.NewGuid(), $"PG-ERR-{i}", 1m))
            .ToArray();

        await Assert.ThrowsAsync<ArgumentException>(() =>
            outbox.EnqueueBatchAsync(
                ordersDb,
                events,
                e => e.OrderNumber == "PG-ERR-2" ? new OutboxPublishOptions { SendTo = "INVALID ENDPOINT!" } : null));

        await ordersDb.SaveChangesAsync();

        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxMessages\";"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxDeliveries\";"));
    }

    [Fact]
    public async Task OutboxBatch_PreservesSequenceAndCreatedAtOrder_AndDispatcherDrainsAll()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        const int count = 50;
        var consumed = new ConcurrentQueue<string>();
        var allConsumed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        // First verify Claim order (0..49) via IOutboxStore, then release and drain via OutboxDispatcher.
        var services = new ServiceCollection();
        services.AddDbContext<PgOrdersDbContext>(o => o.UseNpgsql(db.ConnectionString));
        services.AddSingleton(new DrainTracker(count, consumed, allConsumed));
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddMessageContract<PostgreSqlIntegrationTests.PgOrderCreatedEvent>();
            m.AddConsumer<PgBatchDrainConsumer>();
            m.ConfigureEndpoint<PgBatchDrainConsumer>(e => e.Name = "pg-batch-drain");
        });
        services.AddAsterOutbox<PgOrdersDbContext>(o => o.DefaultTransport = "mem");
        services.AddAsterPostgreSqlOutboxStore(db.ConnectionString);
        services.AddAsterOutboxDispatcher(o =>
        {
            o.PollInterval = TimeSpan.FromMilliseconds(25);
            o.BatchSize = 20;
        });

        await using var sp = services.BuildServiceProvider();
        await using (var scope = sp.CreateAsyncScope())
        {
            var ordersDb = scope.ServiceProvider.GetRequiredService<PgOrdersDbContext>();
            var outbox = scope.ServiceProvider.GetRequiredService<IOutboxBatchPublisher<PgOrdersDbContext>>();

            var events = Enumerable.Range(0, count)
                .Select(i => new PostgreSqlIntegrationTests.PgOrderCreatedEvent(Guid.NewGuid(), i.ToString("D4", CultureInfo.InvariantCulture), 10m + i))
                .ToArray();

            await outbox.EnqueueBatchAsync(
                ordersDb,
                events,
                e => new OutboxPublishOptions { MessageId = $"pg-drain:{e.OrderNumber}" });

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

        // Verify Claim preserves 0..N-1 order even when transaction now() ties across all rows.
        var store = sp.GetRequiredService<IOutboxStore>();
        var claimed = await store.Claim(count, TimeSpan.FromMinutes(1), ["mem"]);
        Assert.Equal(count, claimed.Count);
        for (var i = 0; i < count; i++)
        {
            Assert.Equal($"pg-drain:{i:D4}", claimed[i].Envelope.MessageId);
            Assert.True(await store.ReleaseLease(claimed[i].DeliveryId, claimed[i].LeaseToken));
        }

        foreach (var hosted in sp.GetServices<IHostedService>())
        {
            await hosted.StartAsync(CancellationToken.None);
        }

        try
        {
            await allConsumed.Task.WaitAsync(TimeSpan.FromSeconds(30));

            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(15);
            while (DateTime.UtcNow < deadline)
            {
                var published = await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxDeliveries\" WHERE \"Status\" = 2;");
                if (published == count)
                {
                    break;
                }

                await Task.Delay(25);
            }

            Assert.Equal(count, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxDeliveries\" WHERE \"Status\" = 2;"));
            Assert.Equal(count, consumed.Distinct().Count());
        }
        finally
        {
            foreach (var hosted in sp.GetServices<IHostedService>().Reverse())
            {
                await hosted.StopAsync(CancellationToken.None);
            }
        }
    }

    [Fact]
    public async Task OutboxBatch_PartialClaim_PreservesOrderAcrossSequentialClaims()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        var services = new ServiceCollection();
        services.AddDbContext<PgOrdersDbContext>(o => o.UseNpgsql(db.ConnectionString));
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddMessageContract<PostgreSqlIntegrationTests.PgOrderCreatedEvent>();
        });
        services.AddAsterOutbox<PgOrdersDbContext>(o => o.DefaultTransport = "mem");
        services.AddAsterPostgreSqlOutboxStore(db.ConnectionString);

        await using var sp = services.BuildServiceProvider();
        const int totalCount = 50;
        const int claimSize = 10;

        await using (var scope = sp.CreateAsyncScope())
        {
            var ordersDb = scope.ServiceProvider.GetRequiredService<PgOrdersDbContext>();
            var outbox = scope.ServiceProvider.GetRequiredService<IOutboxBatchPublisher<PgOrdersDbContext>>();

            var events = Enumerable.Range(0, totalCount)
                .Select(i => new PostgreSqlIntegrationTests.PgOrderCreatedEvent(
                    Guid.NewGuid(),
                    i.ToString("D4", CultureInfo.InvariantCulture),
                    10m + i))
                .ToArray();

            await outbox.EnqueueBatchAsync(
                ordersDb,
                events,
                e => new OutboxPublishOptions { MessageId = $"pg-partial:{e.OrderNumber}" });

            await ordersDb.SaveChangesAsync();
        }

        var store = sp.GetRequiredService<IOutboxStore>();
        var claimedIds = new List<string>(totalCount);
        for (var round = 0; round < totalCount / claimSize; round++)
        {
            var batch = await store.Claim(claimSize, TimeSpan.FromMinutes(5), ["mem"]);
            Assert.Equal(claimSize, batch.Count);
            claimedIds.AddRange(batch.Select(x => x.Envelope.MessageId));
        }

        Assert.Empty(await store.Claim(claimSize, TimeSpan.FromMinutes(5), ["mem"]));
        Assert.Equal(totalCount, claimedIds.Count);
        for (var i = 0; i < totalCount; i++)
        {
            Assert.Equal($"pg-partial:{i:D4}", claimedIds[i]);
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

    private sealed class PgBatchDrainConsumer(DrainTracker tracker) : IConsumer<PostgreSqlIntegrationTests.PgOrderCreatedEvent>
    {
        public Task Consume(ConsumeContext<PostgreSqlIntegrationTests.PgOrderCreatedEvent> context)
        {
            tracker.Record(context.Message.OrderNumber);
            return Task.CompletedTask;
        }
    }
}
