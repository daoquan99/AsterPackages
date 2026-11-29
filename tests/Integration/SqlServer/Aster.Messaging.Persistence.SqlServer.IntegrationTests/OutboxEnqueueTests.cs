using System.Text;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using Aster.Messaging.Transport.InMemory;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Time.Testing;

namespace Aster.Messaging.Persistence.SqlServer.IntegrationTests;

[Collection(SqlServerTestGroup.Name)]
public sealed class OutboxEnqueueTests(SqlServerContainerFixture fixture)
{
    [Fact]
    public async Task Outbox_BusinessAndOutbox_CommitTogether()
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
        var outbox = scope.ServiceProvider.GetRequiredService<IOutboxPublisher<OrdersDbContext>>();

        var orderId = Guid.NewGuid();
        ordersDb.Orders.Add(new OrderRecord { Id = orderId, OrderNumber = "ORD-COMMIT-1", Amount = 100m });
        await outbox.EnqueueAsync(new OrderCreatedEvent(orderId, "ORD-COMMIT-1", 100m));

        // EnqueueAsync must NOT have saved changes yet.
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [orders].[OrderRecords];"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages];"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxDeliveries];"));

        await ordersDb.SaveChangesAsync();

        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [orders].[OrderRecords];"));
        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages];"));
        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxDeliveries];"));
    }

    [Fact]
    public async Task Outbox_BusinessAndOutbox_RollbackTogether()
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
        var outbox = scope.ServiceProvider.GetRequiredService<IOutboxPublisher<OrdersDbContext>>();

        await using var tx = await ordersDb.Database.BeginTransactionAsync();
        var orderId = Guid.NewGuid();
        ordersDb.Orders.Add(new OrderRecord { Id = orderId, OrderNumber = "ORD-ROLLBACK-1", Amount = 55m });
        await outbox.EnqueueAsync(new OrderCreatedEvent(orderId, "ORD-ROLLBACK-1", 55m));
        await ordersDb.SaveChangesAsync();
        await tx.RollbackAsync();

        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [orders].[OrderRecords];"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages];"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxDeliveries];"));
    }

    [Fact]
    public async Task Enqueue_MultiTransport_OneDeliveryEach_Deduplicated()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        var services = new ServiceCollection();
        services.AddDbContext<OrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("PrimaryBus");
            m.AddTransport<InMemoryTransport>("AuditBus");
            m.UseDefaultTransport("PrimaryBus");
            m.AddMessageContract<OrderCreatedEvent>();
        });
        services.AddAsterOutbox<OrdersDbContext>(o => o.DefaultTransport = "PrimaryBus");

        await using var sp = services.BuildServiceProvider();
        await using var scope = sp.CreateAsyncScope();
        var ordersDb = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();
        var outbox = scope.ServiceProvider.GetRequiredService<IOutboxPublisher<OrdersDbContext>>();

        var options = new OutboxPublishOptions();
        options.Transports.Add("primarybus");
        options.Transports.Add("PRIMARYBUS");
        options.Transports.Add("auditbus");
        options.Transports.Add("AuditBus");

        // Also exercises the explicit DbContext overload.
        await outbox.EnqueueAsync(ordersDb, new OrderCreatedEvent(Guid.NewGuid(), "ORD-MULTI-1", 10m), options);
        await ordersDb.SaveChangesAsync();

        var deliveries = await ordersDb.Set<OutboxDelivery>()
            .OrderBy(d => d.TransportName)
            .ToListAsync();

        Assert.Equal(2, deliveries.Count);
        Assert.Equal(["AuditBus", "PrimaryBus"], deliveries.Select(d => d.TransportName).ToArray());
        Assert.All(deliveries, d => Assert.Equal("publish:orders.order-created/v1", d.Destination));
    }

    [Fact]
    public async Task Enqueue_Errors()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        // 1. Duplicate AddAsterOutbox<TDbContext> throws InvalidOperationException.
        var dupServices = new ServiceCollection();
        dupServices.AddAsterOutbox<OrdersDbContext>();
        Assert.Throws<InvalidOperationException>(() => dupServices.AddAsterOutbox<OrdersDbContext>());

        // 2. No transport configured & empty options.Transports -> InvalidOperationException.
        var noTransportServices = new ServiceCollection();
        noTransportServices.AddDbContext<OrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
        noTransportServices.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddMessageContract<OrderCreatedEvent>();
        });
        noTransportServices.AddAsterOutbox<OrdersDbContext>(); // DefaultTransport is null

        await using (var sp = noTransportServices.BuildServiceProvider())
        await using (var scope = sp.CreateAsyncScope())
        {
            var outbox = scope.ServiceProvider.GetRequiredService<IOutboxPublisher<OrdersDbContext>>();
            await Assert.ThrowsAsync<InvalidOperationException>(() =>
                outbox.EnqueueAsync(new OrderCreatedEvent(Guid.NewGuid(), "ORD-1", 1m)));

            // 3. Unknown transport -> ArgumentException.
            var badTransportOpts = new OutboxPublishOptions();
            badTransportOpts.Transports.Add("does-not-exist");
            await Assert.ThrowsAsync<ArgumentException>(() =>
                outbox.EnqueueAsync(new OrderCreatedEvent(Guid.NewGuid(), "ORD-2", 1m), badTransportOpts));

            // 4. Invalid SendTo endpoint name -> ArgumentException.
            var badSendOpts = new OutboxPublishOptions { SendTo = "INVALID ENDPOINT!" };
            badSendOpts.Transports.Add("mem");
            await Assert.ThrowsAsync<ArgumentException>(() =>
                outbox.EnqueueAsync(new OrderCreatedEvent(Guid.NewGuid(), "ORD-3", 1m), badSendOpts));
        }

        // 5. Unmapped DbContext -> InvalidOperationException mentioning "not mapped".
        var unmappedServices = new ServiceCollection();
        unmappedServices.AddDbContext<UnmappedDbContext>(o => o.UseSqlServer(db.ConnectionString));
        unmappedServices.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddMessageContract<OrderCreatedEvent>();
        });
        unmappedServices.AddAsterOutbox<UnmappedDbContext>(o => o.DefaultTransport = "mem");

        await using (var sp = unmappedServices.BuildServiceProvider())
        await using (var scope = sp.CreateAsyncScope())
        {
            var outbox = scope.ServiceProvider.GetRequiredService<IOutboxPublisher<UnmappedDbContext>>();
            var ex = await Assert.ThrowsAsync<InvalidOperationException>(() =>
                outbox.EnqueueAsync(new OrderCreatedEvent(Guid.NewGuid(), "ORD-UNMAPPED", 1m)));
            Assert.Contains("not mapped", ex.Message, StringComparison.OrdinalIgnoreCase);
        }

        // 6. Non-JSON serializer -> NotSupportedException.
        var nonJsonServices = new ServiceCollection();
        nonJsonServices.AddDbContext<OrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
        nonJsonServices.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddMessageContract<OrderCreatedEvent>();
            m.UseSerializer(new BinaryTestSerializer());
        });
        nonJsonServices.AddAsterOutbox<OrdersDbContext>(o => o.DefaultTransport = "mem");

        await using (var sp = nonJsonServices.BuildServiceProvider())
        await using (var scope = sp.CreateAsyncScope())
        {
            var outbox = scope.ServiceProvider.GetRequiredService<IOutboxPublisher<OrdersDbContext>>();
            await Assert.ThrowsAsync<NotSupportedException>(() =>
                outbox.EnqueueAsync(new OrderCreatedEvent(Guid.NewGuid(), "ORD-BIN", 1m)));
        }
    }

    [Fact]
    public async Task Enqueue_MessageIdPreservedExactly()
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
        services.AddAsterSqlServerOutboxStore(db.ConnectionString);

        await using var sp = services.BuildServiceProvider();
        await using var scope = sp.CreateAsyncScope();
        var ordersDb = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();
        var outbox = scope.ServiceProvider.GetRequiredService<IOutboxPublisher<OrdersDbContext>>();

        const string customMessageId = "custom-msg-id-2026-preserved-exact-001";
        var opts = new OutboxPublishOptions
        {
            MessageId = customMessageId,
            CorrelationId = "corr-123",
            CausationId = "cause-456",
            TenantId = "tenant-a",
            PartitionKey = "pk-7",
        };
        opts.Headers["x-business-tag"] = "vip";

        await outbox.EnqueueAsync(new OrderCreatedEvent(Guid.NewGuid(), "ORD-ID-1", 99m), opts);
        await ordersDb.SaveChangesAsync();

        var store = sp.GetRequiredService<IOutboxStore>();
        var claimed = await store.Claim(10, TimeSpan.FromSeconds(30), ["mem"]);
        var item = Assert.Single(claimed);

        Assert.Equal(customMessageId, item.Envelope.MessageId);
        Assert.Equal("corr-123", item.Envelope.CorrelationId);
        Assert.Equal("cause-456", item.Envelope.CausationId);
        Assert.Equal("tenant-a", item.Envelope.TenantId);
        Assert.Equal("pk-7", item.Envelope.PartitionKey);
        Assert.Equal("vip", item.Envelope.Headers["x-business-tag"]);
    }

    [Fact]
    public async Task Enqueue_NextAttemptUsesDbClock()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        // Deliberately skew application clock far into the future (year 2099).
        var skewedClock = new FakeTimeProvider(new DateTimeOffset(2099, 1, 1, 0, 0, 0, TimeSpan.Zero));

        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(skewedClock);
        services.AddDbContext<OrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddMessageContract<OrderCreatedEvent>();
        });
        services.AddAsterOutbox<OrdersDbContext>(o => o.DefaultTransport = "mem");
        services.AddAsterSqlServerOutboxStore(db.ConnectionString);

        await using var sp = services.BuildServiceProvider();
        await using var scope = sp.CreateAsyncScope();
        var ordersDb = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();
        var outbox = scope.ServiceProvider.GetRequiredService<IOutboxPublisher<OrdersDbContext>>();

        var dbNowBefore = await db.QueryScalarAsync<DateTime>("SELECT SYSUTCDATETIME();");

        await outbox.EnqueueAsync(new OrderCreatedEvent(Guid.NewGuid(), "ORD-CLK-1", 10m));
        await ordersDb.SaveChangesAsync();

        var dbNowAfter = await db.QueryScalarAsync<DateTime>("SELECT SYSUTCDATETIME();");

        var msg = await ordersDb.Set<OutboxMessage>().SingleAsync();
        var delivery = await ordersDb.Set<OutboxDelivery>().SingleAsync();

        // OutboxMessage.CreatedAtUtc comes from envelope.CreatedAtUtc (TimeProvider).
        Assert.Equal(2099, msg.CreatedAtUtc.Year);

        // OutboxDelivery.NextAttemptAtUtc & CreatedAtUtc come from SQL Server SYSUTCDATETIME() (NOT 2099).
        Assert.InRange(delivery.NextAttemptAtUtc, dbNowBefore.AddSeconds(-2), dbNowAfter.AddSeconds(2));
        Assert.InRange(delivery.CreatedAtUtc, dbNowBefore.AddSeconds(-2), dbNowAfter.AddSeconds(2));

        // Immediately claimable because DB clock matches DB clock despite app clock skew.
        var store = sp.GetRequiredService<IOutboxStore>();
        var claimed = await store.Claim(10, TimeSpan.FromSeconds(30), ["mem"]);
        Assert.Single(claimed);
    }

    private sealed class BinaryTestSerializer : IMessageSerializer
    {
        public string ContentType => "application/octet-stream";

        public ReadOnlyMemory<byte> Serialize(object message, Type messageType) => Encoding.UTF8.GetBytes("bin");

        public object Deserialize(ReadOnlyMemory<byte> body, Type messageType) => throw new NotSupportedException();
    }
}
