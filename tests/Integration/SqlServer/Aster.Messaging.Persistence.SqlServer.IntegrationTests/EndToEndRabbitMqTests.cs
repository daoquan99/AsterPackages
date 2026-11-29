using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using Aster.Messaging.Transport.RabbitMQ;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Testcontainers.RabbitMq;

namespace Aster.Messaging.Persistence.SqlServer.IntegrationTests;

[Collection(SqlServerTestGroup.Name)]
public sealed class EndToEndRabbitMqTests(SqlServerContainerFixture sqlFixture)
{
    public const string RabbitMqImage = "rabbitmq:4.1-management";

    [Fact]
    public async Task EndToEnd_Outbox_RabbitMq_Inbox_BusinessOnce()
    {
        await using var db = await sqlFixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        await using var rabbit = new RabbitMqBuilder(RabbitMqImage)
            .WithUsername("guest")
            .WithPassword("guest")
            .Build();

        using var startCts = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        await rabbit.StartAsync(startCts.Token);
        var rabbitUri = rabbit.GetConnectionString();

        var endpointName = $"e2e-inv-{Guid.NewGuid():N}";
        var firstConsumed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var duplicateAcked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var consumerRuns = 0;
        var outerRuns = 0;

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<OrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
                services.AddDbContext<InventoryDbContext>(o => o.UseSqlServer(db.ConnectionString));
                services.AddSingleton(new E2ESignals(
                    firstConsumed,
                    () => Interlocked.Increment(ref consumerRuns),
                    () =>
                    {
                        if (Interlocked.Increment(ref outerRuns) >= 2)
                        {
                            duplicateAcked.TrySetResult();
                        }
                    }));

                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<RabbitMqTransport>("rabbit", t =>
                    {
                        t.ConnectionString(rabbitUri);
                        t.PublisherConfirms = true;
                    });
                    m.AddConsumer<E2EInventoryConsumer>();
                    m.ConfigureEndpoint<E2EInventoryConsumer>(e => e.Name = endpointName);
                    m.UseConsumeMiddleware<E2EOuterObserver>();
                });

                services.AddAsterOutbox<OrdersDbContext>(o => o.DefaultTransport = "rabbit");
                services.AddAsterSqlServerOutboxStore(db.ConnectionString);
                services.AddAsterInbox<InventoryDbContext>(o => o.Consumers.Add(typeof(E2EInventoryConsumer)));
                services.AddAsterOutboxDispatcher(o =>
                {
                    o.PollInterval = TimeSpan.FromMilliseconds(100);
                    o.BatchSize = 10;
                });
            })
            .Build();

        await host.StartAsync();
        try
        {
            var orderId = Guid.NewGuid();
            const string messageId = "e2e-order-msg-001";

            // 1. Orders module writes Order + Outbox in a single SQL transaction.
            await using (var scope = host.Services.CreateAsyncScope())
            {
                var ordersDb = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();
                var outbox = scope.ServiceProvider.GetRequiredService<IOutboxPublisher<OrdersDbContext>>();

                ordersDb.Orders.Add(new OrderRecord { Id = orderId, OrderNumber = "ORD-E2E-1", Amount = 250.00m });
                await outbox.EnqueueAsync(
                    new OrderCreatedEvent(orderId, "ORD-E2E-1", 250.00m),
                    new OutboxPublishOptions { MessageId = messageId });
                await ordersDb.SaveChangesAsync();
            }

            // 2. OutboxDispatcher claims -> publishes to RabbitMQ -> Inventory consumer consumes with Inbox.
            await firstConsumed.Task.WaitAsync(TimeSpan.FromSeconds(30));

            // Wait for OutboxDelivery to be marked Published.
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(15);
            while (DateTime.UtcNow < deadline)
            {
                var published = await db.QueryScalarAsync<int>(
                    "SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] WHERE Status = 2;");
                if (published == 1)
                {
                    break;
                }

                await Task.Delay(50);
            }

            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] WHERE Status = 2;"));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [orders].[OrderRecords];"));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [inventory].[StockReservations];"));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages];"));
            Assert.Equal(1, Volatile.Read(ref consumerRuns));

            // 3. Publish a duplicate with the exact same MessageId directly via RabbitMQ -> Inbox suppresses business effect.
            var directPublisher = host.Services.GetRequiredService<IPublishEndpoint>();
            await directPublisher.Publish(
                new OrderCreatedEvent(orderId, "ORD-E2E-1", 250.00m),
                new PublishOptions { MessageId = messageId });

            await duplicateAcked.Task.WaitAsync(TimeSpan.FromSeconds(20));

            Assert.Equal(1, Volatile.Read(ref consumerRuns));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [inventory].[StockReservations];"));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages];"));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    private sealed record E2ESignals(TaskCompletionSource FirstConsumed, Action OnConsume, Action OnOuterComplete);

    private sealed class E2EOuterObserver(E2ESignals signals) : IConsumeMiddleware
    {
        public async Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
        {
            await next();
            signals.OnOuterComplete();
        }
    }

    private sealed class E2EInventoryConsumer(InventoryDbContext db, E2ESignals signals) : IConsumer<OrderCreatedEvent>
    {
        public Task Consume(ConsumeContext<OrderCreatedEvent> context)
        {
            signals.OnConsume();
            db.Reservations.Add(new StockReservation
            {
                Id = Guid.NewGuid(),
                OrderNumber = context.Message.OrderNumber,
                Quantity = 1,
            });
            signals.FirstConsumed.TrySetResult();
            return Task.CompletedTask;
        }
    }
}
