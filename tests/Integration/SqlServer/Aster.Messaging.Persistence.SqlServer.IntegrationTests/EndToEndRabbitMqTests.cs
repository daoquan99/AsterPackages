using System.Net;
using System.Net.Sockets;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using Aster.Messaging.Transport.RabbitMQ;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;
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

    [Fact]
    public async Task OutboxDispatcher_RealRabbitMqStopped_NoAttemptPenalty_CircuitBackoff_PublishesOnRecovery()
    {
        await using var db = await sqlFixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        var fixedPort = ReserveFreePort();
        var rabbit = await StartRabbitMqOnFixedPortWithRetryAsync(fixedPort);
        var rabbitUri = $"amqp://guest:guest@127.0.0.1:{fixedPort}/";

        using var logCapture = new CapturingLoggerProvider();
        using var loggerFactory = LoggerFactory.Create(b =>
        {
            b.SetMinimumLevel(LogLevel.Trace);
            b.AddProvider(logCapture);
        });

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<OrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<RabbitMqTransport>("rabbit", t =>
                    {
                        t.ConnectionString(rabbitUri);
                        t.PublisherConfirms = true;
                        t.AutomaticRecovery = true;
                        t.PublishTimeout = TimeSpan.FromSeconds(5);
                    });
                    m.AddMessageContract<OrderCreatedEvent>();
                });

                services.AddAsterOutbox<OrdersDbContext>(o => o.DefaultTransport = "rabbit");
                services.AddAsterSqlServerOutboxStore(db.ConnectionString);
            })
            .Build();

        RabbitMqContainer? restartedRabbit = null;
        await host.StartAsync();
        try
        {
            // Enqueue N deliveries in SQL Server outbox while the broker is up (no background dispatcher auto-polling yet).
            const int deliveryCount = 5;
            await using (var scope = host.Services.CreateAsyncScope())
            {
                var ordersDb = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();
                var outbox = scope.ServiceProvider.GetRequiredService<IOutboxPublisher<OrdersDbContext>>();

                for (var i = 0; i < deliveryCount; i++)
                {
                    var orderId = Guid.NewGuid();
                    ordersDb.Orders.Add(new OrderRecord { Id = orderId, OrderNumber = $"ORD-STOP-{i}", Amount = 10.00m + i });
                    await outbox.EnqueueAsync(new OrderCreatedEvent(orderId, $"ORD-STOP-{i}", 10.00m + i));
                }

                await ordersDb.SaveChangesAsync();
            }

            // Stop the dedicated RabbitMQ container to simulate a real broker outage.
            await rabbit.StopAsync();
            await rabbit.DisposeAsync();
            rabbit = null;

            var store = host.Services.GetRequiredService<IOutboxStore>();
            var envPublisher = host.Services.GetRequiredService<ITransportEnvelopePublisher>();
            var topology = host.Services.GetRequiredService<IMessagingTopology>();
            var busState = host.Services.GetRequiredService<IMessageBusState>();

            var dispatcher = new OutboxDispatcher(
                store,
                envPublisher,
                topology,
                busState,
                Options.Create(new OutboxDispatcherOptions
                {
                    BatchSize = 10,
                    MaxAttempts = 2,
                    LeaseDuration = TimeSpan.FromSeconds(30),
                    PublishTimeout = TimeSpan.FromSeconds(5),
                }),
                loggerFactory.CreateLogger<OutboxDispatcher>());

            // Run RunOnceAsync multiple times (> MaxAttempts) while the broker is stopped.
            for (var run = 0; run < 4; run++)
            {
                var processed = await dispatcher.RunOnceAsync(CancellationToken.None);
                Assert.Equal(0, processed);
                Assert.True(dispatcher.LastRunHitTransportUnavailable, $"Expected circuit backoff to trigger on run {run + 1}.");
            }

            // Verify zero attempt penalty and zero dead-lettering across all N deliveries.
            Assert.Equal(
                deliveryCount,
                await db.QueryScalarAsync<int>(
                    $"SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] WHERE Status = {(byte)OutboxDeliveryStatus.Pending} AND AttemptCount = 0;"));
            Assert.Equal(
                0,
                await db.QueryScalarAsync<int>(
                    $"SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] WHERE Status = {(byte)OutboxDeliveryStatus.DeadLettered};"));
            Assert.Contains(
                logCapture.Entries,
                e => e.Level == LogLevel.Warning && e.Message.Contains("unavailable", StringComparison.OrdinalIgnoreCase));

            // Bring RabbitMQ back up on the same fixed port so AutomaticRecovery reconnects.
            restartedRabbit = await StartRabbitMqOnFixedPortWithRetryAsync(fixedPort);

            using var recoveryCts = new CancellationTokenSource(TimeSpan.FromSeconds(60));
            var publishedCount = 0;
            while (!recoveryCts.IsCancellationRequested)
            {
                await dispatcher.RunOnceAsync(recoveryCts.Token);
                publishedCount = await db.QueryScalarAsync<int>(
                    $"SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] WHERE Status = {(byte)OutboxDeliveryStatus.Published};");
                if (publishedCount == deliveryCount)
                {
                    break;
                }

                await Task.Delay(250, recoveryCts.Token);
            }

            Assert.Equal(deliveryCount, publishedCount);
            Assert.False(dispatcher.LastRunHitTransportUnavailable);
            Assert.Equal(
                0,
                await db.QueryScalarAsync<int>(
                    $"SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] WHERE Status = {(byte)OutboxDeliveryStatus.DeadLettered};"));
        }
        finally
        {
            await host.StopAsync();
            if (rabbit is not null)
            {
                await rabbit.DisposeAsync();
            }

            if (restartedRabbit is not null)
            {
                await restartedRabbit.DisposeAsync();
            }
        }
    }

    private static int ReserveFreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    private static async Task<RabbitMqContainer> StartRabbitMqOnFixedPortWithRetryAsync(int fixedPort)
    {
        Exception? lastError = null;
        for (var attempt = 0; attempt < 3; attempt++)
        {
            var container = new RabbitMqBuilder(RabbitMqImage)
                .WithUsername("guest")
                .WithPassword("guest")
                .WithPortBinding(fixedPort, 5672)
                .Build();
            try
            {
                using var startCts = new CancellationTokenSource(TimeSpan.FromMinutes(3));
                await container.StartAsync(startCts.Token);
                return container;
            }
            catch (Exception ex) when (attempt < 2)
            {
                lastError = ex;
                await container.DisposeAsync();
                await Task.Delay(500);
            }
            catch
            {
                await container.DisposeAsync();
                throw;
            }
        }

        throw lastError ?? new InvalidOperationException("Failed to start RabbitMQ container on fixed port.");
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
