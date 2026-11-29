using Aster.Mediator;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using Aster.Messaging.Transport.InMemory;
using Aster.Messaging.Transport.RabbitMQ;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using ModularMonolith.Sample.Inventory;
using ModularMonolith.Sample.Orders;

namespace ModularMonolith.Sample;

/// <summary>
/// Testable entry point for the ASTER Modular Monolith sample demonstrating two EF Core modules
/// (Orders and Inventory) sharing a single SQL Server database with transactional Outbox, Inbox,
/// Aster.Mediator use cases, and RabbitMQ or InMemory transport.
/// </summary>
public static class SampleApp
{
    public const string DefaultSku = "WIDGET-01";
    public const int InitialStockQuantity = 10;
    public const int OrderQuantity = 3;
    public const string InventoryEndpointName = "inventory.order-created";

    public static async Task<int> RunAsync(string[] args, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(args);

        if (args.Any(IsHelpFlag))
        {
            PrintUsage();
            return 0;
        }

        var useInMemory = args.Any(a => string.Equals(a, "--in-memory", StringComparison.OrdinalIgnoreCase));
        var hostArgs = args.Where(a => !string.Equals(a, "--in-memory", StringComparison.OrdinalIgnoreCase)).ToArray();
        var transportName = useInMemory ? "in-memory" : "rabbitmq";

        var builder = Host.CreateApplicationBuilder(hostArgs);
        builder.Logging.SetMinimumLevel(LogLevel.Information);

        var sqlConnectionString = builder.Configuration.GetConnectionString("Sql");
        if (string.IsNullOrWhiteSpace(sqlConnectionString) || IsPlaceholder(sqlConnectionString))
        {
            throw new InvalidOperationException(
                "Missing SQL Server connection string. Configure 'ConnectionStrings:Sql' via appsettings, environment variable ConnectionStrings__Sql, user secrets, or --ConnectionStrings:Sql=...");
        }

        string? rabbitUri = null;
        if (!useInMemory)
        {
            rabbitUri = builder.Configuration["RabbitMQ:Uri"];
            if (string.IsNullOrWhiteSpace(rabbitUri) || IsPlaceholder(rabbitUri))
            {
                throw new InvalidOperationException(
                    "Missing RabbitMQ URI. Configure 'RabbitMQ:Uri' via appsettings, environment variable RabbitMQ__Uri, user secrets, or pass --in-memory.");
            }
        }

        builder.Services.AddSingleton(TimeProvider.System);
        builder.Services.AddSingleton<SampleCompletionSignal>();

        builder.Services.AddDbContext<OrdersDbContext>(options => options.UseSqlServer(sqlConnectionString));
        builder.Services.AddDbContext<InventoryDbContext>(options => options.UseSqlServer(sqlConnectionString));

        builder.Services.AddAsterMessagingSchema(sqlConnectionString);
        builder.Services.AddAsterSqlServerOutboxStore(sqlConnectionString);

        builder.Services.AddAsterMediator(options =>
        {
            options.RegisterServicesFromAssemblyContaining<CreateOrderCommand>();
        });

        builder.Services.AddAsterMessaging(messaging =>
        {
            if (useInMemory)
            {
                messaging.AddTransport<InMemoryTransport>(transportName);
            }
            else
            {
                messaging.AddTransport<RabbitMqTransport>(transportName, t =>
                {
                    t.ConnectionString(rabbitUri!);
                    t.PublisherConfirms = true;
                });
            }

            messaging.UseDefaultTransport(transportName);
            messaging.AddMessageContract<OrderCreated>();
            messaging.AddConsumer<InventoryOrderCreatedConsumer>();
            messaging.ConfigureEndpoint<InventoryOrderCreatedConsumer>(ep =>
            {
                ep.Name = InventoryEndpointName;
                ep.Transport = transportName;
            });
            messaging.UseConsumeMiddleware<SampleCompletionMiddleware>();
        });

        builder.Services.AddAsterOutbox<OrdersDbContext>(options =>
        {
            options.DefaultTransport = transportName;
        });

        builder.Services.AddAsterInbox<InventoryDbContext>(options =>
        {
            options.Consumers.Add(typeof(InventoryOrderCreatedConsumer));
        });

        builder.Services.AddAsterOutboxDispatcher(options =>
        {
            options.PollInterval = TimeSpan.FromMilliseconds(100);
            options.BatchSize = 20;
        });

        using var host = builder.Build();

        // Explicit schema migration for shared [messaging] tables (never automatic).
        await AsterMessagingSchemaMigrator.MigrateAsync(host.Services, cancellationToken).ConfigureAwait(false);

        await using (var initScope = host.Services.CreateAsyncScope())
        {
            var ordersDb = initScope.ServiceProvider.GetRequiredService<OrdersDbContext>();
            var inventoryDb = initScope.ServiceProvider.GetRequiredService<InventoryDbContext>();
            await OrdersSchemaInitializer.EnsureCreatedAsync(ordersDb, cancellationToken).ConfigureAwait(false);
            await InventorySchemaInitializer.EnsureCreatedAndSeededAsync(
                inventoryDb,
                DefaultSku,
                InitialStockQuantity,
                OrderQuantity,
                cancellationToken).ConfigureAwait(false);
        }

        await host.StartAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var logger = host.Services.GetRequiredService<ILoggerFactory>().CreateLogger("ModularMonolith.Sample");

            CreateOrderResult created;
            await using (var scope = host.Services.CreateAsyncScope())
            {
                var sender = scope.ServiceProvider.GetRequiredService<ISender>();
                created = await sender.Send(
                    new CreateOrderCommand(DefaultSku, OrderQuantity, 149.97m),
                    cancellationToken).ConfigureAwait(false);
            }

            SampleLog.OrderCommitted(logger, created.OrderId, transportName);

            using var waitCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            waitCts.CancelAfter(TimeSpan.FromSeconds(30));

            var signal = host.Services.GetRequiredService<SampleCompletionSignal>();
            var processedOrderId = await signal.WhenOrderProcessed(created.OrderId, waitCts.Token).ConfigureAwait(false);

            // Wait only for the outbox delivery rows belonging to the order just created.
            await WaitForOutboxPublishedAsync(host.Services, created.OutboxMessageId, waitCts.Token).ConfigureAwait(false);

            int remainingStock;
            await using (var verifyScope = host.Services.CreateAsyncScope())
            {
                var inventoryDb = verifyScope.ServiceProvider.GetRequiredService<InventoryDbContext>();
                var stock = await inventoryDb.StockItems
                    .AsNoTracking()
                    .SingleAsync(x => x.Sku == DefaultSku, waitCts.Token)
                    .ConfigureAwait(false);
                remainingStock = stock.AvailableQuantity;
            }

            SampleLog.InventoryUpdated(logger, processedOrderId, DefaultSku, remainingStock);

            return 0;
        }
        finally
        {
            await host.StopAsync(CancellationToken.None).ConfigureAwait(false);
        }
    }

    private static async Task WaitForOutboxPublishedAsync(
        IServiceProvider services,
        Guid outboxMessageId,
        CancellationToken cancellationToken)
    {
        while (true)
        {
            await using var scope = services.CreateAsyncScope();
            var db = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();
            var statuses = await db.Set<OutboxDelivery>()
                .AsNoTracking()
                .Where(d => d.OutboxMessageId == outboxMessageId)
                .Select(d => d.Status)
                .ToListAsync(cancellationToken)
                .ConfigureAwait(false);

            if (statuses.Count > 0 && statuses.All(status => status == OutboxDeliveryStatus.Published))
            {
                return;
            }

            await Task.Delay(25, cancellationToken).ConfigureAwait(false);
        }
    }

    private static bool IsHelpFlag(string arg) =>
        string.Equals(arg, "--help", StringComparison.OrdinalIgnoreCase)
        || string.Equals(arg, "-h", StringComparison.OrdinalIgnoreCase)
        || string.Equals(arg, "-?", StringComparison.Ordinal);

    private static void PrintUsage()
    {
        Console.WriteLine(
            """
            ASTER Modular Monolith Sample

            Usage:
              dotnet run --project samples/ModularMonolith.Sample -c Release -- [options]

            Options:
              --in-memory                          Use InMemoryTransport instead of RabbitMQ (SQL Server still required).
              --ConnectionStrings:Sql=<connstr>    SQL Server connection string (or env var ConnectionStrings__Sql).
              --RabbitMQ:Uri=<amqp-uri>            RabbitMQ AMQP/AMQPS URI (or env var RabbitMQ__Uri; ignored with --in-memory).
              -h, --help                           Display this usage information and exit with code 0.
            """);
    }

    private static bool IsPlaceholder(string value) =>
        value.Contains("REPLACE_", StringComparison.OrdinalIgnoreCase)
        || value.Contains('<', StringComparison.Ordinal);
}

internal static partial class SampleLog
{
    [LoggerMessage(
        EventId = 1,
        Level = LogLevel.Information,
        Message = "Orders module committed Order {OrderId} and enqueued OrderCreated to outbox (transport='{Transport}').")]
    public static partial void OrderCommitted(ILogger logger, Guid orderId, string transport);

    [LoggerMessage(
        EventId = 2,
        Level = LogLevel.Information,
        Message = "Inventory module processed Order {OrderId} via Inbox. Remaining stock for '{Sku}': {Remaining}.")]
    public static partial void InventoryUpdated(ILogger logger, Guid orderId, string sku, int remaining);
}
