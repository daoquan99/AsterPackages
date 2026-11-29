using Aster.Mediator;
using Aster.Messaging;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore;

namespace ModularMonolith.Sample.Inventory;

public sealed class StockItem
{
    public string Sku { get; set; } = string.Empty;

    public int AvailableQuantity { get; set; }
}

public sealed class InventoryDbContext(DbContextOptions<InventoryDbContext> options) : DbContext(options)
{
    public DbSet<StockItem> StockItems => Set<StockItem>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        ArgumentNullException.ThrowIfNull(modelBuilder);

        modelBuilder.Entity<StockItem>(entity =>
        {
            entity.ToTable("StockItems", "inventory");
            entity.HasKey(e => e.Sku);
            entity.Property(e => e.Sku).HasMaxLength(64).IsRequired();
            entity.Property(e => e.AvailableQuantity).IsRequired();
        });

        modelBuilder.ConfigureAsterOutboxEntities(excludeFromMigrations: true);
        modelBuilder.ConfigureAsterInboxEntities(excludeFromMigrations: true);
    }
}

public sealed record DecrementStockCommand(string Sku, int Quantity) : IRequest;

public sealed class DecrementStockCommandHandler(InventoryDbContext db) : IRequestHandler<DecrementStockCommand>
{
    public async Task<Unit> Handle(DecrementStockCommand request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);

        var item = await db.StockItems
            .SingleOrDefaultAsync(x => x.Sku == request.Sku, ct)
            .ConfigureAwait(false);

        if (item is null)
        {
            throw new InvalidOperationException($"Stock item '{request.Sku}' does not exist.");
        }

        if (item.AvailableQuantity < request.Quantity)
        {
            throw new InvalidOperationException(
                $"Insufficient stock for '{request.Sku}': requested {request.Quantity}, available {item.AvailableQuantity}.");
        }

        item.AvailableQuantity -= request.Quantity;
        await db.SaveChangesAsync(ct).ConfigureAwait(false);
        return Unit.Value;
    }
}

public sealed class InventoryOrderCreatedConsumer(ISender sender) : IConsumer<OrderCreated>
{
    public Task Consume(ConsumeContext<OrderCreated> context)
    {
        ArgumentNullException.ThrowIfNull(context);

        return sender.Send(
            new DecrementStockCommand(context.Message.Sku, context.Message.Quantity),
            context.CancellationToken);
    }
}

internal sealed class SampleCompletionSignal
{
    private readonly TaskCompletionSource<Guid> _orderProcessed = new(TaskCreationOptions.RunContinuationsAsynchronously);

    public Task<Guid> WhenOrderProcessed(CancellationToken cancellationToken) =>
        _orderProcessed.Task.WaitAsync(cancellationToken);

    public void MarkProcessed(Guid orderId) => _orderProcessed.TrySetResult(orderId);
}

internal sealed class SampleCompletionMiddleware(SampleCompletionSignal signal) : IConsumeMiddleware
{
    public async Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
    {
        await next().ConfigureAwait(false);

        // Runs after the innermost InboxConsumeMiddleware has committed the SQL transaction.
        if (context.ConsumeContext is ConsumeContext<OrderCreated> orderContext)
        {
            signal.MarkProcessed(orderContext.Message.OrderId);
        }
    }
}

internal static class InventorySchemaInitializer
{
    public static async Task EnsureCreatedAndSeededAsync(
        InventoryDbContext db,
        string sku,
        int initialQuantity,
        CancellationToken cancellationToken)
    {
        await db.Database.ExecuteSqlRawAsync(
            """
            IF SCHEMA_ID(N'inventory') IS NULL
                EXEC(N'CREATE SCHEMA [inventory]');

            IF OBJECT_ID(N'[inventory].[StockItems]', N'U') IS NULL
            CREATE TABLE [inventory].[StockItems] (
                [Sku] nvarchar(64) NOT NULL CONSTRAINT [PK_StockItems] PRIMARY KEY,
                [AvailableQuantity] int NOT NULL
            );
            """,
            cancellationToken).ConfigureAwait(false);

        var existing = await db.StockItems.FindAsync([sku], cancellationToken).ConfigureAwait(false);
        if (existing is null)
        {
            db.StockItems.Add(new StockItem { Sku = sku, AvailableQuantity = initialQuantity });
            await db.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
        }
    }
}
