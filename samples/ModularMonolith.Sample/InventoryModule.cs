using System.Collections.Concurrent;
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
        if (request.Quantity <= 0)
        {
            throw new ArgumentOutOfRangeException(nameof(request), "Quantity must be greater than zero.");
        }

        // Atomic conditional UPDATE prevents lost updates under concurrent consumers.
        var affected = await db.Database.ExecuteSqlInterpolatedAsync(
            $"""
            UPDATE [inventory].[StockItems]
            SET [AvailableQuantity] = [AvailableQuantity] - {request.Quantity}
            WHERE [Sku] = {request.Sku}
              AND [AvailableQuantity] >= {request.Quantity};
            """,
            ct).ConfigureAwait(false);

        if (affected == 0)
        {
            var exists = await db.StockItems
                .AsNoTracking()
                .AnyAsync(x => x.Sku == request.Sku, ct)
                .ConfigureAwait(false);

            if (!exists)
            {
                throw new InvalidOperationException($"Stock item '{request.Sku}' does not exist.");
            }

            throw new InvalidOperationException(
                $"Insufficient stock for '{request.Sku}': requested {request.Quantity}.");
        }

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
    private readonly ConcurrentDictionary<Guid, TaskCompletionSource<Guid>> _signals = new();

    public Task<Guid> WhenOrderProcessed(Guid orderId, CancellationToken cancellationToken)
    {
        var tcs = _signals.GetOrAdd(orderId, _ => new TaskCompletionSource<Guid>(TaskCreationOptions.RunContinuationsAsynchronously));
        return tcs.Task.WaitAsync(cancellationToken);
    }

    public void MarkProcessed(Guid orderId)
    {
        var tcs = _signals.GetOrAdd(orderId, _ => new TaskCompletionSource<Guid>(TaskCreationOptions.RunContinuationsAsynchronously));
        tcs.TrySetResult(orderId);
    }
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
        int minimumQuantity,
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

        var existing = await db.StockItems
            .AsNoTracking()
            .SingleOrDefaultAsync(x => x.Sku == sku, cancellationToken)
            .ConfigureAwait(false);

        if (existing is null)
        {
            db.StockItems.Add(new StockItem { Sku = sku, AvailableQuantity = initialQuantity });
            await db.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
        }
        else if (existing.AvailableQuantity < minimumQuantity)
        {
            // Replenish stock so repeated sample runs against the same database succeed cleanly.
            await db.Database.ExecuteSqlInterpolatedAsync(
                $"""
                UPDATE [inventory].[StockItems]
                SET [AvailableQuantity] = {initialQuantity}
                WHERE [Sku] = {sku}
                  AND [AvailableQuantity] < {minimumQuantity};
                """,
                cancellationToken).ConfigureAwait(false);
        }
    }
}
