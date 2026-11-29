using Aster.Mediator;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore;

namespace ModularMonolith.Sample.Orders;

public sealed class Order
{
    public Guid Id { get; set; }

    public string Sku { get; set; } = string.Empty;

    public int Quantity { get; set; }

    public decimal TotalAmount { get; set; }

    public DateTime CreatedAtUtc { get; set; }
}

public sealed class OrdersDbContext(DbContextOptions<OrdersDbContext> options) : DbContext(options)
{
    public DbSet<Order> Orders => Set<Order>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        ArgumentNullException.ThrowIfNull(modelBuilder);

        modelBuilder.Entity<Order>(entity =>
        {
            entity.ToTable("Orders", "orders");
            entity.HasKey(e => e.Id);
            entity.Property(e => e.Sku).HasMaxLength(64).IsRequired();
            entity.Property(e => e.TotalAmount).HasColumnType("decimal(18,2)");
            entity.Property(e => e.CreatedAtUtc).HasColumnType("datetime2");
        });

        modelBuilder.ConfigureAsterOutboxEntities(excludeFromMigrations: true);
        modelBuilder.ConfigureAsterInboxEntities(excludeFromMigrations: true);
    }
}

public sealed record CreateOrderResult(Guid OrderId, Guid OutboxMessageId);

public sealed record CreateOrderCommand(string Sku, int Quantity, decimal TotalAmount) : IRequest<CreateOrderResult>;

public sealed class CreateOrderCommandHandler(
    OrdersDbContext db,
    IOutboxPublisher<OrdersDbContext> outbox,
    TimeProvider timeProvider) : IRequestHandler<CreateOrderCommand, CreateOrderResult>
{
    public async Task<CreateOrderResult> Handle(CreateOrderCommand request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);

        var order = new Order
        {
            Id = Guid.CreateVersion7(),
            Sku = request.Sku,
            Quantity = request.Quantity,
            TotalAmount = request.TotalAmount,
            CreatedAtUtc = timeProvider.GetUtcNow().UtcDateTime,
        };

        db.Orders.Add(order);
        await outbox.EnqueueAsync(
            new OrderCreated(order.Id, order.Sku, order.Quantity, order.TotalAmount),
            cancellationToken: ct).ConfigureAwait(false);

        var outboxMessageId = db.ChangeTracker
            .Entries<OutboxMessage>()
            .Single(e => e.State == EntityState.Added)
            .Entity.Id;

        await db.SaveChangesAsync(ct).ConfigureAwait(false);
        return new CreateOrderResult(order.Id, outboxMessageId);
    }
}

internal static class OrdersSchemaInitializer
{
    public static Task EnsureCreatedAsync(OrdersDbContext db, CancellationToken cancellationToken) =>
        db.Database.ExecuteSqlRawAsync(
            """
            IF SCHEMA_ID(N'orders') IS NULL
                EXEC(N'CREATE SCHEMA [orders]');

            IF OBJECT_ID(N'[orders].[Orders]', N'U') IS NULL
            CREATE TABLE [orders].[Orders] (
                [Id] uniqueidentifier NOT NULL CONSTRAINT [PK_Orders] PRIMARY KEY,
                [Sku] nvarchar(64) NOT NULL,
                [Quantity] int NOT NULL,
                [TotalAmount] decimal(18,2) NOT NULL,
                [CreatedAtUtc] datetime2 NOT NULL
            );
            """,
            cancellationToken);
}
