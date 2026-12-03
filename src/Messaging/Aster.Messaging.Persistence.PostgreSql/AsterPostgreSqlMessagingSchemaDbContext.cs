using Aster.Messaging.Persistence.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore;

namespace Aster.Messaging.Persistence.PostgreSql;

/// <summary>
/// Dedicated EF Core <see cref="DbContext"/> owning migrations for the shared ASTER Messaging
/// PostgreSQL tables (<c>OutboxMessages</c>, <c>OutboxDeliveries</c>, <c>InboxMessages</c>, and <c>SagaStates</c>).
/// </summary>
public sealed class AsterPostgreSqlMessagingSchemaDbContext : DbContext
{
    /// <summary>
    /// Initializes a new instance of the <see cref="AsterPostgreSqlMessagingSchemaDbContext"/> class.
    /// </summary>
    /// <param name="options">The EF Core context options configured for PostgreSQL.</param>
    public AsterPostgreSqlMessagingSchemaDbContext(DbContextOptions<AsterPostgreSqlMessagingSchemaDbContext> options)
        : base(options)
    {
    }

    /// <inheritdoc />
    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        ArgumentNullException.ThrowIfNull(modelBuilder);

        modelBuilder.ConfigureAsterOutboxEntities(
            AsterStoreDialect.PostgreSql,
            PostgreSqlSchemaValidation.DefaultSchema,
            excludeFromMigrations: false);

        modelBuilder.ConfigureAsterInboxEntities(
            AsterStoreDialect.PostgreSql,
            PostgreSqlSchemaValidation.DefaultSchema,
            excludeFromMigrations: false);

        modelBuilder.ConfigureAsterSagaEntities(
            AsterStoreDialect.PostgreSql,
            PostgreSqlSchemaValidation.DefaultSchema,
            excludeFromMigrations: false);

        modelBuilder.Entity<Aster.Messaging.Persistence.EntityFrameworkCore.OutboxDelivery>()
            .Property(e => e.Sequence)
            .UseIdentityAlwaysColumn();
    }
}
