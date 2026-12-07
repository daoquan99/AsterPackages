using Aster.Messaging.Persistence.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore;

namespace Aster.Messaging.Persistence.SqlServer;

/// <summary>
/// Dedicated EF Core <see cref="DbContext"/> that owns migrations for the shared ASTER Messaging
/// outbox and inbox tables in the <c>messaging</c> schema. Not intended for business entities.
/// </summary>
/// <remarks>
/// This type retains the <c>AsterMessagingSchemaDbContext</c> name (rather than being renamed alongside
/// <see cref="AsterSqlServerMessagingServiceCollectionExtensions.AddAsterSqlServerMessagingSchema"/> and
/// <see cref="AsterSqlServerMessagingSchemaMigrator"/>) so EF Core migration discovery (<c>[DbContext]</c>),
/// <c>ModelSnapshot</c>, and existing user migration histories remain valid without breaking upgrades.
/// </remarks>
public sealed class AsterMessagingSchemaDbContext : DbContext
{
    /// <summary>
    /// Initializes a new instance of the <see cref="AsterMessagingSchemaDbContext"/> class.
    /// </summary>
    /// <param name="options">The EF Core context options configured for SQL Server.</param>
    public AsterMessagingSchemaDbContext(DbContextOptions<AsterMessagingSchemaDbContext> options)
        : base(options)
    {
    }

    /// <inheritdoc />
    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        ArgumentNullException.ThrowIfNull(modelBuilder);

        modelBuilder.ConfigureAsterOutboxEntities(SqlServerSchemaValidation.DefaultSchema, excludeFromMigrations: false);
        modelBuilder.ConfigureAsterInboxEntities(SqlServerSchemaValidation.DefaultSchema, excludeFromMigrations: false);
        modelBuilder.ConfigureAsterSagaEntities(SqlServerSchemaValidation.DefaultSchema, excludeFromMigrations: false);

        // Attach SQL Server INCLUDE (TransportName) to the filtered claim index (tech-design-p4-p5 §6.1, R10-26 Sequence tie-breaker).
        modelBuilder.Entity<OutboxDelivery>()
            .HasIndex(e => new { e.NextAttemptAtUtc, e.CreatedAtUtc, e.Sequence })
            .HasDatabaseName("IX_OutboxDeliveries_Claim")
            .HasFilter("[Status] < 2")
            .IncludeProperties(e => e.TransportName);
    }
}
