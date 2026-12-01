using Microsoft.EntityFrameworkCore;

namespace Aster.Messaging.Persistence.EntityFrameworkCore;

internal static class SagaEntityConfiguration
{
    public const string SagaPrimaryKeyName = "PK_SagaStates";
    public const string SagaCompletedIndexName = "IX_SagaStates_Completed";

    public static ModelBuilder Configure(
        ModelBuilder modelBuilder,
        string schema,
        bool excludeFromMigrations)
    {
        ArgumentNullException.ThrowIfNull(modelBuilder);
        PersistenceSchemaValidation.ValidateSchema(schema, nameof(schema));

        modelBuilder.Entity<SagaStateEntity>(entity =>
        {
            entity.ToTable("SagaStates", schema, tb =>
            {
                if (excludeFromMigrations)
                {
                    tb.ExcludeFromMigrations();
                }
            });

            entity.HasKey(e => new { e.SagaName, e.CorrelationId })
                .HasName(SagaPrimaryKeyName);

            entity.Property(e => e.SagaName)
                .HasColumnName("SagaName")
                .HasColumnType("nvarchar(200)")
                .HasMaxLength(200)
                .IsRequired();

            entity.Property(e => e.CorrelationId)
                .HasColumnName("CorrelationId")
                .HasColumnType("nvarchar(128)")
                .HasMaxLength(128)
                .IsRequired();

            entity.Property(e => e.TenantId)
                .HasColumnName("TenantId")
                .HasColumnType("nvarchar(128)")
                .HasMaxLength(128)
                .IsRequired(false);

            entity.Property(e => e.CurrentState)
                .HasColumnName("CurrentState")
                .HasColumnType("nvarchar(128)")
                .HasMaxLength(128)
                .IsRequired();

            entity.Property(e => e.Data)
                .HasColumnName("Data")
                .HasColumnType("nvarchar(max)")
                .IsRequired();

            entity.Property(e => e.CreatedAtUtc)
                .HasColumnName("CreatedAtUtc")
                .HasColumnType("datetime2")
                .HasDefaultValueSql("SYSUTCDATETIME()")
                .ValueGeneratedOnAdd()
                .IsRequired();

            entity.Property(e => e.UpdatedAtUtc)
                .HasColumnName("UpdatedAtUtc")
                .HasColumnType("datetime2")
                .HasDefaultValueSql("SYSUTCDATETIME()")
                .ValueGeneratedOnAdd()
                .IsRequired();

            entity.Property(e => e.CompletedAtUtc)
                .HasColumnName("CompletedAtUtc")
                .HasColumnType("datetime2")
                .IsRequired(false);

            entity.Property(e => e.Version)
                .HasColumnName("Version")
                .HasColumnType("rowversion")
                .IsRowVersion()
                .IsRequired();

            entity.HasIndex(e => e.CompletedAtUtc)
                .HasDatabaseName(SagaCompletedIndexName)
                .HasFilter("[CompletedAtUtc] IS NOT NULL");
        });

        return modelBuilder;
    }
}
