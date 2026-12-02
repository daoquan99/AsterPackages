using Microsoft.EntityFrameworkCore;

namespace Aster.Messaging.Persistence.EntityFrameworkCore;

internal static class SagaEntityConfiguration
{
    public const string SagaPrimaryKeyName = "PK_SagaStates";
    public const string SagaCompletedIndexName = "IX_SagaStates_Completed";

    public static ModelBuilder Configure(
        ModelBuilder modelBuilder,
        string schema,
        bool excludeFromMigrations) =>
        Configure(modelBuilder, AsterStoreDialect.SqlServer, schema, excludeFromMigrations, setDialectAnnotation: false);

    public static ModelBuilder Configure(
        ModelBuilder modelBuilder,
        AsterStoreDialect dialect,
        string schema,
        bool excludeFromMigrations,
        bool setDialectAnnotation)
    {
        ArgumentNullException.ThrowIfNull(modelBuilder);
        AsterMessagingModelBuilderExtensions.ValidateDialectAndSchema(dialect, schema, nameof(schema));

        var isPostgreSql = dialect == AsterStoreDialect.PostgreSql;
        var guidSqlType = isPostgreSql ? "uuid" : "uniqueidentifier";
        _ = guidSqlType;

        modelBuilder.Entity<SagaStateEntity>(entity =>
        {
            entity.ToTable("SagaStates", schema, tb =>
            {
                if (excludeFromMigrations)
                {
                    tb.ExcludeFromMigrations();
                }
            });

            if (setDialectAnnotation)
            {
                entity.HasAnnotation(AsterMessagingModelBuilderExtensions.StoreDialectAnnotationName, (int)dialect);
            }

            entity.HasKey(e => new { e.SagaName, e.CorrelationId })
                .HasName(SagaPrimaryKeyName);

            entity.Property(e => e.SagaName)
                .HasColumnName("SagaName")
                .HasColumnType(isPostgreSql ? "varchar(200)" : "nvarchar(200)")
                .HasMaxLength(200)
                .IsRequired();

            entity.Property(e => e.CorrelationId)
                .HasColumnName("CorrelationId")
                .HasColumnType(isPostgreSql ? "varchar(128)" : "nvarchar(128)")
                .HasMaxLength(128)
                .IsRequired();

            entity.Property(e => e.TenantId)
                .HasColumnName("TenantId")
                .HasColumnType(isPostgreSql ? "varchar(128)" : "nvarchar(128)")
                .HasMaxLength(128)
                .IsRequired(false);

            entity.Property(e => e.CurrentState)
                .HasColumnName("CurrentState")
                .HasColumnType(isPostgreSql ? "varchar(128)" : "nvarchar(128)")
                .HasMaxLength(128)
                .IsRequired();

            entity.Property(e => e.Data)
                .HasColumnName("Data")
                .HasColumnType(isPostgreSql ? "text" : "nvarchar(max)")
                .IsRequired();

            entity.Property(e => e.CreatedAtUtc)
                .HasColumnName("CreatedAtUtc")
                .HasColumnType(isPostgreSql ? "timestamptz" : "datetime2")
                .HasDefaultValueSql(isPostgreSql ? "now()" : "SYSUTCDATETIME()")
                .ValueGeneratedOnAdd()
                .IsRequired();

            entity.Property(e => e.UpdatedAtUtc)
                .HasColumnName("UpdatedAtUtc")
                .HasColumnType(isPostgreSql ? "timestamptz" : "datetime2")
                .HasDefaultValueSql(isPostgreSql ? "now()" : "SYSUTCDATETIME()")
                .ValueGeneratedOnAdd()
                .IsRequired();

            entity.Property(e => e.CompletedAtUtc)
                .HasColumnName("CompletedAtUtc")
                .HasColumnType(isPostgreSql ? "timestamptz" : "datetime2")
                .IsRequired(false);

            if (isPostgreSql)
            {
                entity.Property(e => e.Version)
                    .HasColumnName("Version")
                    .HasColumnType("bytea")
                    .IsConcurrencyToken()
                    .ValueGeneratedNever()
                    .IsRequired();

                entity.HasIndex(e => e.CompletedAtUtc)
                    .HasDatabaseName(SagaCompletedIndexName)
                    .HasFilter("\"CompletedAtUtc\" IS NOT NULL");
            }
            else
            {
                entity.Property(e => e.Version)
                    .HasColumnName("Version")
                    .HasColumnType("rowversion")
                    .IsRowVersion()
                    .IsRequired();

                entity.HasIndex(e => e.CompletedAtUtc)
                    .HasDatabaseName(SagaCompletedIndexName)
                    .HasFilter("[CompletedAtUtc] IS NOT NULL");
            }
        });

        return modelBuilder;
    }
}
