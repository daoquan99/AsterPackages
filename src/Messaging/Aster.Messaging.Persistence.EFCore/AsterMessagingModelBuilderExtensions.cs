using System.Diagnostics.CodeAnalysis;
using Microsoft.EntityFrameworkCore;

namespace Aster.Messaging.Persistence.EntityFrameworkCore;

/// <summary>
/// Selects the relational database dialect used when configuring shared ASTER Messaging EF Core entities.
/// </summary>
public enum AsterStoreDialect
{
    /// <summary>
    /// Microsoft SQL Server (<c>uniqueidentifier</c>, <c>nvarchar</c>, <c>datetime2</c>, <c>rowversion</c>, <c>SYSUTCDATETIME()</c>).
    /// </summary>
    SqlServer = 0,

    /// <summary>
    /// PostgreSQL (<c>uuid</c>, <c>varchar</c>/<c>text</c>, <c>timestamptz</c>, application-generated <c>bytea</c> concurrency token, <c>now()</c>).
    /// </summary>
    PostgreSql = 1,
}

/// <summary>
/// <see cref="ModelBuilder"/> extensions for mapping shared ASTER Messaging outbox and inbox entities
/// into module <see cref="DbContext"/> models and the dedicated messaging schema context.
/// </summary>
public static partial class AsterMessagingModelBuilderExtensions
{
    /// <summary>
    /// Maps <see cref="OutboxMessage"/> and <see cref="OutboxDelivery"/> using the specified relational <paramref name="dialect"/>.
    /// </summary>
    /// <param name="modelBuilder">The EF Core model builder.</param>
    /// <param name="dialect">The target database dialect.</param>
    /// <param name="schema">The database schema name. Defaults to <c>"messaging"</c>.</param>
    /// <param name="excludeFromMigrations">
    /// When <see langword="true"/> (default for business module DbContexts), excludes the shared tables from module migrations.
    /// </param>
    /// <returns>The <paramref name="modelBuilder"/> for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="modelBuilder"/> or <paramref name="schema"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="dialect"/> is not a defined <see cref="AsterStoreDialect"/> value.</exception>
    [SuppressMessage("Microsoft.Design", "RS0026:Do not add multiple overloads with optional parameters", Justification = "Dialect overload with optional schema and excludeFromMigrations is frozen in tech-design-p10 §1.5.")]
    public static ModelBuilder ConfigureAsterOutboxEntities(
        this ModelBuilder modelBuilder,
        AsterStoreDialect dialect,
        string schema = "messaging",
        bool excludeFromMigrations = true)
    {
        throw new NotImplementedException("Planned: w3-postgres");
    }

    /// <summary>
    /// Maps <see cref="OutboxMessage"/> and <see cref="OutboxDelivery"/> to the shared messaging tables with explicit
    /// column names, types, lengths, constraints, and indexes.
    /// </summary>
    /// <param name="modelBuilder">The EF Core model builder.</param>
    /// <param name="schema">The database schema name. Defaults to <c>"messaging"</c>.</param>
    /// <param name="excludeFromMigrations">
    /// When <see langword="true"/> (default for business module DbContexts), excludes the shared tables from module migrations.
    /// </param>
    /// <returns>The <paramref name="modelBuilder"/> for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="modelBuilder"/> or <paramref name="schema"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="schema"/> does not match <c>\A[A-Za-z_][A-Za-z0-9_]{0,127}\z</c>.</exception>
    public static ModelBuilder ConfigureAsterOutboxEntities(
        this ModelBuilder modelBuilder,
        string schema = "messaging",
        bool excludeFromMigrations = true)
    {
        ArgumentNullException.ThrowIfNull(modelBuilder);
        PersistenceSchemaValidation.ValidateSchema(schema, nameof(schema));

        modelBuilder.Entity<OutboxMessage>(entity =>
        {
            entity.ToTable("OutboxMessages", schema, tb =>
            {
                if (excludeFromMigrations)
                {
                    tb.ExcludeFromMigrations();
                }
            });

            entity.HasKey(e => e.Id)
                .HasName("PK_OutboxMessages");

            entity.Property(e => e.Id)
                .HasColumnName("Id")
                .HasColumnType("uniqueidentifier")
                .ValueGeneratedNever();

            entity.Property(e => e.MessageId)
                .HasColumnName("MessageId")
                .HasColumnType("nvarchar(128)")
                .HasMaxLength(128)
                .IsRequired();

            entity.Property(e => e.MessageType)
                .HasColumnName("MessageType")
                .HasColumnType("nvarchar(256)")
                .HasMaxLength(256)
                .IsRequired();

            entity.Property(e => e.SchemaVersion)
                .HasColumnName("SchemaVersion")
                .HasColumnType("int")
                .IsRequired();

            entity.Property(e => e.ContentType)
                .HasColumnName("ContentType")
                .HasColumnType("nvarchar(128)")
                .HasMaxLength(128)
                .IsRequired();

            entity.Property(e => e.Payload)
                .HasColumnName("Payload")
                .HasColumnType("nvarchar(max)")
                .IsRequired();

            entity.Property(e => e.Headers)
                .HasColumnName("Headers")
                .HasColumnType("nvarchar(max)")
                .IsRequired();

            entity.Property(e => e.CreatedAtUtc)
                .HasColumnName("CreatedAtUtc")
                .HasColumnType("datetime2")
                .IsRequired();

            entity.Property(e => e.CorrelationId)
                .HasColumnName("CorrelationId")
                .HasColumnType("nvarchar(128)")
                .HasMaxLength(128)
                .IsRequired(false);

            entity.Property(e => e.CausationId)
                .HasColumnName("CausationId")
                .HasColumnType("nvarchar(128)")
                .HasMaxLength(128)
                .IsRequired(false);

            entity.Property(e => e.TraceParent)
                .HasColumnName("TraceParent")
                .HasColumnType("nvarchar(256)")
                .HasMaxLength(256)
                .IsRequired(false);

            entity.Property(e => e.TenantId)
                .HasColumnName("TenantId")
                .HasColumnType("nvarchar(128)")
                .HasMaxLength(128)
                .IsRequired(false);

            entity.Property(e => e.PartitionKey)
                .HasColumnName("PartitionKey")
                .HasColumnType("nvarchar(256)")
                .HasMaxLength(256)
                .IsRequired(false);

            entity.HasIndex(e => e.MessageId)
                .IsUnique()
                .HasDatabaseName("UX_OutboxMessages_MessageId");

            entity.HasIndex(e => e.CreatedAtUtc)
                .HasDatabaseName("IX_OutboxMessages_CreatedAtUtc");

            entity.HasMany(e => e.Deliveries)
                .WithOne()
                .HasForeignKey(d => d.OutboxMessageId)
                .HasConstraintName("FK_OutboxDeliveries_OutboxMessages_OutboxMessageId")
                .OnDelete(DeleteBehavior.Cascade);
        });

        modelBuilder.Entity<OutboxDelivery>(entity =>
        {
            entity.ToTable("OutboxDeliveries", schema, tb =>
            {
                if (excludeFromMigrations)
                {
                    tb.ExcludeFromMigrations();
                }
            });

            entity.HasKey(e => e.Id)
                .HasName("PK_OutboxDeliveries");

            entity.Property(e => e.Id)
                .HasColumnName("Id")
                .HasColumnType("uniqueidentifier")
                .ValueGeneratedNever();

            entity.Property(e => e.OutboxMessageId)
                .HasColumnName("OutboxMessageId")
                .HasColumnType("uniqueidentifier")
                .IsRequired();

            entity.Property(e => e.TransportName)
                .HasColumnName("TransportName")
                .HasColumnType("nvarchar(128)")
                .HasMaxLength(128)
                .IsRequired();

            entity.Property(e => e.Destination)
                .HasColumnName("Destination")
                .HasColumnType("nvarchar(512)")
                .HasMaxLength(512)
                .IsRequired();

            entity.Property(e => e.RoutingKey)
                .HasColumnName("RoutingKey")
                .HasColumnType("nvarchar(256)")
                .HasMaxLength(256)
                .IsRequired(false);

            entity.Property(e => e.Status)
                .HasColumnName("Status")
                .HasColumnType("tinyint")
                .IsRequired();

            entity.Property(e => e.AttemptCount)
                .HasColumnName("AttemptCount")
                .HasColumnType("int")
                .IsRequired();

            entity.Property(e => e.NextAttemptAtUtc)
                .HasColumnName("NextAttemptAtUtc")
                .HasColumnType("datetime2")
                .HasDefaultValueSql("SYSUTCDATETIME()")
                .ValueGeneratedOnAdd()
                .IsRequired();

            entity.Property(e => e.LeaseToken)
                .HasColumnName("LeaseToken")
                .HasColumnType("uniqueidentifier")
                .IsRequired(false);

            entity.Property(e => e.LeaseUntilUtc)
                .HasColumnName("LeaseUntilUtc")
                .HasColumnType("datetime2")
                .IsRequired(false);

            entity.Property(e => e.CreatedAtUtc)
                .HasColumnName("CreatedAtUtc")
                .HasColumnType("datetime2")
                .HasDefaultValueSql("SYSUTCDATETIME()")
                .ValueGeneratedOnAdd()
                .IsRequired();

            entity.Property(e => e.PublishedAtUtc)
                .HasColumnName("PublishedAtUtc")
                .HasColumnType("datetime2")
                .IsRequired(false);

            entity.Property(e => e.DeadLetteredAtUtc)
                .HasColumnName("DeadLetteredAtUtc")
                .HasColumnType("datetime2")
                .IsRequired(false);

            entity.Property(e => e.LastError)
                .HasColumnName("LastError")
                .HasColumnType("nvarchar(4000)")
                .HasMaxLength(4000)
                .IsRequired(false);

            entity.HasIndex(e => new { e.OutboxMessageId, e.TransportName, e.Destination })
                .IsUnique()
                .HasDatabaseName("UX_OutboxDeliveries_Message_Transport_Destination");

            entity.HasIndex(e => new { e.NextAttemptAtUtc, e.CreatedAtUtc })
                .HasDatabaseName("IX_OutboxDeliveries_Claim")
                .HasFilter("[Status] < 2");

            entity.HasIndex(e => new { e.Status, e.PublishedAtUtc })
                .HasDatabaseName("IX_OutboxDeliveries_Cleanup");
        });

        return modelBuilder;
    }

    /// <summary>
    /// Maps <see cref="InboxMessage"/> using the specified relational <paramref name="dialect"/>.
    /// </summary>
    /// <param name="modelBuilder">The EF Core model builder.</param>
    /// <param name="dialect">The target database dialect.</param>
    /// <param name="schema">The database schema name. Defaults to <c>"messaging"</c>.</param>
    /// <param name="excludeFromMigrations">
    /// When <see langword="true"/> (default for business module DbContexts), excludes the shared table from module migrations.
    /// </param>
    /// <returns>The <paramref name="modelBuilder"/> for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="modelBuilder"/> or <paramref name="schema"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="dialect"/> is not a defined <see cref="AsterStoreDialect"/> value.</exception>
    [SuppressMessage("Microsoft.Design", "RS0026:Do not add multiple overloads with optional parameters", Justification = "Dialect overload with optional schema and excludeFromMigrations is frozen in tech-design-p10 §1.5.")]
    public static ModelBuilder ConfigureAsterInboxEntities(
        this ModelBuilder modelBuilder,
        AsterStoreDialect dialect,
        string schema = "messaging",
        bool excludeFromMigrations = true)
    {
        throw new NotImplementedException("Planned: w3-postgres");
    }

    /// <summary>
    /// Maps <see cref="InboxMessage"/> to the shared messaging inbox table with explicit column names,
    /// types, lengths, composite primary key <c>PK_InboxMessages</c>, and cleanup index.
    /// </summary>
    /// <param name="modelBuilder">The EF Core model builder.</param>
    /// <param name="schema">The database schema name. Defaults to <c>"messaging"</c>.</param>
    /// <param name="excludeFromMigrations">
    /// When <see langword="true"/> (default for business module DbContexts), excludes the shared table from module migrations.
    /// </param>
    /// <returns>The <paramref name="modelBuilder"/> for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="modelBuilder"/> or <paramref name="schema"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="schema"/> does not match <c>\A[A-Za-z_][A-Za-z0-9_]{0,127}\z</c>.</exception>
    public static ModelBuilder ConfigureAsterInboxEntities(
        this ModelBuilder modelBuilder,
        string schema = "messaging",
        bool excludeFromMigrations = true)
    {
        ArgumentNullException.ThrowIfNull(modelBuilder);
        PersistenceSchemaValidation.ValidateSchema(schema, nameof(schema));

        modelBuilder.Entity<InboxMessage>(entity =>
        {
            entity.ToTable("InboxMessages", schema, tb =>
            {
                if (excludeFromMigrations)
                {
                    tb.ExcludeFromMigrations();
                }
            });

            entity.HasKey(e => new { e.ConsumerName, e.TransportName, e.MessageId })
                .HasName(PersistenceSchemaValidation.InboxPrimaryKeyName);

            entity.Property(e => e.ConsumerName)
                .HasColumnName("ConsumerName")
                .HasColumnType("nvarchar(200)")
                .HasMaxLength(200)
                .IsRequired();

            entity.Property(e => e.TransportName)
                .HasColumnName("TransportName")
                .HasColumnType("nvarchar(128)")
                .HasMaxLength(128)
                .IsRequired();

            entity.Property(e => e.MessageId)
                .HasColumnName("MessageId")
                .HasColumnType("nvarchar(128)")
                .HasMaxLength(128)
                .IsRequired();

            entity.Property(e => e.MessageType)
                .HasColumnName("MessageType")
                .HasColumnType("nvarchar(256)")
                .HasMaxLength(256)
                .IsRequired();

            entity.Property(e => e.ProcessedAtUtc)
                .HasColumnName("ProcessedAtUtc")
                .HasColumnType("datetime2")
                .IsRequired();

            entity.HasIndex(e => e.ProcessedAtUtc)
                .HasDatabaseName("IX_InboxMessages_ProcessedAtUtc");
        });

        return modelBuilder;
    }

    /// <summary>
    /// Maps <see cref="SagaStateEntity"/> using the specified relational <paramref name="dialect"/>.
    /// </summary>
    /// <param name="modelBuilder">The EF Core model builder.</param>
    /// <param name="dialect">The target database dialect.</param>
    /// <param name="schema">The database schema name. Defaults to <c>"messaging"</c>.</param>
    /// <param name="excludeFromMigrations">
    /// When <see langword="true"/> (default for business module DbContexts), excludes the shared table from module migrations.
    /// </param>
    /// <returns>The <paramref name="modelBuilder"/> for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="modelBuilder"/> or <paramref name="schema"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="dialect"/> is not a defined <see cref="AsterStoreDialect"/> value.</exception>
    [SuppressMessage("Microsoft.Design", "RS0026:Do not add multiple overloads with optional parameters", Justification = "Dialect overload with optional schema and excludeFromMigrations is frozen in tech-design-p10 §1.5.")]
    public static ModelBuilder ConfigureAsterSagaEntities(
        this ModelBuilder modelBuilder,
        AsterStoreDialect dialect,
        string schema = "messaging",
        bool excludeFromMigrations = true)
    {
        throw new NotImplementedException("Planned: w3-postgres");
    }

    /// <summary>
    /// Maps <see cref="SagaStateEntity"/> to the shared <c>SagaStates</c> table with composite primary key,
    /// rowversion concurrency token, and completed-saga cleanup index.
    /// </summary>
    /// <param name="modelBuilder">The EF Core model builder.</param>
    /// <param name="schema">The database schema name. Defaults to <c>"messaging"</c>.</param>
    /// <param name="excludeFromMigrations">
    /// When <see langword="true"/> (default for business module DbContexts), excludes the shared table from module migrations.
    /// </param>
    /// <returns>The <paramref name="modelBuilder"/> for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="modelBuilder"/> or <paramref name="schema"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="schema"/> does not match <c>\A[A-Za-z_][A-Za-z0-9_]{0,127}\z</c>.</exception>
    public static ModelBuilder ConfigureAsterSagaEntities(
        this ModelBuilder modelBuilder,
        string schema = "messaging",
        bool excludeFromMigrations = true) =>
        SagaEntityConfiguration.Configure(modelBuilder, schema, excludeFromMigrations);
}
