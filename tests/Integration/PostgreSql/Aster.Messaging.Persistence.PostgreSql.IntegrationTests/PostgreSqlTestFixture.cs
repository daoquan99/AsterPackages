using System.Collections.Concurrent;
using System.Globalization;
using Aster.Messaging;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.PostgreSql;
using Aster.Messaging.Sagas;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Npgsql;
using NpgsqlTypes;
using Testcontainers.PostgreSql;

namespace Aster.Messaging.Persistence.PostgreSql.IntegrationTests;

[CollectionDefinition(PostgreSqlTestGroup.Name)]
public sealed class PostgreSqlTestGroup : ICollectionFixture<PostgreSqlContainerFixture>
{
    public const string Name = "PostgreSql";
}

public sealed class PostgreSqlContainerFixture : IAsyncLifetime
{
    public const string PostgreSqlImage = "postgres:17-alpine";

    private static readonly TimeSpan StartupTimeout = TimeSpan.FromMinutes(3);

    private PostgreSqlContainer? _container;

    public string AdminConnectionString { get; private set; } = string.Empty;

    public async Task InitializeAsync()
    {
        using var cts = new CancellationTokenSource(StartupTimeout);

        _container = new PostgreSqlBuilder(PostgreSqlImage)
            .WithUsername("postgres")
            .WithPassword("AsterPg!Passw0rd2026")
            .WithDatabase("postgres")
            .Build();

        await _container.StartAsync(cts.Token);

        var builder = new NpgsqlConnectionStringBuilder(_container.GetConnectionString())
        {
            IncludeErrorDetail = false,
            Pooling = true,
        };
        AdminConnectionString = builder.ConnectionString;

        await ProbeReadyAsync(AdminConnectionString, cts.Token);
    }

    public async Task DisposeAsync()
    {
        if (_container is not null)
        {
            await _container.DisposeAsync();
        }
    }

    public async Task<PostgreSqlTestDatabase> CreateDatabaseAsync(
        bool migrateMessagingSchema = true,
        bool includeErrorDetailFalse = true,
        CancellationToken ct = default)
    {
        var dbName = $"aster_{Guid.NewGuid():N}";

        await using (var adminConn = new NpgsqlConnection(AdminConnectionString))
        {
            await adminConn.OpenAsync(ct);
            await using var cmd = adminConn.CreateCommand();
            cmd.CommandText = $"CREATE DATABASE \"{dbName}\";";
            await cmd.ExecuteNonQueryAsync(ct);
        }

        var builder = new NpgsqlConnectionStringBuilder(AdminConnectionString)
        {
            Database = dbName,
        };

        if (includeErrorDetailFalse)
        {
            builder.IncludeErrorDetail = false;
        }
        else
        {
            builder.Remove("Include Error Detail");
        }

        var dbConnectionString = builder.ConnectionString;

        if (migrateMessagingSchema)
        {
            var safeConnStr = new NpgsqlConnectionStringBuilder(dbConnectionString)
            {
                IncludeErrorDetail = false,
            }.ConnectionString;

            var services = new ServiceCollection();
            services.AddAsterPostgreSqlMessagingSchema(safeConnStr);
            await using var sp = services.BuildServiceProvider();
            await AsterPostgreSqlMessagingSchemaMigrator.MigrateAsync(sp, ct);
        }

        return new PostgreSqlTestDatabase(dbName, dbConnectionString, AdminConnectionString);
    }

    private static async Task ProbeReadyAsync(string connectionString, CancellationToken ct)
    {
        while (true)
        {
            ct.ThrowIfCancellationRequested();
            try
            {
                await using var conn = new NpgsqlConnection(connectionString);
                await conn.OpenAsync(ct);
                await using var cmd = conn.CreateCommand();
                cmd.CommandText = "SELECT 1;";
                _ = await cmd.ExecuteScalarAsync(ct);
                return;
            }
            catch (PostgresException) when (!ct.IsCancellationRequested)
            {
                await Task.Delay(200, ct);
            }
            catch (NpgsqlException) when (!ct.IsCancellationRequested)
            {
                await Task.Delay(200, ct);
            }
        }
    }
}

public sealed class PostgreSqlTestDatabase(
    string databaseName,
    string connectionString,
    string adminConnectionString) : IAsyncDisposable
{
    public string DatabaseName { get; } = databaseName;

    public string ConnectionString { get; } = connectionString;

    public async Task ExecuteSqlAsync(string sql, CancellationToken ct = default)
    {
        await using var conn = new NpgsqlConnection(ConnectionString);
        await conn.OpenAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        cmd.CommandTimeout = 60;
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task<T?> QueryScalarAsync<T>(string sql, CancellationToken ct = default)
    {
        await using var conn = new NpgsqlConnection(ConnectionString);
        await conn.OpenAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        var result = await cmd.ExecuteScalarAsync(ct);
        if (result is null || result is DBNull)
        {
            return default;
        }

        return (T)Convert.ChangeType(result, typeof(T), CultureInfo.InvariantCulture);
    }

    public async Task EnsureBusinessTablesAsync(CancellationToken ct = default)
    {
        await ExecuteSqlAsync("""
            CREATE SCHEMA IF NOT EXISTS "orders";
            CREATE SCHEMA IF NOT EXISTS "inventory";

            CREATE TABLE IF NOT EXISTS "orders"."OrderRecords" (
                "Id" uuid NOT NULL CONSTRAINT "PK_OrderRecords" PRIMARY KEY,
                "OrderNumber" varchar(100) NOT NULL,
                "Amount" numeric(18,2) NOT NULL,
                "CreatedAtUtc" timestamptz NOT NULL DEFAULT now()
            );

            CREATE UNIQUE INDEX IF NOT EXISTS "UQ_OrderRecords_OrderNumber"
                ON "orders"."OrderRecords" ("OrderNumber");

            CREATE TABLE IF NOT EXISTS "inventory"."StockReservations" (
                "Id" uuid NOT NULL CONSTRAINT "PK_StockReservations" PRIMARY KEY,
                "OrderNumber" varchar(100) NOT NULL,
                "CreatedAtUtc" timestamptz NOT NULL DEFAULT now()
            );

            CREATE UNIQUE INDEX IF NOT EXISTS "UQ_StockReservations_OrderNumber"
                ON "inventory"."StockReservations" ("OrderNumber");
            """, ct);
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            NpgsqlConnection.ClearAllPools();
            await using var conn = new NpgsqlConnection(adminConnectionString);
            await conn.OpenAsync();
            await using var terminateCmd = conn.CreateCommand();
            terminateCmd.CommandText = """
                SELECT pg_terminate_backend(pid)
                FROM pg_stat_activity
                WHERE datname = @db AND pid <> pg_backend_pid();
                """;
            terminateCmd.Parameters.Add("@db", NpgsqlDbType.Varchar, 63).Value = DatabaseName;
            await terminateCmd.ExecuteNonQueryAsync();

            await using var dropCmd = conn.CreateCommand();
            dropCmd.CommandText = $"DROP DATABASE IF EXISTS \"{DatabaseName}\";";
            await dropCmd.ExecuteNonQueryAsync();
        }
        catch
        {
            // Best-effort cleanup at test teardown.
        }
    }
}

public sealed class PgOrderRecord
{
    public Guid Id { get; set; }
    public string OrderNumber { get; set; } = string.Empty;
    public decimal Amount { get; set; }
    public DateTime CreatedAtUtc { get; set; }
}

public sealed class PgStockReservation
{
    public Guid Id { get; set; }
    public string OrderNumber { get; set; } = string.Empty;
    public DateTime CreatedAtUtc { get; set; }
}

public sealed class PgOrdersDbContext(DbContextOptions<PgOrdersDbContext> options) : DbContext(options)
{
    public DbSet<PgOrderRecord> Orders => Set<PgOrderRecord>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<PgOrderRecord>(e =>
        {
            e.ToTable("OrderRecords", "orders");
            e.HasKey(x => x.Id);
            e.Property(x => x.OrderNumber).HasColumnType("varchar(100)").HasMaxLength(100).IsRequired();
            e.Property(x => x.Amount).HasColumnType("numeric(18,2)");
            e.Property(x => x.CreatedAtUtc).HasColumnType("timestamptz").HasDefaultValueSql("now()");
            e.HasIndex(x => x.OrderNumber).IsUnique().HasDatabaseName("UQ_OrderRecords_OrderNumber");
        });

        modelBuilder.ConfigureAsterOutboxEntities(AsterStoreDialect.PostgreSql, excludeFromMigrations: true);
        modelBuilder.ConfigureAsterInboxEntities(AsterStoreDialect.PostgreSql, excludeFromMigrations: true);
        modelBuilder.ConfigureAsterSagaEntities(AsterStoreDialect.PostgreSql, excludeFromMigrations: true);
    }
}

public sealed class PgInventoryDbContext(DbContextOptions<PgInventoryDbContext> options) : DbContext(options)
{
    public DbSet<PgStockReservation> Reservations => Set<PgStockReservation>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<PgStockReservation>(e =>
        {
            e.ToTable("StockReservations", "inventory");
            e.HasKey(x => x.Id);
            e.Property(x => x.OrderNumber).HasColumnType("varchar(100)").HasMaxLength(100).IsRequired();
            e.Property(x => x.CreatedAtUtc).HasColumnType("timestamptz").HasDefaultValueSql("now()");
            e.HasIndex(x => x.OrderNumber).IsUnique().HasDatabaseName("UQ_StockReservations_OrderNumber");
        });

        modelBuilder.ConfigureAsterOutboxEntities(AsterStoreDialect.PostgreSql, excludeFromMigrations: true);
        modelBuilder.ConfigureAsterInboxEntities(AsterStoreDialect.PostgreSql, excludeFromMigrations: true);
        modelBuilder.ConfigureAsterSagaEntities(AsterStoreDialect.PostgreSql, excludeFromMigrations: true);
    }
}

public sealed class PgLegacyDialectDbContext(DbContextOptions<PgLegacyDialectDbContext> options) : DbContext(options)
{
    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        // Intentionally uses SQL Server / legacy dialect to test fail-fast dialect validation (R10-10).
        modelBuilder.ConfigureAsterOutboxEntities(excludeFromMigrations: true);
        modelBuilder.ConfigureAsterInboxEntities(excludeFromMigrations: true);
        modelBuilder.ConfigureAsterSagaEntities(excludeFromMigrations: true);
    }
}

public sealed class PgLegacySagaOnlyDbContext(DbContextOptions<PgLegacySagaOnlyDbContext> options) : DbContext(options)
{
    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.ConfigureAsterSagaEntities(excludeFromMigrations: true);
    }
}

public sealed class PgCapturingLoggerProvider : ILoggerProvider
{
    private readonly ConcurrentQueue<string> _messages = new();
    private readonly ConcurrentQueue<(LogLevel Level, EventId EventId, string Message)> _entries = new();

    public IReadOnlyCollection<string> Messages => _messages.ToArray();

    public IReadOnlyCollection<(LogLevel Level, EventId EventId, string Message)> Entries => _entries.ToArray();

    public ILogger CreateLogger(string categoryName) => new PgCapturingLogger(_messages, _entries);

    public void Dispose()
    {
    }

    private sealed class PgCapturingLogger(
        ConcurrentQueue<string> messages,
        ConcurrentQueue<(LogLevel Level, EventId EventId, string Message)> entries) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
        public bool IsEnabled(LogLevel logLevel) => true;

        public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
        {
            var text = formatter(state, exception);
            if (exception is not null)
            {
                text += " | " + exception;
            }

            messages.Enqueue(text);
            entries.Enqueue((logLevel, eventId, text));
        }
    }
}
