using System.Collections.Concurrent;
using System.Data;
using Aster.Messaging;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Testcontainers.MsSql;

namespace Aster.Messaging.Persistence.SqlServer.IntegrationTests;

[CollectionDefinition(SqlServerTestGroup.Name)]
public sealed class SqlServerTestGroup : ICollectionFixture<SqlServerContainerFixture>
{
    public const string Name = "SqlServer";
}

public sealed class SqlServerContainerFixture : IAsyncLifetime
{
    public const string SqlServerImage = "mcr.microsoft.com/mssql/server:2022-CU20-ubuntu-22.04";

    private static readonly TimeSpan StartupTimeout = TimeSpan.FromMinutes(3);

    private MsSqlContainer? _container;

    public string MasterConnectionString { get; private set; } = string.Empty;

    public async Task InitializeAsync()
    {
        using var cts = new CancellationTokenSource(StartupTimeout);

        _container = new MsSqlBuilder(SqlServerImage)
            .WithPassword("AsterTest!Passw0rd2026")
            .Build();

        await _container.StartAsync(cts.Token);
        MasterConnectionString = _container.GetConnectionString();

        await ProbeSqlReadyAsync(MasterConnectionString, cts.Token);
    }

    public async Task DisposeAsync()
    {
        if (_container is not null)
        {
            await _container.DisposeAsync();
        }
    }

    public async Task<TestDatabase> CreateDatabaseAsync(bool migrateMessagingSchema = true, bool enableRcsi = false, CancellationToken ct = default)
    {
        var dbName = $"aster_{Guid.NewGuid():N}";
        await using (var masterConn = new SqlConnection(MasterConnectionString))
        {
            await masterConn.OpenAsync(ct);
            await using var cmd = masterConn.CreateCommand();
            cmd.CommandText = $"CREATE DATABASE [{dbName}];";
            await cmd.ExecuteNonQueryAsync(ct);

            if (enableRcsi)
            {
                cmd.CommandText = $"ALTER DATABASE [{dbName}] SET READ_COMMITTED_SNAPSHOT ON;";
                await cmd.ExecuteNonQueryAsync(ct);
            }
        }

        var builder = new SqlConnectionStringBuilder(MasterConnectionString)
        {
            InitialCatalog = dbName,
        };
        var dbConnectionString = builder.ConnectionString;

        if (migrateMessagingSchema)
        {
            var services = new ServiceCollection();
            services.AddAsterSqlServerMessagingSchema(dbConnectionString);
            await using var sp = services.BuildServiceProvider();
            await AsterSqlServerMessagingSchemaMigrator.MigrateAsync(sp, ct);
        }

        return new TestDatabase(dbName, dbConnectionString, MasterConnectionString);
    }

    private static async Task ProbeSqlReadyAsync(string connectionString, CancellationToken ct)
    {
        while (true)
        {
            ct.ThrowIfCancellationRequested();
            try
            {
                await using var conn = new SqlConnection(connectionString);
                await conn.OpenAsync(ct);
                await using var cmd = conn.CreateCommand();
                cmd.CommandText = "SELECT 1;";
                _ = await cmd.ExecuteScalarAsync(ct);
                return;
            }
            catch (SqlException) when (!ct.IsCancellationRequested)
            {
                await Task.Delay(250, ct);
            }
        }
    }
}

public sealed class TestDatabase : IAsyncDisposable
{
    private readonly string _masterConnectionString;

    public TestDatabase(string databaseName, string connectionString, string masterConnectionString)
    {
        DatabaseName = databaseName;
        ConnectionString = connectionString;
        _masterConnectionString = masterConnectionString;
    }

    public string DatabaseName { get; }

    public string ConnectionString { get; }

    public async Task ExecuteSqlAsync(string sql, CancellationToken ct = default)
    {
        await using var conn = new SqlConnection(ConnectionString);
        await conn.OpenAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        cmd.CommandTimeout = 60;
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task<T?> QueryScalarAsync<T>(string sql, CancellationToken ct = default)
    {
        await using var conn = new SqlConnection(ConnectionString);
        await conn.OpenAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        var result = await cmd.ExecuteScalarAsync(ct);
        if (result is null || result is DBNull)
        {
            return default;
        }

        return (T)Convert.ChangeType(result, typeof(T), System.Globalization.CultureInfo.InvariantCulture);
    }

    public async Task ExpireLeaseAsync(Guid deliveryId, int secondsInPast = 60, CancellationToken ct = default)
    {
        await using var conn = new SqlConnection(ConnectionString);
        await conn.OpenAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            UPDATE [messaging].[OutboxDeliveries]
            SET LeaseUntilUtc = DATEADD(second, -@sec, SYSUTCDATETIME()),
                NextAttemptAtUtc = DATEADD(second, -@sec, SYSUTCDATETIME())
            WHERE Id = @id;
            """;
        cmd.Parameters.Add("@id", SqlDbType.UniqueIdentifier).Value = deliveryId;
        cmd.Parameters.Add("@sec", SqlDbType.Int).Value = secondsInPast;
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task MakeDueNowAsync(Guid deliveryId, CancellationToken ct = default)
    {
        await using var conn = new SqlConnection(ConnectionString);
        await conn.OpenAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            UPDATE [messaging].[OutboxDeliveries]
            SET NextAttemptAtUtc = DATEADD(second, -5, SYSUTCDATETIME())
            WHERE Id = @id;
            """;
        cmd.Parameters.Add("@id", SqlDbType.UniqueIdentifier).Value = deliveryId;
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async Task EnsureBusinessTablesAsync(CancellationToken ct = default)
    {
        await ExecuteSqlAsync("""
            IF SCHEMA_ID(N'orders') IS NULL EXEC(N'CREATE SCHEMA [orders]');
            IF OBJECT_ID(N'[orders].[OrderRecords]', N'U') IS NULL
            CREATE TABLE [orders].[OrderRecords] (
                [Id] uniqueidentifier NOT NULL CONSTRAINT [PK_OrderRecords] PRIMARY KEY,
                [OrderNumber] nvarchar(100) NOT NULL,
                [Amount] decimal(18,2) NOT NULL,
                CONSTRAINT [UQ_OrderRecords_OrderNumber] UNIQUE ([OrderNumber])
            );

            IF SCHEMA_ID(N'inventory') IS NULL EXEC(N'CREATE SCHEMA [inventory]');
            IF OBJECT_ID(N'[inventory].[StockReservations]', N'U') IS NULL
            CREATE TABLE [inventory].[StockReservations] (
                [Id] uniqueidentifier NOT NULL CONSTRAINT [PK_StockReservations] PRIMARY KEY,
                [OrderNumber] nvarchar(100) NOT NULL,
                [Quantity] int NOT NULL,
                CONSTRAINT [UQ_StockReservations_OrderNumber] UNIQUE ([OrderNumber])
            );
            """, ct);
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            SqlConnection.ClearAllPools();
            await using var conn = new SqlConnection(_masterConnectionString);
            await conn.OpenAsync();
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = $"""
                IF DB_ID(N'{DatabaseName}') IS NOT NULL
                BEGIN
                    ALTER DATABASE [{DatabaseName}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE;
                    DROP DATABASE [{DatabaseName}];
                END
                """;
            await cmd.ExecuteNonQueryAsync();
        }
        catch (SqlException)
        {
            // Best-effort drop during test teardown.
        }
    }
}

[AsterMessage("orders.order-created", 1)]
public sealed record OrderCreatedEvent(Guid OrderId, string OrderNumber, decimal Amount);

[AsterMessage("inventory.stock-reserved", 1)]
public sealed record StockReservedEvent(Guid OrderId, string OrderNumber);

public sealed class OrderRecord
{
    public Guid Id { get; set; }

    public string OrderNumber { get; set; } = string.Empty;

    public decimal Amount { get; set; }
}

public sealed class StockReservation
{
    public Guid Id { get; set; }

    public string OrderNumber { get; set; } = string.Empty;

    public int Quantity { get; set; }
}

public sealed class OrdersDbContext(DbContextOptions<OrdersDbContext> options) : DbContext(options)
{
    public DbSet<OrderRecord> Orders => Set<OrderRecord>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<OrderRecord>(e =>
        {
            e.ToTable("OrderRecords", "orders");
            e.HasKey(x => x.Id);
            e.Property(x => x.OrderNumber).HasMaxLength(100).IsRequired();
            e.Property(x => x.Amount).HasColumnType("decimal(18,2)");
            e.HasIndex(x => x.OrderNumber).IsUnique().HasDatabaseName("UQ_OrderRecords_OrderNumber");
        });

        modelBuilder.ConfigureAsterOutboxEntities(excludeFromMigrations: true);
        modelBuilder.ConfigureAsterInboxEntities(excludeFromMigrations: true);
    }
}

public sealed class InventoryDbContext(DbContextOptions<InventoryDbContext> options) : DbContext(options)
{
    public DbSet<StockReservation> Reservations => Set<StockReservation>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<StockReservation>(e =>
        {
            e.ToTable("StockReservations", "inventory");
            e.HasKey(x => x.Id);
            e.Property(x => x.OrderNumber).HasMaxLength(100).IsRequired();
            e.HasIndex(x => x.OrderNumber).IsUnique().HasDatabaseName("UQ_StockReservations_OrderNumber");
        });

        modelBuilder.ConfigureAsterOutboxEntities(excludeFromMigrations: true);
        modelBuilder.ConfigureAsterInboxEntities(excludeFromMigrations: true);
    }
}

public sealed class UnmappedDbContext(DbContextOptions<UnmappedDbContext> options) : DbContext(options)
{
    public DbSet<OrderRecord> Orders => Set<OrderRecord>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<OrderRecord>(e =>
        {
            e.ToTable("OrderRecords", "orders");
            e.HasKey(x => x.Id);
        });
    }
}

public sealed class CustomSchemaDbContext(DbContextOptions<CustomSchemaDbContext> options) : DbContext(options)
{
    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.ConfigureAsterOutboxEntities(schema: "custom_msg", excludeFromMigrations: true);
        modelBuilder.ConfigureAsterInboxEntities(schema: "custom_msg", excludeFromMigrations: true);
    }
}

public sealed class CapturingLoggerProvider : ILoggerProvider
{
    private readonly ConcurrentQueue<string> _messages = new();
    private readonly ConcurrentQueue<(LogLevel Level, EventId EventId, string Message)> _entries = new();

    public IReadOnlyCollection<string> Messages => _messages.ToArray();

    public IReadOnlyCollection<(LogLevel Level, EventId EventId, string Message)> Entries => _entries.ToArray();

    public ILogger CreateLogger(string categoryName) => new CapturingLogger(_messages, _entries);

    public void Dispose()
    {
    }

    private sealed class CapturingLogger(
        ConcurrentQueue<string> messages,
        ConcurrentQueue<(LogLevel Level, EventId EventId, string Message)> entries) : ILogger
    {
        public IDisposable? BeginScope<TState>(TState state)
            where TState : notnull => null;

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
