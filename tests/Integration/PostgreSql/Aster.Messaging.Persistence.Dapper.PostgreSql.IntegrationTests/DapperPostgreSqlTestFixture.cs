using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.PostgreSql;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using Testcontainers.PostgreSql;

namespace Aster.Messaging.Persistence.Dapper.PostgreSql.IntegrationTests;

[CollectionDefinition(DapperPostgreSqlTestGroup.Name)]
public sealed class DapperPostgreSqlTestGroup : ICollectionFixture<DapperPostgreSqlContainerFixture>
{
    public const string Name = "DapperPostgreSql";
}

public sealed class DapperPostgreSqlContainerFixture : IAsyncLifetime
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

    public async Task<DapperPostgreSqlTestDatabase> CreateDatabaseAsync(
        bool initializeDapperSchema = true,
        bool migrateEfSchema = false,
        bool includeErrorDetailFalse = true,
        string schema = "messaging",
        CancellationToken ct = default)
    {
        var dbName = $"aster_dapper_{Guid.NewGuid():N}";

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
        var safeConnStr = new NpgsqlConnectionStringBuilder(dbConnectionString)
        {
            IncludeErrorDetail = false,
        }.ConnectionString;

        if (migrateEfSchema)
        {
            var services = new ServiceCollection();
            services.AddAsterPostgreSqlMessagingSchema(safeConnStr);
            await using var sp = services.BuildServiceProvider();
            await AsterPostgreSqlMessagingSchemaMigrator.MigrateAsync(sp, ct);
        }
        else if (initializeDapperSchema)
        {
            var services = new ServiceCollection();
            services.AddLogging();
            services.AddAsterDapperPostgreSql(safeConnStr, o => o.Schema = schema);
            await using var sp = services.BuildServiceProvider();
            var initializer = sp.GetRequiredService<IDapperMessagingSchemaInitializer>();
            await initializer.EnsureSchemaAsync(ct);
        }

        return new DapperPostgreSqlTestDatabase(dbName, dbConnectionString, AdminConnectionString);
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
            catch (NpgsqlException) when (!ct.IsCancellationRequested)
            {
                await Task.Delay(200, ct);
            }
        }
    }
}

public sealed class DapperPostgreSqlTestDatabase(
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

        return (T)Convert.ChangeType(result, typeof(T), System.Globalization.CultureInfo.InvariantCulture);
    }

    public async Task EnsureBusinessTablesAsync(CancellationToken ct = default)
    {
        await ExecuteSqlAsync("""
            CREATE SCHEMA IF NOT EXISTS "orders";
            CREATE TABLE IF NOT EXISTS "orders"."OrderRecords" (
                "Id" uuid NOT NULL,
                "OrderNumber" varchar(100) NOT NULL,
                "Amount" numeric(18,2) NOT NULL,
                CONSTRAINT "PK_OrderRecords" PRIMARY KEY ("Id"),
                CONSTRAINT "UQ_OrderRecords_OrderNumber" UNIQUE ("OrderNumber")
            );
            """, ct);
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            NpgsqlConnection.ClearAllPools();
            await using var conn = new NpgsqlConnection(adminConnectionString);
            await conn.OpenAsync();
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = $"""
                SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '{DatabaseName}' AND pid <> pg_backend_pid();
                DROP DATABASE IF EXISTS "{DatabaseName}";
                """;
            await cmd.ExecuteNonQueryAsync();
        }
        catch
        {
            // Best-effort DB cleanup on test teardown.
        }
    }
}

public sealed class DapperPgInteropOrdersDbContext(DbContextOptions<DapperPgInteropOrdersDbContext> options)
    : DbContext(options)
{
    public DbSet<DapperPgInteropOrderRecord> Orders => Set<DapperPgInteropOrderRecord>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<DapperPgInteropOrderRecord>(b =>
        {
            b.ToTable("OrderRecords", "orders", tb => tb.ExcludeFromMigrations());
            b.HasKey(o => o.Id);
            b.Property(o => o.OrderNumber).HasMaxLength(100).IsRequired();
            b.Property(o => o.Amount).HasColumnType("numeric(18,2)");
        });

        modelBuilder.ConfigureAsterOutboxEntities(AsterStoreDialect.PostgreSql, excludeFromMigrations: true);
        modelBuilder.ConfigureAsterInboxEntities(AsterStoreDialect.PostgreSql, excludeFromMigrations: true);
        modelBuilder.ConfigureAsterSagaEntities(AsterStoreDialect.PostgreSql, excludeFromMigrations: true);
    }
}

public sealed class DapperPgInteropOrderRecord
{
    public Guid Id { get; set; }
    public string OrderNumber { get; set; } = string.Empty;
    public decimal Amount { get; set; }
}
