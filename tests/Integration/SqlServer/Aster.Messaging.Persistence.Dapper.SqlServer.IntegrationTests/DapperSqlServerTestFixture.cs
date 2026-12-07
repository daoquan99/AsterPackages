using System.Data;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Testcontainers.MsSql;

namespace Aster.Messaging.Persistence.Dapper.SqlServer.IntegrationTests;

[CollectionDefinition(DapperSqlServerTestGroup.Name)]
public sealed class DapperSqlServerTestGroup : ICollectionFixture<DapperSqlServerContainerFixture>
{
    public const string Name = "DapperSqlServer";
}

public sealed class DapperSqlServerContainerFixture : IAsyncLifetime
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

        await ProbeReadyAsync(MasterConnectionString, cts.Token);
    }

    public async Task DisposeAsync()
    {
        if (_container is not null)
        {
            await _container.DisposeAsync();
        }
    }

    public async Task<DapperSqlServerTestDatabase> CreateDatabaseAsync(
        bool initializeDapperSchema = true,
        bool migrateEfSchema = false,
        bool enableRcsi = false,
        string schema = "messaging",
        CancellationToken ct = default)
    {
        var dbName = $"aster_dapper_{Guid.NewGuid():N}";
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

        if (migrateEfSchema)
        {
            var services = new ServiceCollection();
            services.AddAsterSqlServerMessagingSchema(dbConnectionString);
            await using var sp = services.BuildServiceProvider();
            await AsterSqlServerMessagingSchemaMigrator.MigrateAsync(sp, ct);
        }
        else if (initializeDapperSchema)
        {
            var services = new ServiceCollection();
            services.AddLogging();
            services.AddAsterDapperSqlServer(dbConnectionString, o => o.Schema = schema);
            await using var sp = services.BuildServiceProvider();
            var initializer = sp.GetRequiredService<IDapperMessagingSchemaInitializer>();
            await initializer.EnsureSchemaAsync(ct);
        }

        return new DapperSqlServerTestDatabase(dbName, dbConnectionString, MasterConnectionString);
    }

    private static async Task ProbeReadyAsync(string connectionString, CancellationToken ct)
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

public sealed class DapperSqlServerTestDatabase(string databaseName, string connectionString, string masterConnectionString) : IAsyncDisposable
{
    public string DatabaseName { get; } = databaseName;
    public string ConnectionString { get; } = connectionString;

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
            """, ct);
    }

    public async Task MakeDueNowAsync(Guid deliveryId, string schema = "messaging", CancellationToken ct = default)
    {
        await using var conn = new SqlConnection(ConnectionString);
        await conn.OpenAsync(ct);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = $"""
            UPDATE [{schema}].[OutboxDeliveries]
            SET NextAttemptAtUtc = DATEADD(second, -5, SYSUTCDATETIME())
            WHERE Id = @id;
            """;
        cmd.Parameters.Add("@id", SqlDbType.UniqueIdentifier).Value = deliveryId;
        await cmd.ExecuteNonQueryAsync(ct);
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            SqlConnection.ClearAllPools();
            await using var conn = new SqlConnection(masterConnectionString);
            await conn.OpenAsync();
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = $"""
                IF DB_ID(N'{DatabaseName}') IS NOT NULL
                BEGIN
                    ALTER DATABASE [{DatabaseName}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE;
                    DROP DATABASE [{DatabaseName}];
                END;
                """;
            await cmd.ExecuteNonQueryAsync();
        }
        catch
        {
            // Best-effort DB cleanup on test teardown.
        }
    }
}

public sealed class DapperInteropOrdersDbContext(DbContextOptions<DapperInteropOrdersDbContext> options)
    : DbContext(options)
{
    public DbSet<DapperInteropOrderRecord> Orders => Set<DapperInteropOrderRecord>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<DapperInteropOrderRecord>(b =>
        {
            b.ToTable("OrderRecords", "orders", tb => tb.ExcludeFromMigrations());
            b.HasKey(o => o.Id);
            b.Property(o => o.OrderNumber).HasMaxLength(100).IsRequired();
            b.Property(o => o.Amount).HasColumnType("decimal(18,2)");
        });

        modelBuilder.ConfigureAsterOutboxEntities(excludeFromMigrations: true);
        modelBuilder.ConfigureAsterInboxEntities(excludeFromMigrations: true);
        modelBuilder.ConfigureAsterSagaEntities(excludeFromMigrations: true);
    }
}

public sealed class DapperInteropOrderRecord
{
    public Guid Id { get; set; }
    public string OrderNumber { get; set; } = string.Empty;
    public decimal Amount { get; set; }
}
