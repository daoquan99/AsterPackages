using Aster.Messaging;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Aster.Messaging.Persistence.SqlServer.IntegrationTests;

[Collection(SqlServerTestGroup.Name)]
public sealed class MigrationAndSchemaTests(SqlServerContainerFixture fixture)
{
    [Fact]
    public async Task Migration_CreatesTablesIndexesConstraints()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await using var conn = new SqlConnection(db.ConnectionString);
        await conn.OpenAsync();

        // 1. Verify tables exist in [messaging] schema.
        var tables = await QueryStringsAsync(conn, """
            SELECT TABLE_NAME
            FROM INFORMATION_SCHEMA.TABLES
            WHERE TABLE_SCHEMA = 'messaging' AND TABLE_TYPE = 'BASE TABLE'
            ORDER BY TABLE_NAME;
            """);

        Assert.Contains("OutboxMessages", tables);
        Assert.Contains("OutboxDeliveries", tables);
        Assert.Contains("InboxMessages", tables);

        // 2. Verify key columns and types across all 3 tables.
        var columns = await QueryColumnsAsync(conn, "messaging");
        AssertColumn(columns, "OutboxMessages", "Id", "uniqueidentifier", null, "NO");
        AssertColumn(columns, "OutboxMessages", "MessageId", "nvarchar", 128, "NO");
        AssertColumn(columns, "OutboxMessages", "MessageType", "nvarchar", 256, "NO");
        AssertColumn(columns, "OutboxMessages", "SchemaVersion", "int", null, "NO");
        AssertColumn(columns, "OutboxMessages", "ContentType", "nvarchar", 128, "NO");
        AssertColumn(columns, "OutboxMessages", "Payload", "nvarchar", -1, "NO");
        AssertColumn(columns, "OutboxMessages", "Headers", "nvarchar", -1, "NO");
        AssertColumn(columns, "OutboxMessages", "CreatedAtUtc", "datetime2", null, "NO");
        AssertColumn(columns, "OutboxMessages", "CorrelationId", "nvarchar", 128, "YES");
        AssertColumn(columns, "OutboxMessages", "CausationId", "nvarchar", 128, "YES");
        AssertColumn(columns, "OutboxMessages", "TraceParent", "nvarchar", 256, "YES");
        AssertColumn(columns, "OutboxMessages", "TenantId", "nvarchar", 128, "YES");
        AssertColumn(columns, "OutboxMessages", "PartitionKey", "nvarchar", 256, "YES");

        AssertColumn(columns, "OutboxDeliveries", "Id", "uniqueidentifier", null, "NO");
        AssertColumn(columns, "OutboxDeliveries", "OutboxMessageId", "uniqueidentifier", null, "NO");
        AssertColumn(columns, "OutboxDeliveries", "TransportName", "nvarchar", 128, "NO");
        AssertColumn(columns, "OutboxDeliveries", "Destination", "nvarchar", 512, "NO");
        AssertColumn(columns, "OutboxDeliveries", "RoutingKey", "nvarchar", 256, "YES");
        AssertColumn(columns, "OutboxDeliveries", "Status", "tinyint", null, "NO");
        AssertColumn(columns, "OutboxDeliveries", "AttemptCount", "int", null, "NO");
        AssertColumn(columns, "OutboxDeliveries", "NextAttemptAtUtc", "datetime2", null, "NO");
        AssertColumn(columns, "OutboxDeliveries", "LeaseToken", "uniqueidentifier", null, "YES");
        AssertColumn(columns, "OutboxDeliveries", "LeaseUntilUtc", "datetime2", null, "YES");
        AssertColumn(columns, "OutboxDeliveries", "CreatedAtUtc", "datetime2", null, "NO");
        AssertColumn(columns, "OutboxDeliveries", "PublishedAtUtc", "datetime2", null, "YES");
        AssertColumn(columns, "OutboxDeliveries", "DeadLetteredAtUtc", "datetime2", null, "YES");
        AssertColumn(columns, "OutboxDeliveries", "LastError", "nvarchar", 4000, "YES");

        AssertColumn(columns, "InboxMessages", "ConsumerName", "nvarchar", 200, "NO");
        AssertColumn(columns, "InboxMessages", "TransportName", "nvarchar", 128, "NO");
        AssertColumn(columns, "InboxMessages", "MessageId", "nvarchar", 128, "NO");
        AssertColumn(columns, "InboxMessages", "MessageType", "nvarchar", 256, "NO");
        AssertColumn(columns, "InboxMessages", "ProcessedAtUtc", "datetime2", null, "NO");

        // 3. Verify defaults SYSUTCDATETIME() on OutboxDeliveries.CreatedAtUtc & NextAttemptAtUtc.
        var defaults = await QueryStringsAsync(conn, """
            SELECT c.name + '=' + dc.definition
            FROM sys.default_constraints dc
            INNER JOIN sys.columns c ON dc.parent_object_id = c.object_id AND dc.parent_column_id = c.column_id
            WHERE dc.parent_object_id = OBJECT_ID(N'[messaging].[OutboxDeliveries]');
            """);
        Assert.Contains(defaults, d => d.StartsWith("CreatedAtUtc=", StringComparison.Ordinal) && d.Contains("sysutcdatetime", StringComparison.OrdinalIgnoreCase));
        Assert.Contains(defaults, d => d.StartsWith("NextAttemptAtUtc=", StringComparison.Ordinal) && d.Contains("sysutcdatetime", StringComparison.OrdinalIgnoreCase));

        // 4. Verify PK_InboxMessages name and FK cascade.
        var pkName = await db.QueryScalarAsync<string>("""
            SELECT kc.name
            FROM sys.key_constraints kc
            WHERE kc.parent_object_id = OBJECT_ID(N'[messaging].[InboxMessages]') AND kc.type = 'PK';
            """);
        Assert.Equal("PK_InboxMessages", pkName);

        var fkDeleteAction = await db.QueryScalarAsync<string>("""
            SELECT fk.delete_referential_action_desc
            FROM sys.foreign_keys fk
            WHERE fk.parent_object_id = OBJECT_ID(N'[messaging].[OutboxDeliveries]')
              AND fk.referenced_object_id = OBJECT_ID(N'[messaging].[OutboxMessages]');
            """);
        Assert.Equal("CASCADE", fkDeleteAction);

        // 5. Verify indexes (filtered claim index with INCLUDE TransportName, unique indexes, cleanup indexes).
        var claimFilter = await db.QueryScalarAsync<string>("""
            SELECT i.filter_definition
            FROM sys.indexes i
            WHERE i.object_id = OBJECT_ID(N'[messaging].[OutboxDeliveries]')
              AND i.name = N'IX_OutboxDeliveries_Claim';
            """);
        Assert.Equal("([Status]<(2))", claimFilter);

        var includedCols = await QueryStringsAsync(conn, """
            SELECT c.name
            FROM sys.indexes i
            INNER JOIN sys.index_columns ic ON i.object_id = ic.object_id AND i.index_id = ic.index_id
            INNER JOIN sys.columns c ON ic.object_id = c.object_id AND ic.column_id = c.column_id
            WHERE i.object_id = OBJECT_ID(N'[messaging].[OutboxDeliveries]')
              AND i.name = N'IX_OutboxDeliveries_Claim'
              AND ic.is_included_column = 1;
            """);
        Assert.Equal(["TransportName"], includedCols);

        var uniqueIndexes = await QueryStringsAsync(conn, """
            SELECT i.name
            FROM sys.indexes i
            INNER JOIN sys.tables t ON i.object_id = t.object_id
            INNER JOIN sys.schemas s ON t.schema_id = s.schema_id
            WHERE s.name = 'messaging' AND i.is_unique = 1 AND i.is_primary_key = 0
            ORDER BY i.name;
            """);
        Assert.Contains("UX_OutboxMessages_MessageId", uniqueIndexes);
        Assert.Contains("UX_OutboxDeliveries_Message_Transport_Destination", uniqueIndexes);

        var allIndexes = await QueryStringsAsync(conn, """
            SELECT i.name
            FROM sys.indexes i
            INNER JOIN sys.tables t ON i.object_id = t.object_id
            INNER JOIN sys.schemas s ON t.schema_id = s.schema_id
            WHERE s.name = 'messaging' AND i.name IS NOT NULL;
            """);
        Assert.Contains("IX_OutboxDeliveries_Cleanup", allIndexes);
        Assert.Contains("IX_OutboxMessages_CreatedAtUtc", allIndexes);
        Assert.Contains("IX_InboxMessages_ProcessedAtUtc", allIndexes);

        var createdAtIndexCols = await QueryStringsAsync(conn, """
            SELECT c.name
            FROM sys.indexes i
            INNER JOIN sys.index_columns ic ON i.object_id = ic.object_id AND i.index_id = ic.index_id
            INNER JOIN sys.columns c ON ic.object_id = c.object_id AND ic.column_id = c.column_id
            WHERE i.object_id = OBJECT_ID(N'[messaging].[OutboxMessages]')
              AND i.name = N'IX_OutboxMessages_CreatedAtUtc'
              AND ic.is_included_column = 0
            ORDER BY ic.key_ordinal;
            """);
        Assert.Equal(["CreatedAtUtc"], createdAtIndexCols);
    }

#if NET9_0_OR_GREATER
    [Fact]
    public async Task Migration_NoPendingModelChanges()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: false);
        var services = new ServiceCollection();
        services.AddAsterMessagingSchema(db.ConnectionString);
        await using var sp = services.BuildServiceProvider();
        await using var scope = sp.CreateAsyncScope();
        var ctx = scope.ServiceProvider.GetRequiredService<AsterMessagingSchemaDbContext>();

        Assert.False(ctx.Database.HasPendingModelChanges());
    }
#endif

    [Fact]
    public async Task Migration_UnsupportedSchema_Throws()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: false);
        var services = new ServiceCollection();
        services.AddAsterMessagingSchema(db.ConnectionString, schema: "custom_schema");
        await using var sp = services.BuildServiceProvider();

        await Assert.ThrowsAsync<NotSupportedException>(() => AsterMessagingSchemaMigrator.MigrateAsync(sp));
    }

    [Fact]
    public async Task Migration_HistoryTableInMessagingSchema()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await using var conn = new SqlConnection(db.ConnectionString);
        await conn.OpenAsync();

        var migrationIds = await QueryStringsAsync(conn, """
            SELECT MigrationId
            FROM [messaging].[__EFMigrationsHistory]
            ORDER BY MigrationId;
            """);

        Assert.Contains(migrationIds, id => id.EndsWith("_InitialMessagingSchema", StringComparison.Ordinal));
        Assert.Contains(migrationIds, id => id.EndsWith("_AddOutboxMessagesCreatedAtIndex", StringComparison.Ordinal));
    }

    [Fact]
    public async Task ModuleMigrations_DoNotContainMessagingTables()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: false);
        var options = new DbContextOptionsBuilder<OrdersDbContext>()
            .UseSqlServer(db.ConnectionString)
            .Options;

        await using var ctx = new OrdersDbContext(options);
        var script = ctx.Database.GenerateCreateScript();

        Assert.Contains("[orders].[OrderRecords]", script, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("[messaging]", script, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("OutboxMessages", script, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("OutboxDeliveries", script, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("InboxMessages", script, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task TwoModuleContexts_ShareMessagingTables_EnqueueByOneDispatchedByOther()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        var received = new TaskCompletionSource<OrderCreatedEvent>(TaskCreationOptions.RunContinuationsAsynchronously);

        var services = new ServiceCollection();
        services.AddDbContext<OrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
        services.AddDbContext<InventoryDbContext>(o => o.UseSqlServer(db.ConnectionString));
        services.AddSingleton(received);

        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddConsumer<OrderCreatedBridgeConsumer>();
            m.ConfigureEndpoint<OrderCreatedBridgeConsumer>(e => e.Name = "inventory-bridge");
        });
        services.AddAsterOutbox<OrdersDbContext>(o => o.DefaultTransport = "mem");
        services.AddAsterOutbox<InventoryDbContext>(o => o.DefaultTransport = "mem");
        services.AddAsterSqlServerOutboxStore(db.ConnectionString);
        services.AddAsterOutboxDispatcher(o => o.Enabled = false);

        using var host = new HostBuilder()
            .ConfigureServices((_, s) =>
            {
                foreach (var d in services)
                {
                    s.Add(d);
                }
            })
            .Build();

        await host.StartAsync();
        try
        {
            var orderId = Guid.NewGuid();
            await using (var scope = host.Services.CreateAsyncScope())
            {
                var ordersDb = scope.ServiceProvider.GetRequiredService<OrdersDbContext>();
                var outbox = scope.ServiceProvider.GetRequiredService<IOutboxPublisher<OrdersDbContext>>();

                ordersDb.Orders.Add(new OrderRecord { Id = orderId, OrderNumber = "ORD-SHARED-1", Amount = 42.50m });
                await outbox.EnqueueAsync(new OrderCreatedEvent(orderId, "ORD-SHARED-1", 42.50m));
                await ordersDb.SaveChangesAsync();
            }

            // Verify InventoryDbContext can observe the same shared messaging tables.
            await using (var scope = host.Services.CreateAsyncScope())
            {
                var invDb = scope.ServiceProvider.GetRequiredService<InventoryDbContext>();
                var count = await invDb.Set<OutboxMessage>().CountAsync();
                Assert.Equal(1, count);
            }

            // Dispatch via shared store/dispatcher -> consumer receives it.
            var dispatcher = host.Services.GetRequiredService<OutboxDispatcher>();
            var processed = await dispatcher.RunOnceAsync(CancellationToken.None);
            Assert.Equal(1, processed);

            var evt = await received.Task.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(orderId, evt.OrderId);
            Assert.Equal("ORD-SHARED-1", evt.OrderNumber);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Schema_MismatchBetweenMappingAndStore_FailsAtStart()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        // Case 1: CustomSchemaDbContext maps "custom_msg" while store uses "messaging".
        using var host1 = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<CustomSchemaDbContext>(o => o.UseSqlServer(db.ConnectionString));
                services.AddAsterMessaging(m => m.AddTransport<InMemoryTransport>("mem"));
                services.AddAsterOutbox<CustomSchemaDbContext>(o =>
                {
                    o.Schema = "custom_msg";
                    o.DefaultTransport = "mem";
                });
                services.AddAsterSqlServerOutboxStore(db.ConnectionString, schema: "messaging");
            })
            .Build();

        await Assert.ThrowsAsync<MessagingConfigurationException>(() => host1.StartAsync());

        // Case 2: OrdersDbContext maps "messaging" while AsterOutboxOptions specifies "other_schema".
        using var host2 = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<OrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
                services.AddAsterMessaging(m => m.AddTransport<InMemoryTransport>("mem"));
                services.AddAsterOutbox<OrdersDbContext>(o =>
                {
                    o.Schema = "other_schema";
                    o.DefaultTransport = "mem";
                });
                services.AddAsterSqlServerOutboxStore(db.ConnectionString, schema: "messaging");
            })
            .Build();

        await Assert.ThrowsAsync<MessagingConfigurationException>(() => host2.StartAsync());
    }

    [Fact]
    public async Task OutboxStore_DatabaseMismatchWithModuleDbContext_FailsAtStart()
    {
        await using var db1 = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await using var db2 = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        // Case 1: Different InitialCatalog between OrdersDbContext and SQL outbox store.
        using var hostDiffDb = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<OrdersDbContext>(o => o.UseSqlServer(db1.ConnectionString));
                services.AddAsterMessaging(m => m.AddTransport<InMemoryTransport>("mem"));
                services.AddAsterOutbox<OrdersDbContext>(o => o.DefaultTransport = "mem");
                services.AddAsterSqlServerOutboxStore(db2.ConnectionString);
            })
            .Build();

        var ex1 = await Assert.ThrowsAsync<MessagingConfigurationException>(() => hostDiffDb.StartAsync());
        Assert.DoesNotContain("AsterTest!Passw0rd2026", ex1.ToString(), StringComparison.Ordinal);
        Assert.DoesNotContain(db1.DatabaseName, ex1.ToString(), StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain(db2.DatabaseName, ex1.ToString(), StringComparison.OrdinalIgnoreCase);

        // Case 2: Different DataSource between OrdersDbContext and SQL outbox store.
        var otherServerBuilder = new SqlConnectionStringBuilder(db1.ConnectionString)
        {
            DataSource = "other-sql-host.invalid,1433",
        };
        using var hostDiffServer = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<OrdersDbContext>(o => o.UseSqlServer(db1.ConnectionString));
                services.AddAsterMessaging(m => m.AddTransport<InMemoryTransport>("mem"));
                services.AddAsterOutbox<OrdersDbContext>(o => o.DefaultTransport = "mem");
                services.AddAsterSqlServerOutboxStore(otherServerBuilder.ConnectionString);
            })
            .Build();

        var ex2 = await Assert.ThrowsAsync<MessagingConfigurationException>(() => hostDiffServer.StartAsync());
        Assert.DoesNotContain("AsterTest!Passw0rd2026", ex2.ToString(), StringComparison.Ordinal);
        Assert.DoesNotContain("other-sql-host.invalid", ex2.ToString(), StringComparison.OrdinalIgnoreCase);

        // Case 3: Matching DataSource + InitialCatalog with different keyword aliases/casing succeeds.
        var parsed = new SqlConnectionStringBuilder(db1.ConnectionString);
        var aliasConn = $"Data Source={parsed.DataSource.ToUpperInvariant()};Initial Catalog={parsed.InitialCatalog.ToUpperInvariant()};User ID={parsed.UserID};Password={parsed.Password};Encrypt=False;TrustServerCertificate=True;";
        using var hostMatch = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<OrdersDbContext>(o => o.UseSqlServer(db1.ConnectionString));
                services.AddAsterMessaging(m => m.AddTransport<InMemoryTransport>("mem"));
                services.AddAsterOutbox<OrdersDbContext>(o => o.DefaultTransport = "mem");
                services.AddAsterSqlServerOutboxStore(aliasConn);
            })
            .Build();

        await hostMatch.StartAsync();
        await hostMatch.StopAsync();
    }

    private sealed class OrderCreatedBridgeConsumer(TaskCompletionSource<OrderCreatedEvent> tcs) : IConsumer<OrderCreatedEvent>
    {
        public Task Consume(ConsumeContext<OrderCreatedEvent> context)
        {
            tcs.TrySetResult(context.Message);
            return Task.CompletedTask;
        }
    }

    private static async Task<List<string>> QueryStringsAsync(SqlConnection conn, string sql)
    {
        var list = new List<string>();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            list.Add(reader.GetString(0));
        }

        return list;
    }

    private static async Task<Dictionary<(string Table, string Column), (string DataType, int? MaxLen, string Nullable)>> QueryColumnsAsync(
        SqlConnection conn,
        string schema)
    {
        var result = new Dictionary<(string, string), (string, int?, string)>();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT TABLE_NAME, COLUMN_NAME, DATA_TYPE, CHARACTER_MAXIMUM_LENGTH, IS_NULLABLE
            FROM INFORMATION_SCHEMA.COLUMNS
            WHERE TABLE_SCHEMA = @schema;
            """;
        cmd.Parameters.AddWithValue("@schema", schema);
        await using var reader = await cmd.ExecuteReaderAsync();
        while (await reader.ReadAsync())
        {
            var table = reader.GetString(0);
            var col = reader.GetString(1);
            var type = reader.GetString(2);
            int? maxLen = reader.IsDBNull(3) ? null : reader.GetInt32(3);
            var nullable = reader.GetString(4);
            result[(table, col)] = (type, maxLen, nullable);
        }

        return result;
    }

    private static void AssertColumn(
        Dictionary<(string Table, string Column), (string DataType, int? MaxLen, string Nullable)> columns,
        string table,
        string column,
        string expectedType,
        int? expectedMaxLen,
        string expectedNullable)
    {
        Assert.True(columns.TryGetValue((table, column), out var info), $"Missing column {table}.{column}");
        Assert.Equal(expectedType, info.DataType);
        Assert.Equal(expectedMaxLen, info.MaxLen);
        Assert.Equal(expectedNullable, info.Nullable);
    }
}
