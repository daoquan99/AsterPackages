using System.Collections.Concurrent;
using System.Data;
using System.Text;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using Aster.Messaging.Sagas;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;

namespace Aster.Messaging.Persistence.SqlServer.IntegrationTests;

[Collection(SqlServerTestGroup.Name)]
public sealed class SagaStoreTests(SqlServerContainerFixture fixture)
{
    private const string Sentinel = "ASTER-SECRET-SENTINEL";

    [Fact]
    public async Task Migration_AddSagaStates_SchemaAndIndexes()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await using var conn = new SqlConnection(db.ConnectionString);
        await conn.OpenAsync();

        var tables = await QueryStringsAsync(conn, """
            SELECT TABLE_NAME
            FROM INFORMATION_SCHEMA.TABLES
            WHERE TABLE_SCHEMA = 'messaging' AND TABLE_TYPE = 'BASE TABLE'
            ORDER BY TABLE_NAME;
            """);
        Assert.Contains("SagaStates", tables);

        var columns = await QueryColumnsAsync(conn, "messaging");
        AssertColumn(columns, "SagaStates", "SagaName", "nvarchar", 200, "NO");
        AssertColumn(columns, "SagaStates", "CorrelationId", "nvarchar", 128, "NO");
        AssertColumn(columns, "SagaStates", "TenantId", "nvarchar", 128, "YES");
        AssertColumn(columns, "SagaStates", "CurrentState", "nvarchar", 128, "NO");
        AssertColumn(columns, "SagaStates", "Data", "nvarchar", -1, "NO");
        AssertColumn(columns, "SagaStates", "CreatedAtUtc", "datetime2", null, "NO");
        AssertColumn(columns, "SagaStates", "UpdatedAtUtc", "datetime2", null, "NO");
        AssertColumn(columns, "SagaStates", "CompletedAtUtc", "datetime2", null, "YES");
        AssertColumn(columns, "SagaStates", "Version", "timestamp", null, "NO");

        var defaults = await QueryStringsAsync(conn, """
            SELECT c.name + '=' + dc.definition
            FROM sys.default_constraints dc
            INNER JOIN sys.columns c ON dc.parent_object_id = c.object_id AND dc.parent_column_id = c.column_id
            WHERE dc.parent_object_id = OBJECT_ID(N'[messaging].[SagaStates]');
            """);
        Assert.Contains(defaults, d => d.StartsWith("CreatedAtUtc=", StringComparison.Ordinal) && d.Contains("sysutcdatetime", StringComparison.OrdinalIgnoreCase));
        Assert.Contains(defaults, d => d.StartsWith("UpdatedAtUtc=", StringComparison.Ordinal) && d.Contains("sysutcdatetime", StringComparison.OrdinalIgnoreCase));

        var pkName = await db.QueryScalarAsync<string>("""
            SELECT kc.name
            FROM sys.key_constraints kc
            WHERE kc.parent_object_id = OBJECT_ID(N'[messaging].[SagaStates]') AND kc.type = 'PK';
            """);
        Assert.Equal("PK_SagaStates", pkName);

        var pkColumns = await QueryStringsAsync(conn, """
            SELECT c.name
            FROM sys.key_constraints kc
            INNER JOIN sys.index_columns ic ON kc.parent_object_id = ic.object_id AND kc.unique_index_id = ic.index_id
            INNER JOIN sys.columns c ON ic.object_id = c.object_id AND ic.column_id = c.column_id
            WHERE kc.parent_object_id = OBJECT_ID(N'[messaging].[SagaStates]') AND kc.type = 'PK'
            ORDER BY ic.key_ordinal;
            """);
        Assert.Equal(["SagaName", "CorrelationId"], pkColumns);

        var completedFilter = await db.QueryScalarAsync<string>("""
            SELECT i.filter_definition
            FROM sys.indexes i
            WHERE i.object_id = OBJECT_ID(N'[messaging].[SagaStates]')
              AND i.name = N'IX_SagaStates_Completed';
            """);
        Assert.Equal("([CompletedAtUtc] IS NOT NULL)", completedFilter);

        var completedIndexCols = await QueryStringsAsync(conn, """
            SELECT c.name
            FROM sys.indexes i
            INNER JOIN sys.index_columns ic ON i.object_id = ic.object_id AND i.index_id = ic.index_id
            INNER JOIN sys.columns c ON ic.object_id = c.object_id AND ic.column_id = c.column_id
            WHERE i.object_id = OBJECT_ID(N'[messaging].[SagaStates]')
              AND i.name = N'IX_SagaStates_Completed'
              AND ic.is_included_column = 0
            ORDER BY ic.key_ordinal;
            """);
        Assert.Equal(["CompletedAtUtc"], completedIndexCols);

        var migrationIds = await QueryStringsAsync(conn, """
            SELECT MigrationId
            FROM [messaging].[__EFMigrationsHistory]
            ORDER BY MigrationId;
            """);
        Assert.Contains(migrationIds, id => id.EndsWith("_AddSagaStates", StringComparison.Ordinal));

        // Module DbContext mapping SagaStates with excludeFromMigrations: true must not emit SagaStates in GenerateCreateScript().
        var moduleOptions = new DbContextOptionsBuilder<SagaOrdersDbContext>()
            .UseSqlServer(db.ConnectionString)
            .Options;
        await using var moduleDb = new SagaOrdersDbContext(moduleOptions);
        var moduleScript = moduleDb.Database.GenerateCreateScript();
        Assert.DoesNotContain("SagaStates", moduleScript, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain("[messaging]", moduleScript, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task InsertLoadUpdate_PersistsState_SetsUpdatedAtUtc_AndBumpsRowVersion()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        var updateTime = new DateTimeOffset(2028, 3, 15, 10, 30, 0, TimeSpan.Zero);
        var fakeTime = new FakeTimeProvider(updateTime);

        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(fakeTime);
        services.AddDbContext<SagaOrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
        services.AddAsterSqlServerOutboxStore(db.ConnectionString);
        services.AddAsterSagaStore<SagaOrdersDbContext>(o => o.Sagas.Add(typeof(OrderFulfillmentSaga)));

        await using var sp = services.BuildServiceProvider();

        var dbBeforeInsert = await db.QueryScalarAsync<DateTime>("SELECT SYSUTCDATETIME();");

        byte[] initialVersion;
        await using (var scope1 = sp.CreateAsyncScope())
        {
            var store = scope1.ServiceProvider.GetServices<ISagaStore>().Single(s => s.CanStore(typeof(OrderFulfillmentSaga)));
            Assert.False(store.CanStore(typeof(OtherSaga)));
            Assert.Null(await store.Load<OrderSagaData>("order-fulfillment", "corr-1", CancellationToken.None));

            var instance = new SagaInstance<OrderSagaData>(
                "order-fulfillment",
                "corr-1",
                SagaStates.Initial,
                new OrderSagaData { OrderNumber = "ORD-100", TotalSteps = 1 },
                completedAtUtc: null,
                concurrencyToken: null,
                tenantId: "tenant-alpha");

            await store.Insert(instance, CancellationToken.None);

            var entity = await scope1.ServiceProvider.GetRequiredService<SagaOrdersDbContext>()
                .Set<SagaStateEntity>()
                .AsNoTracking()
                .SingleAsync(e => e.SagaName == "order-fulfillment" && e.CorrelationId == "corr-1");

            var dbAfterInsert = await db.QueryScalarAsync<DateTime>("SELECT SYSUTCDATETIME();");
            Assert.InRange(entity.CreatedAtUtc, dbBeforeInsert.AddSeconds(-2), dbAfterInsert.AddSeconds(2));
            Assert.InRange(entity.UpdatedAtUtc, dbBeforeInsert.AddSeconds(-2), dbAfterInsert.AddSeconds(2));
            Assert.Equal("tenant-alpha", entity.TenantId);
            Assert.Equal(8, entity.Version.Length);
            initialVersion = entity.Version;
        }

        // Same correlation ID with a different SagaName must be stored independently.
        await using (var otherScope = sp.CreateAsyncScope())
        {
            var store = otherScope.ServiceProvider.GetServices<ISagaStore>().Single(s => s.CanStore(typeof(OrderFulfillmentSaga)));
            Assert.Null(await store.Load<OrderSagaData>("different-saga", "corr-1", CancellationToken.None));
        }

        // Scope 2 loads, transitions, completes, and updates using TimeProvider for UpdatedAtUtc.
        var completedAt = new DateTimeOffset(2028, 3, 15, 10, 30, 5, TimeSpan.Zero);
        await using (var scope2 = sp.CreateAsyncScope())
        {
            var store = scope2.ServiceProvider.GetServices<ISagaStore>().Single(s => s.CanStore(typeof(OrderFulfillmentSaga)));
            var loaded = await store.Load<OrderSagaData>("order-fulfillment", "corr-1", CancellationToken.None);
            Assert.NotNull(loaded);
            Assert.Equal(SagaStates.Initial, loaded.State);
            Assert.Equal("ORD-100", loaded.Data.OrderNumber);
            Assert.Equal(1, loaded.Data.TotalSteps);
            Assert.Equal("tenant-alpha", loaded.TenantId);
            Assert.Null(loaded.CompletedAtUtc);
            Assert.Equal(initialVersion, Assert.IsType<byte[]>(loaded.ConcurrencyToken));

            loaded.State = SagaStates.Completed;
            loaded.Data.TotalSteps = 2;
            loaded.CompletedAtUtc = completedAt;

            await store.Update(loaded, CancellationToken.None);
        }

        // Scope 3 verifies UpdatedAtUtc, Version bump, CompletedAtUtc UTC kind, and preserved CreatedAtUtc.
        await using (var scope3 = sp.CreateAsyncScope())
        {
            var store = scope3.ServiceProvider.GetServices<ISagaStore>().Single(s => s.CanStore(typeof(OrderFulfillmentSaga)));
            var reloaded = await store.Load<OrderSagaData>("order-fulfillment", "corr-1", CancellationToken.None);
            Assert.NotNull(reloaded);
            Assert.Equal(SagaStates.Completed, reloaded.State);
            Assert.Equal(2, reloaded.Data.TotalSteps);
            Assert.Equal(completedAt, reloaded.CompletedAtUtc);
            Assert.Equal(TimeSpan.Zero, reloaded.CompletedAtUtc!.Value.Offset);
            Assert.NotEqual(initialVersion, Assert.IsType<byte[]>(reloaded.ConcurrencyToken));

            var row = await scope3.ServiceProvider.GetRequiredService<SagaOrdersDbContext>()
                .Set<SagaStateEntity>()
                .AsNoTracking()
                .SingleAsync(e => e.SagaName == "order-fulfillment" && e.CorrelationId == "corr-1");
            Assert.Equal(updateTime.UtcDateTime, row.UpdatedAtUtc);
            Assert.Equal("tenant-alpha", row.TenantId);
        }
    }

    [Fact]
    public async Task ConcurrentUpdate_BarrierAfterLoad_ExactlyOneConflict_BothApplied()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        var fakeTime = new FakeTimeProvider(new DateTimeOffset(2028, 4, 1, 8, 0, 0, TimeSpan.Zero));
        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(fakeTime);
        services.AddDbContext<SagaOrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
        services.AddAsterSqlServerOutboxStore(db.ConnectionString);
        services.AddAsterSagaStore<SagaOrdersDbContext>(o => o.Sagas.Add(typeof(OrderFulfillmentSaga)));

        await using var sp = services.BuildServiceProvider();

        await using (var seedScope = sp.CreateAsyncScope())
        {
            var store = seedScope.ServiceProvider.GetServices<ISagaStore>().Single();
            await store.Insert(
                new SagaInstance<OrderSagaData>(
                    "order-fulfillment",
                    "corr-race",
                    "awaiting-steps",
                    new OrderSagaData { OrderNumber = "ORD-RACE", TotalSteps = 0 },
                    completedAtUtc: null,
                    concurrencyToken: null),
                CancellationToken.None);
        }

        // Both workers load the same rowversion and synchronize at the barrier before updating.
        using var barrier = new Barrier(2);
        var conflicts = 0;

        async Task<bool> RunWorkerWithRetryAsync(bool setFlagA)
        {
            var didLoadBarrier = false;
            for (var attempt = 1; attempt <= 5; attempt++)
            {
                await using var scope = sp.CreateAsyncScope();
                var store = scope.ServiceProvider.GetServices<ISagaStore>().Single();
                var inst = await store.Load<OrderSagaData>("order-fulfillment", "corr-race", CancellationToken.None);
                Assert.NotNull(inst);

                if (!didLoadBarrier)
                {
                    didLoadBarrier = true;
                    Assert.True(barrier.SignalAndWait(TimeSpan.FromSeconds(10)));
                }

                if (setFlagA)
                {
                    inst.Data.StepACompleted = true;
                }
                else
                {
                    inst.Data.StepBCompleted = true;
                }

                inst.Data.TotalSteps++;

                try
                {
                    await store.Update(inst, CancellationToken.None);
                    return true;
                }
                catch (SagaConcurrencyException)
                {
                    Interlocked.Increment(ref conflicts);
                }
            }

            return false;
        }

        var results = await Task.WhenAll(
            Task.Run(() => RunWorkerWithRetryAsync(setFlagA: true)),
            Task.Run(() => RunWorkerWithRetryAsync(setFlagA: false)));

        Assert.All(results, Assert.True);
        Assert.Equal(1, Volatile.Read(ref conflicts));

        await using (var verifyScope = sp.CreateAsyncScope())
        {
            var store = verifyScope.ServiceProvider.GetServices<ISagaStore>().Single();
            var final = await store.Load<OrderSagaData>("order-fulfillment", "corr-race", CancellationToken.None);
            Assert.NotNull(final);
            Assert.True(final.Data.StepACompleted);
            Assert.True(final.Data.StepBCompleted);
            Assert.Equal(2, final.Data.TotalSteps);
        }
    }

    [Fact]
    public async Task ConcurrentUpdate_SameValuesAndTimestamp_StillDetectsStaleRowVersion()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        // Frozen FakeTimeProvider ensures UpdatedAtUtc value equals loaded value if entity had same timestamp.
        var fixedNow = new DateTimeOffset(2028, 5, 1, 12, 0, 0, TimeSpan.Zero);
        var fakeTime = new FakeTimeProvider(fixedNow);

        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(fakeTime);
        services.AddDbContext<SagaOrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
        services.AddAsterSqlServerOutboxStore(db.ConnectionString);
        services.AddAsterSagaStore<SagaOrdersDbContext>(o => o.Sagas.Add(typeof(OrderFulfillmentSaga)));

        await using var sp = services.BuildServiceProvider();

        await using (var seedScope = sp.CreateAsyncScope())
        {
            var store = seedScope.ServiceProvider.GetServices<ISagaStore>().Single();
            await store.Insert(
                new SagaInstance<OrderSagaData>(
                    "order-fulfillment",
                    "corr-noop-stale",
                    "running",
                    new OrderSagaData { OrderNumber = "ORD-NOOP" },
                    null,
                    null),
                CancellationToken.None);
        }

        await using var scope1 = sp.CreateAsyncScope();
        await using var scope2 = sp.CreateAsyncScope();
        var store1 = scope1.ServiceProvider.GetServices<ISagaStore>().Single();
        var store2 = scope2.ServiceProvider.GetServices<ISagaStore>().Single();

        var inst1 = await store1.Load<OrderSagaData>("order-fulfillment", "corr-noop-stale", CancellationToken.None);
        var inst2 = await store2.Load<OrderSagaData>("order-fulfillment", "corr-noop-stale", CancellationToken.None);
        Assert.NotNull(inst1);
        Assert.NotNull(inst2);

        // Update 1 succeeds and bumps Version.
        await store1.Update(inst1, CancellationToken.None);

        // Update 2 makes zero payload/state changes and uses the same timestamp; must still hit SQL and throw SagaConcurrencyException.
        await Assert.ThrowsAsync<SagaConcurrencyException>(() => store2.Update(inst2, CancellationToken.None));
    }

    [Fact]
    public async Task ConcurrentStarts_ExactlyOneInstance_DuplicateThrowsSagaConcurrencyException()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        var services = new ServiceCollection();
        services.AddDbContext<SagaOrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
        services.AddAsterSqlServerOutboxStore(db.ConnectionString);
        services.AddAsterSagaStore<SagaOrdersDbContext>(o => o.Sagas.Add(typeof(OrderFulfillmentSaga)));

        await using var sp = services.BuildServiceProvider();

        using var barrier = new Barrier(2);
        var succeeded = 0;
        var conflicts = 0;

        async Task RaceInsertAsync()
        {
            await using var scope = sp.CreateAsyncScope();
            var store = scope.ServiceProvider.GetServices<ISagaStore>().Single();
            var instance = new SagaInstance<OrderSagaData>(
                "order-fulfillment",
                "corr-start-race",
                SagaStates.Initial,
                new OrderSagaData { OrderNumber = "ORD-START" },
                null,
                null);

            Assert.True(barrier.SignalAndWait(TimeSpan.FromSeconds(10)));
            try
            {
                await store.Insert(instance, CancellationToken.None);
                Interlocked.Increment(ref succeeded);
            }
            catch (SagaConcurrencyException)
            {
                Interlocked.Increment(ref conflicts);
            }
        }

        await Task.WhenAll(Task.Run(RaceInsertAsync), Task.Run(RaceInsertAsync));

        Assert.Equal(1, succeeded);
        Assert.Equal(1, conflicts);
        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[SagaStates] WHERE CorrelationId = N'corr-start-race';"));
    }

    [Fact]
    public async Task Insert_NonSagaUniqueViolation_RethrowsOriginalDbUpdateException()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        var services = new ServiceCollection();
        services.AddDbContext<SagaOrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
        services.AddAsterSqlServerOutboxStore(db.ConnectionString);
        services.AddAsterSagaStore<SagaOrdersDbContext>(o => o.Sagas.Add(typeof(OrderFulfillmentSaga)));

        await using var sp = services.BuildServiceProvider();

        // Seed an OrderRecord with a unique OrderNumber.
        await using (var seedScope = sp.CreateAsyncScope())
        {
            var seedDb = seedScope.ServiceProvider.GetRequiredService<SagaOrdersDbContext>();
            seedDb.Orders.Add(new OrderRecord { Id = Guid.NewGuid(), OrderNumber = "ORD-DUP-BIZ", Amount = 10m });
            await seedDb.SaveChangesAsync();
        }

        await using (var scope = sp.CreateAsyncScope())
        {
            var ordersDb = scope.ServiceProvider.GetRequiredService<SagaOrdersDbContext>();
            var store = scope.ServiceProvider.GetServices<ISagaStore>().Single();

            // Stage a conflicting business OrderRecord BEFORE calling store.Insert.
            ordersDb.Orders.Add(new OrderRecord { Id = Guid.NewGuid(), OrderNumber = "ORD-DUP-BIZ", Amount = 20m });

            var instance = new SagaInstance<OrderSagaData>(
                "order-fulfillment",
                "corr-biz-dup",
                SagaStates.Initial,
                new OrderSagaData { OrderNumber = "ORD-DUP-BIZ" },
                null,
                null);

            // Business unique violation must NOT be disguised as SagaConcurrencyException.
            await Assert.ThrowsAsync<DbUpdateException>(() => store.Insert(instance, CancellationToken.None));
        }

        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[SagaStates];"));
    }

    [Fact]
    public async Task TenantId_ConsistentAndIsolated_MismatchRejected_AndNeverLogged()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        var services = new ServiceCollection();
        services.AddDbContext<SagaOrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
        services.AddAsterSqlServerOutboxStore(db.ConnectionString);
        services.AddAsterSagaStore<SagaOrdersDbContext>(o => o.Sagas.Add(typeof(OrderFulfillmentSaga)));

        await using var sp = services.BuildServiceProvider();

        await using (var scope1 = sp.CreateAsyncScope())
        {
            var store = scope1.ServiceProvider.GetServices<ISagaStore>().Single();
            await store.Insert(
                new SagaInstance<OrderSagaData>(
                    "order-fulfillment",
                    "corr-tenant-1",
                    SagaStates.Initial,
                    new OrderSagaData { OrderNumber = "ORD-T1" },
                    null,
                    null,
                    tenantId: Sentinel),
                CancellationToken.None);

            await store.Insert(
                new SagaInstance<OrderSagaData>(
                    "order-fulfillment",
                    "corr-tenant-null",
                    SagaStates.Initial,
                    new OrderSagaData { OrderNumber = "ORD-TNULL" },
                    null,
                    null,
                    tenantId: null),
                CancellationToken.None);
        }

        await using (var scope2 = sp.CreateAsyncScope())
        {
            var store = scope2.ServiceProvider.GetServices<ISagaStore>().Single();

            var loadedTenant = await store.Load<OrderSagaData>("order-fulfillment", "corr-tenant-1", CancellationToken.None);
            Assert.NotNull(loadedTenant);
            Assert.Equal(Sentinel, loadedTenant.TenantId);

            var loadedNull = await store.Load<OrderSagaData>("order-fulfillment", "corr-tenant-null", CancellationToken.None);
            Assert.NotNull(loadedNull);
            Assert.Null(loadedNull.TenantId);

            // Attempted cross-tenant update on tracked row must reject without leaking tenant value.
            var crossTenant = new SagaInstance<OrderSagaData>(
                loadedTenant.SagaName,
                loadedTenant.CorrelationId,
                "next-state",
                loadedTenant.Data,
                null,
                loadedTenant.ConcurrencyToken,
                tenantId: "tenant-other");

            var ex = await Assert.ThrowsAsync<MessageRejectedException>(() => store.Update(crossTenant, CancellationToken.None));
            Assert.DoesNotContain(Sentinel, ex.ToString(), StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task DataTooLarge_ExceedsOneMiBUtf8_ThrowsPermanentException_NoPayloadLeaked()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        var services = new ServiceCollection();
        services.AddDbContext<SagaOrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
        services.AddAsterSqlServerOutboxStore(db.ConnectionString);
        services.AddAsterSagaStore<SagaOrdersDbContext>(o => o.Sagas.Add(typeof(OrderFulfillmentSaga)));

        await using var sp = services.BuildServiceProvider();

        // Multi-byte UTF-8 character ('é' = 2 bytes) + secret sentinel to verify UTF-8 byte count (not char count) and privacy.
        var bigString = Sentinel + new string('é', 530_000); // > 1,048,576 UTF-8 bytes

        await using (var scope1 = sp.CreateAsyncScope())
        {
            var store = scope1.ServiceProvider.GetServices<ISagaStore>().Single();
            var oversized = new SagaInstance<OrderSagaData>(
                "order-fulfillment",
                "corr-big",
                SagaStates.Initial,
                new OrderSagaData { OrderNumber = bigString },
                null,
                null);

            var insertEx = await Assert.ThrowsAsync<SagaDataTooLargeException>(() => store.Insert(oversized, CancellationToken.None));
            Assert.Equal(ErrorDisposition.Permanent, DefaultErrorClassifier.Instance.Classify(insertEx));
            Assert.DoesNotContain(Sentinel, insertEx.ToString(), StringComparison.Ordinal);
        }

        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[SagaStates];"));

        // Also test Update exceeding 1 MiB.
        await using (var scope2 = sp.CreateAsyncScope())
        {
            var store = scope2.ServiceProvider.GetServices<ISagaStore>().Single();
            await store.Insert(
                new SagaInstance<OrderSagaData>(
                    "order-fulfillment",
                    "corr-big-update",
                    SagaStates.Initial,
                    new OrderSagaData { OrderNumber = "small" },
                    null,
                    null),
                CancellationToken.None);

            var loaded = await store.Load<OrderSagaData>("order-fulfillment", "corr-big-update", CancellationToken.None);
            Assert.NotNull(loaded);
            loaded.Data.OrderNumber = bigString;

            var updateEx = await Assert.ThrowsAsync<SagaDataTooLargeException>(() => store.Update(loaded, CancellationToken.None));
            Assert.DoesNotContain(Sentinel, updateEx.ToString(), StringComparison.Ordinal);
        }

        // Original small row remains intact.
        await using (var scope3 = sp.CreateAsyncScope())
        {
            var store = scope3.ServiceProvider.GetServices<ISagaStore>().Single();
            var reloaded = await store.Load<OrderSagaData>("order-fulfillment", "corr-big-update", CancellationToken.None);
            Assert.NotNull(reloaded);
            Assert.Equal("small", reloaded.Data.OrderNumber);
        }
    }

    [Fact]
    public async Task SagaWithInboxAndOutbox_SingleTransaction_RollbackAll_AndCommitTogether()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        var failCommit = true;
        var firstAttemptReachedBeforeCommit = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var firstAttemptDeadLettered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var hooks = new InboxTestHooks
        {
            BeforeCommit = () =>
            {
                if (failCommit)
                {
                    firstAttemptReachedBeforeCommit.TrySetResult();
                    throw new InvalidOperationException("Simulated failure before inbox commit");
                }

                return Task.CompletedTask;
            },
        };

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<SagaOrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
                services.AddSingleton(hooks);
                services.AddSingleton(new DeadLetterSignal(firstAttemptDeadLettered));
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddConsumer<TxSagaBridgeConsumer>();
                    m.ConfigureEndpoint<TxSagaBridgeConsumer>(e => e.Name = "tx-saga-bridge");
                    m.AddDeadLetterObserver<TxSagaDeadLetterObserver>();
                });
                services.AddAsterOutbox<SagaOrdersDbContext>(o => o.DefaultTransport = "mem");
                services.AddAsterInbox<SagaOrdersDbContext>(o => o.Consumers.Add(typeof(TxSagaBridgeConsumer)));
                services.AddAsterSagaStore<SagaOrdersDbContext>(o => o.Sagas.Add(typeof(TxSagaBridgeConsumer)));
                services.AddAsterSqlServerOutboxStore(db.ConnectionString);
            })
            .Build();

        await host.StartAsync();
        try
        {
            // First publish: BeforeCommit throws after SagaStore.Insert + Outbox.EnqueueAsync + Business insert.
            // Entire transaction (InboxMessages, OutboxMessages, OutboxDeliveries, OrderRecords, SagaStates) must roll back!
            await host.Services.GetRequiredService<IPublishEndpoint>()
                .Publish(new OrderCreatedEvent(Guid.NewGuid(), "ORD-TX-1", 88m));

            await firstAttemptReachedBeforeCommit.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await firstAttemptDeadLettered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [orders].[OrderRecords];"));
            Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages];"));
            Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages];"));
            Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxDeliveries];"));
            Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[SagaStates];"));

            // Allow a second delivery to commit cleanly.
            failCommit = false;
            await host.Services.GetRequiredService<IPublishEndpoint>()
                .Publish(new OrderCreatedEvent(Guid.NewGuid(), "ORD-TX-2", 99m));

            await WaitUntilAsync(async () =>
                await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[SagaStates] WHERE CorrelationId = N'ORD-TX-2';") == 1);

            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [orders].[OrderRecords];"));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages];"));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages];"));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[SagaStates];"));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task ConfigValidation_StartupErrors_AndWarning3404()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        // 1. Invalid schema name throws ArgumentException synchronously.
        var badSchemaServices = new ServiceCollection();
        Assert.Throws<ArgumentException>(() =>
            badSchemaServices.AddAsterSagaStore<SagaOrdersDbContext>(o =>
            {
                o.Schema = "bad-schema!";
                o.Sagas.Add(typeof(OrderFulfillmentSaga));
            }));

        // 2. Empty Sagas fails at start with MessagingConfigurationException.
        using (var hostEmpty = Host.CreateDefaultBuilder()
            .ConfigureServices(s =>
            {
                s.AddDbContext<SagaOrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
                s.AddAsterSagaStore<SagaOrdersDbContext>(_ => { });
            })
            .Build())
        {
            await Assert.ThrowsAsync<MessagingConfigurationException>(() => hostEmpty.StartAsync());
        }

        // 3. DbContext not registered in DI fails at start.
        using (var hostNoDb = Host.CreateDefaultBuilder()
            .ConfigureServices(s =>
            {
                s.AddAsterSagaStore<SagaOrdersDbContext>(o => o.Sagas.Add(typeof(OrderFulfillmentSaga)));
            })
            .Build())
        {
            await Assert.ThrowsAsync<MessagingConfigurationException>(() => hostNoDb.StartAsync());
        }

        // 4. SagaStateEntity not mapped on DbContext fails at start.
        using (var hostUnmapped = Host.CreateDefaultBuilder()
            .ConfigureServices(s =>
            {
                s.AddDbContext<UnmappedDbContext>(o => o.UseSqlServer(db.ConnectionString));
                s.AddAsterSagaStore<UnmappedDbContext>(o => o.Sagas.Add(typeof(OrderFulfillmentSaga)));
            })
            .Build())
        {
            var ex = await Assert.ThrowsAsync<MessagingConfigurationException>(() => hostUnmapped.StartAsync());
            Assert.Contains("ConfigureAsterSagaEntities", ex.Message, StringComparison.Ordinal);
        }

        // 5. Schema mismatch between ConfigureAsterSagaEntities and AsterSagaStoreOptions fails at start.
        using (var hostSchemaMismatch = Host.CreateDefaultBuilder()
            .ConfigureServices(s =>
            {
                s.AddDbContext<SagaCustomSchemaDbContext>(o => o.UseSqlServer(db.ConnectionString));
                s.AddAsterSagaStore<SagaCustomSchemaDbContext>(o =>
                {
                    o.Schema = "messaging"; // mapped schema is custom_saga
                    o.Sagas.Add(typeof(OrderFulfillmentSaga));
                });
            })
            .Build())
        {
            await Assert.ThrowsAsync<MessagingConfigurationException>(() => hostSchemaMismatch.StartAsync());
        }

        // 6. Duplicate saga registered in two AddAsterSagaStore calls fails at start.
        using (var hostDuplicateSaga = Host.CreateDefaultBuilder()
            .ConfigureServices(s =>
            {
                s.AddDbContext<SagaOrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
                s.AddDbContext<SagaInventoryDbContext>(o => o.UseSqlServer(db.ConnectionString));
                s.AddAsterSagaStore<SagaOrdersDbContext>(o => o.Sagas.Add(typeof(OrderFulfillmentSaga)));
                s.AddAsterSagaStore<SagaInventoryDbContext>(o => o.Sagas.Add(typeof(OrderFulfillmentSaga)));
            })
            .Build())
        {
            await Assert.ThrowsAsync<MessagingConfigurationException>(() => hostDuplicateSaga.StartAsync());
        }

        // 7. Inbox configured on a DIFFERENT DbContext fails at start.
        using (var hostInboxMismatch = Host.CreateDefaultBuilder()
            .ConfigureServices(s =>
            {
                s.AddDbContext<SagaOrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
                s.AddDbContext<SagaInventoryDbContext>(o => o.UseSqlServer(db.ConnectionString));
                s.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddConsumer<TxSagaBridgeConsumer>();
                });
                s.AddAsterSqlServerOutboxStore(db.ConnectionString);
                s.AddAsterInbox<SagaInventoryDbContext>(o => o.Consumers.Add(typeof(TxSagaBridgeConsumer)));
                s.AddAsterSagaStore<SagaOrdersDbContext>(o => o.Sagas.Add(typeof(TxSagaBridgeConsumer)));
            })
            .Build())
        {
            await Assert.ThrowsAsync<MessagingConfigurationException>(() => hostInboxMismatch.StartAsync());
        }

        // 8. EF saga store without AddAsterInbox logs Warning 3404 (and no secrets).
        var logCaptureNoInbox = new CapturingLoggerProvider();
        using (var hostNoInbox = Host.CreateDefaultBuilder()
            .ConfigureLogging(l =>
            {
                l.ClearProviders();
                l.SetMinimumLevel(LogLevel.Trace);
                l.AddProvider(logCaptureNoInbox);
            })
            .ConfigureServices(s =>
            {
                s.AddDbContext<SagaOrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
                s.AddAsterSagaStore<SagaOrdersDbContext>(o => o.Sagas.Add(typeof(OrderFulfillmentSaga)));
            })
            .Build())
        {
            await hostNoInbox.StartAsync();
            await hostNoInbox.StopAsync();

            Assert.Contains(logCaptureNoInbox.Entries, e => e.Level == LogLevel.Warning && e.EventId.Id == 3404);
        }

        // 9. EF saga store WITH AddAsterInbox on the SAME DbContext succeeds without Warning 3404.
        var logCaptureWithInbox = new CapturingLoggerProvider();
        using (var hostWithInbox = Host.CreateDefaultBuilder()
            .ConfigureLogging(l =>
            {
                l.ClearProviders();
                l.SetMinimumLevel(LogLevel.Trace);
                l.AddProvider(logCaptureWithInbox);
            })
            .ConfigureServices(s =>
            {
                s.AddDbContext<SagaOrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
                s.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddConsumer<TxSagaBridgeConsumer>();
                });
                s.AddAsterSqlServerOutboxStore(db.ConnectionString);
                s.AddAsterInbox<SagaOrdersDbContext>(o => o.Consumers.Add(typeof(TxSagaBridgeConsumer)));
                s.AddAsterSagaStore<SagaOrdersDbContext>(o => o.Sagas.Add(typeof(TxSagaBridgeConsumer)));
            })
            .Build())
        {
            await hostWithInbox.StartAsync();
            await hostWithInbox.StopAsync();

            Assert.DoesNotContain(logCaptureWithInbox.Entries, e => e.EventId.Id == 3404);
        }
    }

    [Fact]
    public async Task CleanupCompletedSagas_DeletesOnlyExpiredCompleted_HostedAndBatchSafe()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        await InsertRawSagaAsync(db.ConnectionString, "s1", "active-old", "running", completedAtUtc: null, createdHoursAgo: 72);
        await InsertRawSagaAsync(db.ConnectionString, "s1", "done-old-1", SagaStates.Completed, completedHoursAgo: 48);
        await InsertRawSagaAsync(db.ConnectionString, "s1", "done-old-2", SagaStates.Completed, completedHoursAgo: 36);
        await InsertRawSagaAsync(db.ConnectionString, "s1", "done-old-3", SagaStates.Completed, completedHoursAgo: 30);
        await InsertRawSagaAsync(db.ConnectionString, "s1", "done-recent", SagaStates.Completed, completedHoursAgo: 1);

        // Verify ISagaCleanupStore is wired by AddAsterSqlServerOutboxStore and deletes in bounded batches.
        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddAsterSqlServerOutboxStore(db.ConnectionString);
                services.AddAsterMessagingCleanup(o =>
                {
                    o.Enabled = true;
                    o.Interval = TimeSpan.FromSeconds(10);
                    o.CompletedSagaRetention = TimeSpan.FromHours(24);
                    o.BatchSize = 2;
                    o.MaxBatchesPerRun = 10;
                });
            })
            .Build();

        await host.StartAsync();
        try
        {
            await WaitUntilAsync(async () =>
                await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[SagaStates] WHERE CompletedAtUtc IS NOT NULL AND CompletedAtUtc < DATEADD(hour, -24, SYSUTCDATETIME());") == 0);

            var remaining = await QueryStringsAsync(db.ConnectionString, "SELECT CorrelationId FROM [messaging].[SagaStates] ORDER BY CorrelationId;");
            Assert.Equal(["active-old", "done-recent"], remaining);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task DetachedUpdate_CrossScope_HonorsConcurrencyTokenTenantAndExistence()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        var services = new ServiceCollection();
        services.AddDbContext<SagaOrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
        services.AddAsterSqlServerOutboxStore(db.ConnectionString);
        services.AddAsterSagaStore<SagaOrdersDbContext>(o => o.Sagas.Add(typeof(OrderFulfillmentSaga)));

        await using var sp = services.BuildServiceProvider();

        await using (var seedScope = sp.CreateAsyncScope())
        {
            var store = seedScope.ServiceProvider.GetServices<ISagaStore>().Single();
            await store.Insert(
                new SagaInstance<OrderSagaData>(
                    "order-fulfillment",
                    "corr-detached",
                    SagaStates.Initial,
                    new OrderSagaData { OrderNumber = "ORD-DET", TotalSteps = 1 },
                    null,
                    null,
                    tenantId: Sentinel),
                CancellationToken.None);
        }

        SagaInstance<OrderSagaData>? staleSnapshot;
        await using (var loadScope = sp.CreateAsyncScope())
        {
            var store = loadScope.ServiceProvider.GetServices<ISagaStore>().Single();
            staleSnapshot = await store.Load<OrderSagaData>("order-fulfillment", "corr-detached", CancellationToken.None);
            Assert.NotNull(staleSnapshot);
        }

        // Cross-scope detached update with matching tenant & valid token succeeds.
        await using (var updateScope = sp.CreateAsyncScope())
        {
            var store = updateScope.ServiceProvider.GetServices<ISagaStore>().Single();
            var updated = new SagaInstance<OrderSagaData>(
                staleSnapshot.SagaName,
                staleSnapshot.CorrelationId,
                "step-2",
                new OrderSagaData { OrderNumber = "ORD-DET", TotalSteps = 2 },
                null,
                staleSnapshot.ConcurrencyToken,
                tenantId: Sentinel);
            await store.Update(updated, CancellationToken.None);
        }

        // Detached update using the stale concurrency token must throw SagaConcurrencyException.
        await using (var staleScope = sp.CreateAsyncScope())
        {
            var store = staleScope.ServiceProvider.GetServices<ISagaStore>().Single();
            var staleAttempt = new SagaInstance<OrderSagaData>(
                staleSnapshot.SagaName,
                staleSnapshot.CorrelationId,
                "step-3",
                new OrderSagaData { OrderNumber = "ORD-DET", TotalSteps = 3 },
                null,
                staleSnapshot.ConcurrencyToken,
                tenantId: Sentinel);
            await Assert.ThrowsAsync<SagaConcurrencyException>(() => store.Update(staleAttempt, CancellationToken.None));
        }

        // Detached cross-tenant update must throw MessageRejectedException without leaking Sentinel.
        await using (var tenantScope = sp.CreateAsyncScope())
        {
            var store = tenantScope.ServiceProvider.GetServices<ISagaStore>().Single();
            var latest = await store.Load<OrderSagaData>("order-fulfillment", "corr-detached", CancellationToken.None);
            Assert.NotNull(latest);

            var crossTenant = new SagaInstance<OrderSagaData>(
                latest.SagaName,
                latest.CorrelationId,
                "step-4",
                latest.Data,
                null,
                latest.ConcurrencyToken,
                tenantId: "other-tenant");
            var ex = await Assert.ThrowsAsync<MessageRejectedException>(() => store.Update(crossTenant, CancellationToken.None));
            Assert.DoesNotContain(Sentinel, ex.ToString(), StringComparison.Ordinal);
        }

        // Detached update for non-existent saga throws SagaConcurrencyException.
        await using (var missingScope = sp.CreateAsyncScope())
        {
            var store = missingScope.ServiceProvider.GetServices<ISagaStore>().Single();
            var missing = new SagaInstance<OrderSagaData>(
                "order-fulfillment",
                "corr-does-not-exist",
                "step-1",
                new OrderSagaData { OrderNumber = "ORD-NONE" },
                null,
                new byte[] { 1, 2, 3, 4, 5, 6, 7, 8 });
            await Assert.ThrowsAsync<SagaConcurrencyException>(() => store.Update(missing, CancellationToken.None));
        }
    }

    [Fact]
    public async Task CleanupCompletedSagas_NullRetention_RetainsCompletedSagas()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await InsertRawSagaAsync(db.ConnectionString, "s1", "done-very-old", SagaStates.Completed, completedHoursAgo: 720);

        var store = new SqlServerMessagingCleanupStore(db.ConnectionString, "messaging");
        var service = new MessagingCleanupService(
            Microsoft.Extensions.Options.Options.Create(new MessagingCleanupOptions
            {
                Enabled = true,
                CompletedSagaRetention = null,
                BatchSize = 10,
                MaxBatchesPerRun = 10,
            }),
            store,
            store);

        var deleted = await service.RunOnceAsync(CancellationToken.None);
        Assert.Equal(0, deleted);
        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[SagaStates] WHERE CorrelationId = N'done-very-old';"));
    }

    private static async Task InsertRawSagaAsync(
        string connectionString,
        string sagaName,
        string correlationId,
        string state,
        DateTime? completedAtUtc = null,
        int? completedHoursAgo = null,
        int createdHoursAgo = 1)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            INSERT INTO [messaging].[SagaStates]
                (SagaName, CorrelationId, TenantId, CurrentState, Data, CreatedAtUtc, UpdatedAtUtc, CompletedAtUtc)
            VALUES
                (@sagaName, @correlationId, NULL, @state, N'{}',
                 DATEADD(hour, -@createdHrs, SYSUTCDATETIME()),
                 DATEADD(hour, -@createdHrs, SYSUTCDATETIME()),
                 CASE
                     WHEN @completedAt IS NOT NULL THEN @completedAt
                     WHEN @completedHrs IS NOT NULL THEN DATEADD(hour, -@completedHrs, SYSUTCDATETIME())
                     ELSE NULL
                 END);
            """;
        cmd.Parameters.Add("@sagaName", SqlDbType.NVarChar, 200).Value = sagaName;
        cmd.Parameters.Add("@correlationId", SqlDbType.NVarChar, 128).Value = correlationId;
        cmd.Parameters.Add("@state", SqlDbType.NVarChar, 128).Value = state;
        cmd.Parameters.Add("@createdHrs", SqlDbType.Int).Value = createdHoursAgo;
        cmd.Parameters.Add("@completedAt", SqlDbType.DateTime2).Value = completedAtUtc.HasValue ? completedAtUtc.Value : DBNull.Value;
        cmd.Parameters.Add("@completedHrs", SqlDbType.Int).Value = completedHoursAgo.HasValue ? completedHoursAgo.Value : DBNull.Value;
        await cmd.ExecuteNonQueryAsync();
    }

    private static async Task WaitUntilAsync(Func<Task<bool>> predicate, TimeSpan? timeout = null)
    {
        var deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(10));
        while (!await predicate())
        {
            if (DateTime.UtcNow >= deadline)
            {
                throw new TimeoutException("Condition was not satisfied before timeout.");
            }

            await Task.Delay(25);
        }
    }

    private static async Task<List<string>> QueryStringsAsync(string connectionString, string sql)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync();
        return await QueryStringsAsync(conn, sql);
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

    public sealed class OrderSagaData
    {
        public string OrderNumber { get; set; } = string.Empty;

        public int TotalSteps { get; set; }

        public bool StepACompleted { get; set; }

        public bool StepBCompleted { get; set; }
    }

    private sealed class OrderFulfillmentSaga;

    private sealed class OtherSaga;

    private sealed record DeadLetterSignal(TaskCompletionSource Completed);

    private sealed class TxSagaDeadLetterObserver(DeadLetterSignal signal) : IDeadLetterObserver
    {
        public Task OnDeadLettering(DeadLetterContext context, CancellationToken cancellationToken)
        {
            signal.Completed.TrySetResult();
            return Task.CompletedTask;
        }
    }

    private sealed class TxSagaBridgeConsumer(
        SagaOrdersDbContext db,
        IOutboxPublisher<SagaOrdersDbContext> outbox,
        IEnumerable<ISagaStore> sagaStores) : IConsumer<OrderCreatedEvent>
    {
        public async Task Consume(ConsumeContext<OrderCreatedEvent> context)
        {
            var store = sagaStores.Single(s => s.CanStore(typeof(TxSagaBridgeConsumer)));

            db.Orders.Add(new OrderRecord
            {
                Id = context.Message.OrderId,
                OrderNumber = context.Message.OrderNumber,
                Amount = context.Message.Amount,
            });

            await outbox.EnqueueAsync(
                new StockReservedEvent(context.Message.OrderId, context.Message.OrderNumber),
                cancellationToken: context.CancellationToken);

            await store.Insert(
                new SagaInstance<OrderSagaData>(
                    "tx-saga-bridge",
                    context.Message.OrderNumber,
                    "reserved",
                    new OrderSagaData { OrderNumber = context.Message.OrderNumber, TotalSteps = 1 },
                    completedAtUtc: null,
                    concurrencyToken: null,
                    tenantId: context.Envelope.TenantId),
                context.CancellationToken);
        }
    }

    private sealed class SagaOrdersDbContext(DbContextOptions<SagaOrdersDbContext> options) : DbContext(options)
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
            modelBuilder.ConfigureAsterSagaEntities(excludeFromMigrations: true);
        }
    }

    private sealed class SagaInventoryDbContext(DbContextOptions<SagaInventoryDbContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureAsterOutboxEntities(excludeFromMigrations: true);
            modelBuilder.ConfigureAsterInboxEntities(excludeFromMigrations: true);
            modelBuilder.ConfigureAsterSagaEntities(excludeFromMigrations: true);
        }
    }

    private sealed class SagaCustomSchemaDbContext(DbContextOptions<SagaCustomSchemaDbContext> options) : DbContext(options)
    {
        protected override void OnModelCreating(ModelBuilder modelBuilder)
        {
            modelBuilder.ConfigureAsterSagaEntities(schema: "custom_saga", excludeFromMigrations: true);
        }
    }
}
