using System.Collections;
using System.Data;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.PostgreSql;
using Aster.Messaging.Sagas;
using Aster.Messaging.Transport.InMemory;
using Dapper;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Npgsql;

namespace Aster.Messaging.Persistence.Dapper.PostgreSql.IntegrationTests;

[Collection(DapperPostgreSqlTestGroup.Name)]
public sealed class DapperPostgreSqlProviderIntegrationTests(DapperPostgreSqlContainerFixture fixture)
{
    [AsterMessage("dapper.pg.order-created", 1)]
    public sealed record DapperPgOrderCreated(Guid OrderId, string OrderNumber, decimal Amount);

    [AsterMessage("dapper.pg.order-confirmed", 1)]
    public sealed record DapperPgOrderConfirmed(string OrderNumber);

    public sealed class TestPgSagaState
    {
        public string OrderNumber { get; set; } = string.Empty;
        public bool Confirmed { get; set; }
    }

    public sealed class AmbientPgState
    {
        private int _consumerCalls;
        private int _outerSettled;
        public bool ShouldFail { get; set; }
        public int ConsumerCalls => Volatile.Read(ref _consumerCalls);
        public void IncrementCalls() => Interlocked.Increment(ref _consumerCalls);
        public void OnOuterSettled()
        {
            if (Interlocked.Increment(ref _outerSettled) >= 2)
            {
                SecondSettled.TrySetResult();
            }
        }
        public TaskCompletionSource Done { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource SecondSettled { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    public sealed class AmbientPgOuterObserverMiddleware(AmbientPgState state) : IConsumeMiddleware
    {
        public async Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
        {
            try
            {
                await next();
            }
            finally
            {
                state.OnOuterSettled();
            }
        }
    }

    public sealed class AmbientPgConsumer(
        IDapperConsumeSession session,
        IDapperOutboxPublisher outbox,
        IEnumerable<ISagaStore> sagaStores,
        AmbientPgState state) : IConsumer<DapperPgOrderCreated>
    {
        public async Task Consume(ConsumeContext<DapperPgOrderCreated> context)
        {
            state.IncrementCalls();
            Assert.True(session.IsActive);
            Assert.NotNull(session.Connection);
            Assert.NotNull(session.Transaction);

            await session.Connection!.ExecuteAsync(
                "INSERT INTO \"orders\".\"OrderRecords\" (\"Id\", \"OrderNumber\", \"Amount\") VALUES (@Id, @OrderNumber, @Amount);",
                new { Id = context.Message.OrderId, context.Message.OrderNumber, context.Message.Amount },
                session.Transaction);

            var sagaStore = sagaStores.Last();
            await sagaStore.Insert(
                new SagaInstance<TestPgSagaState>(
                    "dapper-pg-saga",
                    context.Message.OrderNumber,
                    "created",
                    new TestPgSagaState { OrderNumber = context.Message.OrderNumber, Confirmed = false },
                    null,
                    null,
                    context.Envelope.TenantId),
                context.CancellationToken);

            await outbox.EnqueueAsync(new DapperPgOrderConfirmed(context.Message.OrderNumber), context.CancellationToken);

            if (state.ShouldFail)
            {
                throw new InvalidOperationException("Simulated PG consumer failure inside ambient transaction.");
            }

            state.Done.TrySetResult();
        }
    }

    [Fact]
    public async Task SchemaInitializer_IsIdempotent_UnderConcurrency_And_CreatesSequenceAndVersionTable()
    {
        await using var db = await fixture.CreateDatabaseAsync(initializeDapperSchema: false, schema: "custom_pg_msg");

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterDapperPostgreSql(db.ConnectionString, o => o.Schema = "custom_pg_msg");
        await using var sp = services.BuildServiceProvider();

        var init = sp.GetRequiredService<IDapperMessagingSchemaInitializer>();
        await Task.WhenAll(init.EnsureSchemaAsync(), init.EnsureSchemaAsync());
        await init.EnsureSchemaAsync();

        var versionCount = await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"custom_pg_msg\".\"__AsterDapperSchemaVersions\";");
        var hasSeq = await db.QueryScalarAsync<int>("""
            SELECT COUNT(*) FROM information_schema.columns
            WHERE table_schema = 'custom_pg_msg' AND table_name = 'OutboxDeliveries' AND column_name = 'Sequence';
            """);
        Assert.Equal(1, versionCount);
        Assert.Equal(1, hasSeq);
    }

    [Fact]
    public async Task StartupValidator_Fails_When_Schema_Or_Sequence_Missing()
    {
        await using var emptyDb = await fixture.CreateDatabaseAsync(initializeDapperSchema: false);

        using var hostMissing = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddAsterMessaging(m => m.AddTransport<InMemoryTransport>("mem"));
                services.AddAsterDapperPostgreSql(emptyDb.ConnectionString);
            })
            .Build();

        var ex1 = await Assert.ThrowsAsync<InvalidOperationException>(() => hostMissing.StartAsync());
        Assert.Contains("does not exist", ex1.Message, StringComparison.OrdinalIgnoreCase);

        await using var partialDb = await fixture.CreateDatabaseAsync(initializeDapperSchema: true);
        await partialDb.ExecuteSqlAsync("""
            DROP INDEX "messaging"."IX_OutboxDeliveries_Claim";
            ALTER TABLE "messaging"."OutboxDeliveries" DROP COLUMN "Sequence";
            """);

        using var hostMissingSeq = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddAsterMessaging(m => m.AddTransport<InMemoryTransport>("mem"));
                services.AddAsterDapperPostgreSql(partialDb.ConnectionString);
            })
            .Build();

        var ex2 = await Assert.ThrowsAsync<InvalidOperationException>(() => hostMissingSeq.StartAsync());
        Assert.Contains("Sequence", ex2.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task Interop_EfMigrations_And_Dapper_Work_Bidirectionally()
    {
        await using var efDb = await fixture.CreateDatabaseAsync(initializeDapperSchema: false, migrateEfSchema: true);
        await efDb.EnsureBusinessTablesAsync();

        using var dapperHost = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddMessageContract<DapperPgOrderCreated>();
                    m.AddMessageContract<DapperPgOrderConfirmed>();
                });
                services.AddAsterDapperPostgreSql(efDb.ConnectionString, o => o.DefaultTransport = "mem");
                services.AddAsterDapperSagaStore(o => o.Sagas.Add(typeof(TestPgSagaState)));
            })
            .Build();

        await dapperHost.StartAsync();
        try
        {
            var dapperPublisher = dapperHost.Services.GetRequiredService<IDapperOutboxPublisher>();
            var dapperStore = dapperHost.Services.GetRequiredService<IOutboxStore>();
            var dapperSagaStore = dapperHost.Services.GetServices<ISagaStore>().Single();

            await using (var conn = new NpgsqlConnection(efDb.ConnectionString))
            {
                await conn.OpenAsync();
                await using var tx = await conn.BeginTransactionAsync();
                await dapperPublisher.EnqueueAsync(conn, tx, new DapperPgOrderCreated(Guid.NewGuid(), "INTEROP-PG-1", 42m));
                await tx.CommitAsync();
            }

            await dapperSagaStore.Insert(
                new SagaInstance<TestPgSagaState>(
                    "interop-pg-saga",
                    "INTEROP-PG-1",
                    "open",
                    new TestPgSagaState { OrderNumber = "INTEROP-PG-1", Confirmed = false },
                    null,
                    null,
                    tenantId: "tenant-pg"),
                CancellationToken.None);

            var efServices = new ServiceCollection();
            efServices.AddLogging();
            efServices.AddDbContext<DapperPgInteropOrdersDbContext>(o => o.UseNpgsql(efDb.ConnectionString));
            efServices.AddAsterMessaging(m =>
            {
                m.AddTransport<InMemoryTransport>("mem");
                m.AddMessageContract<DapperPgOrderCreated>();
                m.AddMessageContract<DapperPgOrderConfirmed>();
            });
            efServices.AddAsterPostgreSqlOutboxStore(efDb.ConnectionString);
            efServices.AddAsterOutbox<DapperPgInteropOrdersDbContext>(o => o.DefaultTransport = "mem");
            efServices.AddAsterSagaStore<DapperPgInteropOrdersDbContext>(o => o.Sagas.Add(typeof(TestPgSagaState)));

            await using var efSp = efServices.BuildServiceProvider();
            var efOutboxStore = efSp.GetRequiredService<IOutboxStore>();
            var efClaimed = await efOutboxStore.Claim(10, TimeSpan.FromMinutes(1), ["mem"]);
            var claimedOne = Assert.Single(efClaimed);
            Assert.Equal("publish:dapper.pg.order-created/v1", claimedOne.Destination);
            Assert.True(await efOutboxStore.MarkPublished(claimedOne.DeliveryId, claimedOne.LeaseToken));

            await using (var scope = efSp.CreateAsyncScope())
            {
                var efPublisher = scope.ServiceProvider.GetRequiredService<IOutboxPublisher<DapperPgInteropOrdersDbContext>>();
                var efDbCtx = scope.ServiceProvider.GetRequiredService<DapperPgInteropOrdersDbContext>();
                var efSagaStore = scope.ServiceProvider.GetServices<ISagaStore>().Single();

                var loaded = await efSagaStore.Load<TestPgSagaState>("interop-pg-saga", "INTEROP-PG-1", CancellationToken.None);
                Assert.NotNull(loaded);
                Assert.Equal("tenant-pg", loaded.TenantId);
                loaded.Data.Confirmed = true;
                await efSagaStore.Update(
                    new SagaInstance<TestPgSagaState>("interop-pg-saga", "INTEROP-PG-1", "done", loaded.Data, DateTimeOffset.UtcNow, loaded.ConcurrencyToken, "tenant-pg"),
                    CancellationToken.None);

                await efPublisher.EnqueueAsync(efDbCtx, new DapperPgOrderConfirmed("INTEROP-PG-1"));
                await efDbCtx.SaveChangesAsync();
            }

            var dapperClaimed = await dapperStore.Claim(10, TimeSpan.FromMinutes(1), ["mem"]);
            var item = Assert.Single(dapperClaimed);
            Assert.Equal("publish:dapper.pg.order-confirmed/v1", item.Destination);
            Assert.True(await dapperStore.MarkPublished(item.DeliveryId, item.LeaseToken));

            var finalSaga = await dapperSagaStore.Load<TestPgSagaState>("interop-pg-saga", "INTEROP-PG-1", CancellationToken.None);
            Assert.NotNull(finalSaga);
            Assert.Equal("done", finalSaga.State);
            Assert.True(finalSaga.Data.Confirmed);
        }
        finally
        {
            await dapperHost.StopAsync();
        }
    }

    [Fact]
    public async Task CallerTransaction_And_CopyBinaryVsMixedNotBefore_PreserveFifoOrder()
    {
        await using var db = await fixture.CreateDatabaseAsync(initializeDapperSchema: true);
        await db.EnsureBusinessTablesAsync();

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddMessageContract<DapperPgOrderCreated>();
        });
        services.AddAsterDapperPostgreSql(db.ConnectionString, o => o.DefaultTransport = "mem");
        await using var sp = services.BuildServiceProvider();

        var publisher = sp.GetRequiredService<IDapperOutboxPublisher>();
        var batchPublisher = sp.GetRequiredService<IDapperOutboxBatchPublisher>();
        var store = sp.GetRequiredService<IOutboxStore>();

        // 1. Caller rollback rolls back both business row and outbox row.
        await using (var conn = new NpgsqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();
            await conn.ExecuteAsync(
                "INSERT INTO \"orders\".\"OrderRecords\" (\"Id\", \"OrderNumber\", \"Amount\") VALUES (@Id, @OrderNumber, @Amount);",
                new { Id = Guid.NewGuid(), OrderNumber = "PG-ROLLBACK-1", Amount = 10m },
                tx);
            await publisher.EnqueueAsync(conn, tx, new DapperPgOrderCreated(Guid.NewGuid(), "PG-ROLLBACK-1", 10m));
            await tx.RollbackAsync();
        }

        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"orders\".\"OrderRecords\";"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxMessages\";"));

        // 2. Batch >= 32 (50 items) uses COPY BINARY and preserves strict FIFO sequence.
        var bulkEvents = Enumerable.Range(0, 50)
            .Select(i => new DapperPgOrderCreated(Guid.NewGuid(), $"PG-BULK-{i:D3}", 100m + i))
            .ToArray();
        await using (var conn = new NpgsqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();
            await batchPublisher.EnqueueBatchAsync(conn, tx, bulkEvents, e => new DapperOutboxPublishOptions { MessageId = e.OrderNumber });
            await tx.CommitAsync();
        }

        var claimedBulk = await store.Claim(100, TimeSpan.FromMinutes(1), ["mem"]);
        Assert.Equal(50, claimedBulk.Count);
        Assert.Equal(bulkEvents.Select(e => e.OrderNumber).ToArray(), claimedBulk.Select(c => c.Envelope.MessageId).ToArray());
        foreach (var c in claimedBulk)
        {
            Assert.True(await store.MarkPublished(c.DeliveryId, c.LeaseToken));
        }

        // 3. Batch >= 32 (34 items) with mixed null & future NotBefore uses multi-row fallback safely.
        var mixedEvents = Enumerable.Range(0, 34)
            .Select(i => new DapperPgOrderCreated(Guid.NewGuid(), $"PG-MIX-{i:D3}", 200m + i))
            .ToArray();
        await using (var conn = new NpgsqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();
            await batchPublisher.EnqueueBatchAsync(
                conn,
                tx,
                mixedEvents,
                e => new DapperOutboxPublishOptions
                {
                    MessageId = e.OrderNumber,
                    NotBefore = e.OrderNumber.EndsWith('0') ? null : DateTimeOffset.UtcNow.AddHours(2),
                });
            await tx.CommitAsync();
        }

        var immediateMixed = await store.Claim(100, TimeSpan.FromMinutes(1), ["mem"]);
        Assert.Equal(4, immediateMixed.Count); // PG-MIX-000, 010, 020, 030
    }

    [Fact]
    public async Task AmbientConsumeSession_CheckFirst_And_RollbackAtomicity()
    {
        await using var db = await fixture.CreateDatabaseAsync(initializeDapperSchema: true);
        await db.EnsureBusinessTablesAsync();

        var state = new AmbientPgState { ShouldFail = false };

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddSingleton(state);
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddMessageContract<DapperPgOrderCreated>();
                    m.AddMessageContract<DapperPgOrderConfirmed>();
                    m.AddConsumer<AmbientPgConsumer>();
                    m.ConfigureEndpoint<AmbientPgConsumer>(e => e.Name = "pg-orders-inbox");
                    m.UseConsumeMiddleware<AmbientPgOuterObserverMiddleware>(ConsumeMiddlewarePosition.Outer);
                });
                services.AddAsterDapperPostgreSql(db.ConnectionString, o => o.DefaultTransport = "mem");
                services.AddAsterDapperInbox(o =>
                {
                    o.Consumers.Add(typeof(AmbientPgConsumer));
                    o.DuplicateCheck = InboxDuplicateCheck.CheckFirst;
                });
                services.AddAsterDapperSagaStore(o => o.Sagas.Add(typeof(TestPgSagaState)));
            })
            .Build();

        await host.StartAsync();
        try
        {
            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
            await publisher.Publish(
                new DapperPgOrderCreated(Guid.NewGuid(), "PG-AMB-1", 88m),
                new PublishOptions { MessageId = "pg-amb-1", TenantId = "tenant-pg" });
            await state.Done.Task.WaitAsync(TimeSpan.FromSeconds(10));

            Assert.Equal(1, state.ConsumerCalls);
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"orders\".\"OrderRecords\" WHERE \"OrderNumber\" = 'PG-AMB-1';"));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"InboxMessages\" WHERE \"MessageId\" = 'pg-amb-1';"));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"SagaStates\" WHERE \"CorrelationId\" = 'PG-AMB-1';"));

            // Duplicate delivery must be suppressed cleanly.
            await publisher.Publish(
                new DapperPgOrderCreated(Guid.NewGuid(), "PG-AMB-1", 88m),
                new PublishOptions { MessageId = "pg-amb-1", TenantId = "tenant-pg" });
            await state.SecondSettled.Task.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(1, state.ConsumerCalls);

            // Failure rolls back everything.
            state.ShouldFail = true;
            await publisher.Publish(
                new DapperPgOrderCreated(Guid.NewGuid(), "PG-AMB-FAIL", 99m),
                new PublishOptions { MessageId = "pg-amb-fail", TenantId = "tenant-pg" });

            var dlq = host.Services.GetRequiredService<IDeadLetterAdmin>();
            var deadline = DateTime.UtcNow.AddSeconds(10);
            while ((await dlq.Inspect("mem", "pg-orders-inbox", 10)).Count == 0 && DateTime.UtcNow < deadline)
            {
                await Task.Delay(30);
            }

            Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"orders\".\"OrderRecords\" WHERE \"OrderNumber\" = 'PG-AMB-FAIL';"));
            Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"InboxMessages\" WHERE \"MessageId\" = 'pg-amb-fail';"));
            Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"SagaStates\" WHERE \"CorrelationId\" = 'PG-AMB-FAIL';"));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task UnsafeConnectionString_ForcesIncludeErrorDetailOff_And_Logs3704_WithoutLeakingSecrets()
    {
        await using var db = await fixture.CreateDatabaseAsync(initializeDapperSchema: true, includeErrorDetailFalse: false);
        var unsafeConnStr = new NpgsqlConnectionStringBuilder(db.ConnectionString)
        {
            IncludeErrorDetail = true,
        }.ConnectionString;

        var loggerProvider = new CapturingLoggerProvider();
        var services = new ServiceCollection();
        services.AddLogging(b => b.AddProvider(loggerProvider));
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddMessageContract<DapperPgOrderCreated>();
        });
        services.AddAsterDapperPostgreSql(unsafeConnStr, o => o.DefaultTransport = "mem");

        await using var sp = services.BuildServiceProvider();
        var store = sp.GetRequiredService<IOutboxStore>();
        var claimed = await store.Claim(10, TimeSpan.FromMinutes(1), ["mem"]);
        Assert.Empty(claimed);

        Assert.Contains(loggerProvider.Logs, static l => l.EventId == 3704 && l.Level == LogLevel.Warning);
        Assert.DoesNotContain(loggerProvider.Logs, static l => l.Message.Contains("AsterPg!Passw0rd2026", StringComparison.Ordinal));
    }

    [Fact]
    public async Task SagaStore_VersionRotatesEachUpdate_EnforcesTenantIsolation_And_RejectsStaleToken()
    {
        await using var db = await fixture.CreateDatabaseAsync(initializeDapperSchema: true);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m => m.AddTransport<InMemoryTransport>("mem"));
        services.AddAsterDapperPostgreSql(db.ConnectionString, o => o.DefaultTransport = "mem");
        services.AddAsterDapperSagaStore(o => o.Sagas.Add(typeof(TestPgSagaState)));
        await using var sp = services.BuildServiceProvider();

        var sagaStore = sp.GetServices<ISagaStore>().Single();
        await sagaStore.Insert(
            new SagaInstance<TestPgSagaState>(
                "dapper-pg-saga",
                "corr-pg-rot",
                "active",
                new TestPgSagaState { OrderNumber = "ORD-PG-1", Confirmed = false },
                completedAtUtc: null,
                concurrencyToken: null,
                tenantId: "Tenant-PG-Secret"),
            CancellationToken.None);

        var loaded1 = await sagaStore.Load<TestPgSagaState>("dapper-pg-saga", "corr-pg-rot", CancellationToken.None);
        Assert.NotNull(loaded1);
        var v1 = Assert.IsType<byte[]>(loaded1.ConcurrencyToken);
        Assert.Equal(16, v1.Length);

        var crossTenant = new SagaInstance<TestPgSagaState>(
            loaded1.SagaName,
            loaded1.CorrelationId,
            "done",
            loaded1.Data,
            null,
            v1,
            tenantId: "tenant-pg-other");
        var tenantEx = await Assert.ThrowsAsync<MessageRejectedException>(() => sagaStore.Update(crossTenant, CancellationToken.None));
        Assert.DoesNotContain("Tenant-PG-Secret", tenantEx.ToString(), StringComparison.OrdinalIgnoreCase);

        loaded1.State = "step-2";
        loaded1.Data.Confirmed = true;
        await sagaStore.Update(loaded1, CancellationToken.None);

        var loaded2 = await sagaStore.Load<TestPgSagaState>("dapper-pg-saga", "corr-pg-rot", CancellationToken.None);
        Assert.NotNull(loaded2);
        var v2 = Assert.IsType<byte[]>(loaded2.ConcurrencyToken);
        Assert.Equal(16, v2.Length);
        Assert.False(v1.AsSpan().SequenceEqual(v2));

        var stale = new SagaInstance<TestPgSagaState>(
            loaded2.SagaName,
            loaded2.CorrelationId,
            "done",
            loaded2.Data,
            DateTimeOffset.UtcNow,
            v1,
            tenantId: "Tenant-PG-Secret");
        await Assert.ThrowsAsync<SagaConcurrencyException>(() => sagaStore.Update(stale, CancellationToken.None));
    }

    [Fact]
    public async Task CancelScheduled_Over128_And_EnlistFalse_AmbientTransactionScopeRollback()
    {
        await using var db = await fixture.CreateDatabaseAsync(initializeDapperSchema: true);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddMessageContract<DapperPgOrderCreated>();
        });
        services.AddAsterDapperPostgreSql(db.ConnectionString, o => o.DefaultTransport = "mem");
        await using var sp = services.BuildServiceProvider();

        var publisher = sp.GetRequiredService<IDapperOutboxPublisher>();
        var store = sp.GetRequiredService<IOutboxStore>();
        var admin = sp.GetRequiredService<IOutboxAdmin>();

        var prefix128 = new string('p', 96) + Guid.NewGuid().ToString("N");
        await using (var conn = new NpgsqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();
            await publisher.EnqueueAsync(
                conn,
                tx,
                new DapperPgOrderCreated(Guid.NewGuid(), "PG-SCHED-128", 10m),
                new DapperOutboxPublishOptions { MessageId = prefix128, NotBefore = DateTimeOffset.UtcNow.AddHours(1) });
            await tx.CommitAsync();
        }

        Assert.False(await admin.CancelScheduled(prefix128 + "x"));
        Assert.True(await admin.CancelScheduled(prefix128));
        Assert.False(await admin.CancelScheduled(prefix128));

        await using (var conn = new NpgsqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();
            await publisher.EnqueueAsync(
                conn,
                tx,
                new DapperPgOrderCreated(Guid.NewGuid(), "PG-ENLIST-1", 11m),
                new DapperOutboxPublishOptions { MessageId = "enlist-pg-1" });
            await tx.CommitAsync();
        }

        using (var scope = new System.Transactions.TransactionScope(System.Transactions.TransactionScopeAsyncFlowOption.Enabled))
        {
            var claimed = Assert.Single(await store.Claim(1, TimeSpan.FromMinutes(1), ["mem"]));
            Assert.True(await store.MarkPublished(claimed.DeliveryId, claimed.LeaseToken));
        }

        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxDeliveries\" WHERE \"Status\" = 2;"));
    }

    [Fact]
    public async Task WrappedConnection_SupportsSmallAndLargeBatch_AndAllStoreOperations()
    {
        await using var db = await fixture.CreateDatabaseAsync(initializeDapperSchema: true);
        var loggerProvider = new CapturingLoggerProvider();

        var services = new ServiceCollection();
        services.AddLogging(b => b.AddProvider(loggerProvider));
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddMessageContract<DapperPgOrderCreated>();
        });
        services.AddAsterDapperPostgreSql(o =>
        {
            o.DefaultTransport = "mem";
            o.ConnectionFactory = _ => new PassThroughDbConnection(new NpgsqlConnection(db.ConnectionString));
        });
        services.AddAsterDapperSagaStore(o => o.Sagas.Add(typeof(TestPgSagaState)));
        await using var sp = services.BuildServiceProvider();

        var publisher = sp.GetRequiredService<IDapperOutboxPublisher>();
        var batchPublisher = sp.GetRequiredService<IDapperOutboxBatchPublisher>();
        var store = sp.GetRequiredService<IOutboxStore>();
        var batchStore = sp.GetRequiredService<IOutboxBatchStore>();
        var admin = sp.GetRequiredService<IOutboxAdmin>();
        var cleanup = sp.GetRequiredService<IMessagingCleanupStore>();
        var sagaStore = sp.GetServices<ISagaStore>().Single();

        await using (var wrappedConn = new PassThroughDbConnection(new NpgsqlConnection(db.ConnectionString)))
        {
            await wrappedConn.OpenAsync();
            await using var wrappedTx = await wrappedConn.BeginTransactionAsync();

            await publisher.EnqueueAsync(
                wrappedConn,
                wrappedTx,
                new DapperPgOrderCreated(Guid.NewGuid(), "PG-WRAP-SINGLE", 1m),
                new DapperOutboxPublishOptions { MessageId = "pg-wrap-single" });

            var smallBatch = Enumerable.Range(0, 5)
                .Select(i => new DapperPgOrderCreated(Guid.NewGuid(), $"PG-WRAP-SM-{i:D2}", 10m + i))
                .ToArray();
            await batchPublisher.EnqueueBatchAsync(
                wrappedConn,
                wrappedTx,
                smallBatch,
                e => new DapperOutboxPublishOptions { MessageId = e.OrderNumber });

            var largeBatch = Enumerable.Range(0, 40)
                .Select(i => new DapperPgOrderCreated(Guid.NewGuid(), $"PG-WRAP-LG-{i:D2}", 100m + i))
                .ToArray();
            await batchPublisher.EnqueueBatchAsync(
                wrappedConn,
                wrappedTx,
                largeBatch,
                e => new DapperOutboxPublishOptions { MessageId = e.OrderNumber });

            await wrappedTx.CommitAsync();
        }

        Assert.Contains(loggerProvider.Logs, static l => l.EventId == 3708 && l.Level == LogLevel.Warning);

        var claimed = await store.Claim(100, TimeSpan.FromMinutes(1), ["mem"]);
        Assert.Equal(46, claimed.Count);
        Assert.Equal("pg-wrap-single", claimed[0].Envelope.MessageId);
        Assert.Equal("PG-WRAP-SM-00", claimed[1].Envelope.MessageId);
        Assert.Equal("PG-WRAP-LG-39", claimed[45].Envelope.MessageId);

        Assert.True(await store.ReleaseLease(claimed[0].DeliveryId, claimed[0].LeaseToken));
        var reclaimedSingle = Assert.Single(await store.Claim(1, TimeSpan.FromMinutes(1), ["mem"]));
        Assert.True(await store.MarkDeadLettered(reclaimedSingle.DeliveryId, reclaimedSingle.LeaseToken, "wrap-dlq"));
        var dlq = await admin.GetDeadLettered(10);
        Assert.Single(dlq);
        Assert.Equal(1, await admin.Replay([dlq[0].DeliveryId]));

        var lost = await batchStore.MarkPublishedBatch(
            claimed.Skip(1).Select(c => new OutboxLeaseRef(c.DeliveryId, c.LeaseToken)).ToArray());
        Assert.Empty(lost);

        _ = await cleanup.DeletePublishedOlderThan(TimeSpan.FromDays(1), 100);

        await sagaStore.Insert(
            new SagaInstance<TestPgSagaState>("pg-wrap-saga", "pg-wrap-corr-1", "active", new TestPgSagaState { OrderNumber = "W1" }, null, null),
            CancellationToken.None);
        var loaded = await sagaStore.Load<TestPgSagaState>("pg-wrap-saga", "pg-wrap-corr-1", CancellationToken.None);
        Assert.NotNull(loaded);
        loaded.Data.Confirmed = true;
        await sagaStore.Update(loaded, CancellationToken.None);
    }

    [Fact]
    public async Task Enqueue_WhenDeliveryInsertFails_CaughtAndCommitted_LeavesNoOrphanOutboxMessage()
    {
        await using var db = await fixture.CreateDatabaseAsync(initializeDapperSchema: true);
        await db.EnsureBusinessTablesAsync();
        await db.ExecuteSqlAsync("""
            ALTER TABLE "messaging"."OutboxDeliveries"
            ADD CONSTRAINT "CK_TestFailDelivery" CHECK ("Destination" NOT LIKE '%fail-delivery%');
            """);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddMessageContract<DapperPgOrderCreated>();
        });
        services.AddAsterDapperPostgreSql(db.ConnectionString, o => o.DefaultTransport = "mem");
        await using var sp = services.BuildServiceProvider();

        var publisher = sp.GetRequiredService<IDapperOutboxPublisher>();
        var batchPublisher = sp.GetRequiredService<IDapperOutboxBatchPublisher>();

        // 1. Single enqueue failure caught and committed
        await using (var conn = new NpgsqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();
            await conn.ExecuteAsync(
                "INSERT INTO \"orders\".\"OrderRecords\" (\"Id\", \"OrderNumber\", \"Amount\") VALUES (@Id, @OrderNumber, @Amount);",
                new { Id = Guid.NewGuid(), OrderNumber = "PG-BIZ-SINGLE-1", Amount = 5m },
                tx);

            await Assert.ThrowsAsync<PostgresException>(() =>
                publisher.EnqueueAsync(
                    conn,
                    tx,
                    new DapperPgOrderCreated(Guid.NewGuid(), "PG-FAIL-1", 5m),
                    new DapperOutboxPublishOptions { MessageId = "pg-fail-single-1", SendTo = "fail-delivery" }));

            await tx.CommitAsync();
        }

        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"orders\".\"OrderRecords\" WHERE \"OrderNumber\" = 'PG-BIZ-SINGLE-1';"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxMessages\";"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxDeliveries\";"));

        // 2. Multi-row batch (< 32) failure caught and committed
        var smallBatch = Enumerable.Range(0, 5)
            .Select(i => new DapperPgOrderCreated(Guid.NewGuid(), $"PG-FAIL-SM-{i}", 10m))
            .ToArray();
        await using (var conn = new NpgsqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();
            await conn.ExecuteAsync(
                "INSERT INTO \"orders\".\"OrderRecords\" (\"Id\", \"OrderNumber\", \"Amount\") VALUES (@Id, @OrderNumber, @Amount);",
                new { Id = Guid.NewGuid(), OrderNumber = "PG-BIZ-MULTI-1", Amount = 6m },
                tx);

            await Assert.ThrowsAsync<PostgresException>(() =>
                batchPublisher.EnqueueBatchAsync(
                    conn,
                    tx,
                    smallBatch,
                    e => new DapperOutboxPublishOptions
                    {
                        MessageId = e.OrderNumber,
                        SendTo = e.OrderNumber == "PG-FAIL-SM-4" ? "fail-delivery" : "ok-queue",
                    }));

            await tx.CommitAsync();
        }

        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"orders\".\"OrderRecords\" WHERE \"OrderNumber\" = 'PG-BIZ-MULTI-1';"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxMessages\";"));

        // 3. Bulk batch (>= 32, COPY BINARY) failure caught and committed
        var bulkBatch = Enumerable.Range(0, 35)
            .Select(i => new DapperPgOrderCreated(Guid.NewGuid(), $"PG-FAIL-LG-{i}", 20m))
            .ToArray();
        await using (var conn = new NpgsqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();
            await conn.ExecuteAsync(
                "INSERT INTO \"orders\".\"OrderRecords\" (\"Id\", \"OrderNumber\", \"Amount\") VALUES (@Id, @OrderNumber, @Amount);",
                new { Id = Guid.NewGuid(), OrderNumber = "PG-BIZ-BULK-1", Amount = 7m },
                tx);

            await Assert.ThrowsAsync<PostgresException>(() =>
                batchPublisher.EnqueueBatchAsync(
                    conn,
                    tx,
                    bulkBatch,
                    e => new DapperOutboxPublishOptions
                    {
                        MessageId = e.OrderNumber,
                        SendTo = e.OrderNumber == "PG-FAIL-LG-34" ? "fail-delivery" : "ok-queue",
                    }));

            await tx.CommitAsync();
        }

        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"orders\".\"OrderRecords\" WHERE \"OrderNumber\" = 'PG-BIZ-BULK-1';"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxMessages\";"));
    }

    [Fact]
    public async Task HugeTimeSpan_Claim_Reschedule_And_Cleanup_DoNotOverflow()
    {
        await using var db = await fixture.CreateDatabaseAsync(initializeDapperSchema: true);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddMessageContract<DapperPgOrderCreated>();
        });
        services.AddAsterDapperPostgreSql(db.ConnectionString, o => o.DefaultTransport = "mem");
        await using var sp = services.BuildServiceProvider();

        var publisher = sp.GetRequiredService<IDapperOutboxPublisher>();
        var store = sp.GetRequiredService<IOutboxStore>();
        var cleanup = sp.GetRequiredService<IMessagingCleanupStore>();
        var sagaCleanup = sp.GetRequiredService<ISagaCleanupStore>();

        await using (var conn = new NpgsqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();
            await publisher.EnqueueAsync(conn, tx, new DapperPgOrderCreated(Guid.NewGuid(), "HUGE-TS-1", 1m));
            await tx.CommitAsync();
        }

        var claimed = Assert.Single(await store.Claim(1, TimeSpan.FromDays(365 * 500), ["mem"]));
        Assert.True(await store.Reschedule(claimed.DeliveryId, claimed.LeaseToken, TimeSpan.FromDays(365 * 500), "huge-delay"));

        Assert.Equal(0, await cleanup.DeletePublishedOlderThan(TimeSpan.MaxValue, 10));
        Assert.Equal(0, await cleanup.DeleteProcessedInboxOlderThan(TimeSpan.MaxValue, 10));
        Assert.Equal(0, await sagaCleanup.DeleteCompletedSagasOlderThan(TimeSpan.MaxValue, 10));
    }

    [Fact]
    public async Task Enqueue_TwoEnqueuesInSameTransaction_SecondCancelledBeforeExecute_CaughtAndCommitted_PreservesFirstEnqueueAndBusinessWrites()
    {
        await using var db = await fixture.CreateDatabaseAsync(initializeDapperSchema: true);
        await db.EnsureBusinessTablesAsync();

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddMessageContract<DapperPgOrderCreated>();
        });
        services.AddAsterDapperPostgreSql(db.ConnectionString, o => o.DefaultTransport = "mem");
        await using var sp = services.BuildServiceProvider();

        var publisher = sp.GetRequiredService<IDapperOutboxPublisher>();

        await using (var conn = new NpgsqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();

            await conn.ExecuteAsync(
                "INSERT INTO \"orders\".\"OrderRecords\" (\"Id\", \"OrderNumber\", \"Amount\") VALUES (@Id, @OrderNumber, @Amount);",
                new { Id = Guid.NewGuid(), OrderNumber = "PG-BIZ-P2A-A", Amount = 10m },
                tx);

            await publisher.EnqueueAsync(
                conn,
                tx,
                new DapperPgOrderCreated(Guid.NewGuid(), "PG-P2A-1", 10m),
                new DapperOutboxPublishOptions { MessageId = "pg-p2a-msg-1" });

            await conn.ExecuteAsync(
                "INSERT INTO \"orders\".\"OrderRecords\" (\"Id\", \"OrderNumber\", \"Amount\") VALUES (@Id, @OrderNumber, @Amount);",
                new { Id = Guid.NewGuid(), OrderNumber = "PG-BIZ-P2A-B", Amount = 20m },
                tx);

            using var cts2 = new CancellationTokenSource();
            await using var hookConn = new PassThroughDbConnection(conn, ownsInner: false, beforeNonQuery: () => cts2.Cancel());
            await using var hookTx = hookConn.WrapExistingTransaction(tx);

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                publisher.EnqueueAsync(
                    hookConn,
                    hookTx,
                    new DapperPgOrderCreated(Guid.NewGuid(), "PG-P2A-2", 20m),
                    new DapperOutboxPublishOptions { MessageId = "pg-p2a-msg-2" },
                    cts2.Token));

            await tx.CommitAsync();
        }

        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"orders\".\"OrderRecords\" WHERE \"OrderNumber\" = 'PG-BIZ-P2A-A';"));
        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"orders\".\"OrderRecords\" WHERE \"OrderNumber\" = 'PG-BIZ-P2A-B';"));
        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxMessages\" WHERE \"MessageId\" = 'pg-p2a-msg-1';"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxMessages\" WHERE \"MessageId\" = 'pg-p2a-msg-2';"));
    }

    [Fact]
    public async Task EnqueueBatchMultiRow_PreservesFifoSequenceOrder()
    {
        await using var db = await fixture.CreateDatabaseAsync(initializeDapperSchema: true);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddMessageContract<DapperPgOrderCreated>();
        });
        services.AddAsterDapperPostgreSql(db.ConnectionString, o =>
        {
            o.DefaultTransport = "mem";
            o.BulkInsertThreshold = 100;
        });
        await using var sp = services.BuildServiceProvider();

        var batchPublisher = sp.GetRequiredService<IDapperOutboxBatchPublisher>();
        var store = sp.GetRequiredService<IOutboxStore>();

        var events = Enumerable.Range(0, 25)
            .Select(i => new DapperPgOrderCreated(Guid.NewGuid(), $"PG-MR-{i:D2}", 10m + i))
            .ToArray();
        await using (var conn = new NpgsqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();
            await batchPublisher.EnqueueBatchAsync(conn, tx, events, e => new DapperOutboxPublishOptions { MessageId = e.OrderNumber });
            await tx.CommitAsync();
        }

        var claimed = await store.Claim(50, TimeSpan.FromMinutes(1), ["mem"]);
        Assert.Equal(events.Select(e => e.OrderNumber).ToArray(), claimed.Select(c => c.Envelope.MessageId).ToArray());
    }

    [Fact]
    public async Task EnqueueBatchMultiRow_And_Single_LateOceAfterLastChunkExecutes_KeepTransactionUsableAndPreserveBusinessWrites()
    {
        await using var db = await fixture.CreateDatabaseAsync(initializeDapperSchema: true);
        await db.EnsureBusinessTablesAsync();

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddMessageContract<DapperPgOrderCreated>();
        });
        services.AddAsterDapperPostgreSql(db.ConnectionString, o =>
        {
            o.DefaultTransport = "mem";
            o.BulkInsertThreshold = 100;
        });
        await using var sp = services.BuildServiceProvider();

        var publisher = sp.GetRequiredService<IDapperOutboxPublisher>();
        var batchPublisher = sp.GetRequiredService<IDapperOutboxBatchPublisher>();

        // 1. Multi-chunk batch: throw OCE *after* the last chunk (OutboxDeliveries INSERT) executes on the server.
        // Without separate RELEASE SAVEPOINT (CancellationToken.None), catch-all would run ROLLBACK TO SAVEPOINT
        // on an already-released savepoint -> 3B001 -> 25P02 aborted transaction -> silent COMMIT rollback / business-write loss.
        var batch = Enumerable.Range(0, 3)
            .Select(i => new DapperPgOrderCreated(Guid.NewGuid(), $"PG-LATE-MR-{i:D2}", 10m + i))
            .ToArray();

        await using (var conn = new NpgsqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();

            await conn.ExecuteAsync(
                "INSERT INTO \"orders\".\"OrderRecords\" (\"Id\", \"OrderNumber\", \"Amount\") VALUES (@Id, @OrderNumber, @Amount);",
                new { Id = Guid.NewGuid(), OrderNumber = "PG-BIZ-LATE-MR", Amount = 77m },
                tx);

            await using var hookConn = new PassThroughDbConnection(
                conn,
                ownsInner: false,
                afterNonQuery: sql =>
                {
                    if (sql.Contains("\"OutboxDeliveries\"", StringComparison.Ordinal))
                    {
                        throw new OperationCanceledException("Simulated late OCE after last chunk execution.");
                    }
                });
            await using var hookTx = hookConn.WrapExistingTransaction(tx);

            await Assert.ThrowsAsync<OperationCanceledException>(() =>
                batchPublisher.EnqueueBatchAsync(
                    hookConn,
                    hookTx,
                    batch,
                    e => new DapperOutboxPublishOptions { MessageId = e.OrderNumber }));

            await tx.CommitAsync();
        }

        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"orders\".\"OrderRecords\" WHERE \"OrderNumber\" = 'PG-BIZ-LATE-MR';"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxMessages\" WHERE \"MessageId\" LIKE 'PG-LATE-MR-%';"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxDeliveries\";"));

        // 2. Single-command enqueue: throw OCE *after* atomic SAVEPOINT+INSERT+RELEASE command executes on server.
        // SELECT 1 probe succeeds (not 25P02), so ROLLBACK TO is NOT attempted and business write survives commit.
        await using (var conn = new NpgsqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();

            await conn.ExecuteAsync(
                "INSERT INTO \"orders\".\"OrderRecords\" (\"Id\", \"OrderNumber\", \"Amount\") VALUES (@Id, @OrderNumber, @Amount);",
                new { Id = Guid.NewGuid(), OrderNumber = "PG-BIZ-LATE-1", Amount = 88m },
                tx);

            await using var hookConn = new PassThroughDbConnection(
                conn,
                ownsInner: false,
                afterNonQuery: sql =>
                {
                    if (sql.Contains("\"OutboxDeliveries\"", StringComparison.Ordinal))
                    {
                        throw new OperationCanceledException("Simulated late OCE after single atomic command execution.");
                    }
                });
            await using var hookTx = hookConn.WrapExistingTransaction(tx);

            await Assert.ThrowsAsync<OperationCanceledException>(() =>
                publisher.EnqueueAsync(
                    hookConn,
                    hookTx,
                    new DapperPgOrderCreated(Guid.NewGuid(), "PG-LATE-1", 88m),
                    new DapperOutboxPublishOptions { MessageId = "pg-late-1" }));

            await tx.CommitAsync();
        }

        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"orders\".\"OrderRecords\" WHERE \"OrderNumber\" = 'PG-BIZ-LATE-1';"));
        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxMessages\" WHERE \"MessageId\" = 'pg-late-1';"));

        // 3. Multi-chunk batch late OCE right after Chunk 0 ("OutboxMessages") executes on the server:
        // Probe detects inserted message row and rolls back savepoint, preventing orphaned OutboxMessages on commit.
        var deliveriesBeforeCase3 = await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxDeliveries\";");
        var chunk0Batch = Enumerable.Range(0, 3)
            .Select(i => new DapperPgOrderCreated(Guid.NewGuid(), $"PG-LATE-C0-{i:D2}", 30m + i))
            .ToArray();

        await using (var conn = new NpgsqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();

            await conn.ExecuteAsync(
                "INSERT INTO \"orders\".\"OrderRecords\" (\"Id\", \"OrderNumber\", \"Amount\") VALUES (@Id, @OrderNumber, @Amount);",
                new { Id = Guid.NewGuid(), OrderNumber = "PG-BIZ-LATE-MR-C0", Amount = 99m },
                tx);

            await using var hookConn = new PassThroughDbConnection(
                conn,
                ownsInner: false,
                afterNonQuery: sql =>
                {
                    if (sql.Contains("\"OutboxMessages\"", StringComparison.Ordinal))
                    {
                        throw new OperationCanceledException("Simulated late OCE right after chunk-0 OutboxMessages execution.");
                    }
                });
            await using var hookTx = hookConn.WrapExistingTransaction(tx);

            await Assert.ThrowsAsync<OperationCanceledException>(() =>
                batchPublisher.EnqueueBatchAsync(
                    hookConn,
                    hookTx,
                    chunk0Batch,
                    e => new DapperOutboxPublishOptions { MessageId = e.OrderNumber }));

            await tx.CommitAsync();
        }

        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"orders\".\"OrderRecords\" WHERE \"OrderNumber\" = 'PG-BIZ-LATE-MR-C0';"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxMessages\" WHERE \"MessageId\" LIKE 'PG-LATE-C0-%';"));
        Assert.Equal(deliveriesBeforeCase3, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxDeliveries\";"));

        // 4. >500 deliveries single enqueue late OCE right after Chunk 0 ("OutboxMessages") executes on the server:
        // Probe detects inserted message row and rolls back savepoint, preventing orphaned OutboxMessages on commit.
        var pgProvider = new Aster.Messaging.Persistence.Dapper.PostgreSql.PostgreSqlDapperPersistenceProvider(
            Microsoft.Extensions.Options.Options.Create(new AsterDapperMessagingOptions { ConnectionString = db.ConnectionString }),
            Microsoft.Extensions.Logging.Abstractions.NullLogger<Aster.Messaging.Persistence.Dapper.PostgreSql.PostgreSqlDapperPersistenceProvider>.Instance);
        var largeMsgId = Guid.NewGuid();
        var largeMsg = new OutboxMessageRecord(largeMsgId, "pg-late-lg-c0", "evt", 1, "application/json", DateTime.UtcNow, null, null, null, null, null, "{}", "{}");
        var largeDels = Enumerable.Range(0, 505)
            .Select(i => new OutboxDeliveryRecord(Guid.NewGuid(), largeMsgId, "mem", $"publish:evt/v1:{i}", null, 0, 0, null))
            .ToArray();

        await using (var conn = new NpgsqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();

            await conn.ExecuteAsync(
                "INSERT INTO \"orders\".\"OrderRecords\" (\"Id\", \"OrderNumber\", \"Amount\") VALUES (@Id, @OrderNumber, @Amount);",
                new { Id = Guid.NewGuid(), OrderNumber = "PG-BIZ-LATE-LG-C0", Amount = 111m },
                tx);

            await using var hookConn = new PassThroughDbConnection(
                conn,
                ownsInner: false,
                afterNonQuery: sql =>
                {
                    if (sql.Contains("\"OutboxMessages\"", StringComparison.Ordinal))
                    {
                        throw new OperationCanceledException("Simulated late OCE right after chunk-0 OutboxMessages execution (>500 deliveries).");
                    }
                });
            await using var hookTx = hookConn.WrapExistingTransaction(tx);

            await Assert.ThrowsAsync<OperationCanceledException>(() =>
                pgProvider.EnqueueSingleAsync(
                    hookConn,
                    hookTx,
                    "messaging",
                    largeMsg,
                    largeDels,
                    TimeSpan.FromSeconds(10),
                    CancellationToken.None));

            await tx.CommitAsync();
        }

        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"orders\".\"OrderRecords\" WHERE \"OrderNumber\" = 'PG-BIZ-LATE-LG-C0';"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxMessages\" WHERE \"MessageId\" = 'pg-late-lg-c0';"));
        Assert.Equal(deliveriesBeforeCase3, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxDeliveries\";"));

        // 5. >500 deliveries single enqueue late OCE after the LAST OutboxDeliveries chunk executes on the server:
        // Separate RELEASE SAVEPOINT (CancellationToken.None) keeps the savepoint active during chunk execution so rollback succeeds cleanly.
        var lastChunkMsgId = Guid.NewGuid();
        var lastChunkMsg = new OutboxMessageRecord(lastChunkMsgId, "pg-late-lg-last", "evt", 1, "application/json", DateTime.UtcNow, null, null, null, null, null, "{}", "{}");
        var lastChunkDels = Enumerable.Range(0, 505)
            .Select(i => new OutboxDeliveryRecord(Guid.NewGuid(), lastChunkMsgId, "mem", $"publish:evt/v1:{i}", null, 0, 0, null))
            .ToArray();
        var deliveriesSeen = 0;

        await using (var conn = new NpgsqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();

            await conn.ExecuteAsync(
                "INSERT INTO \"orders\".\"OrderRecords\" (\"Id\", \"OrderNumber\", \"Amount\") VALUES (@Id, @OrderNumber, @Amount);",
                new { Id = Guid.NewGuid(), OrderNumber = "PG-BIZ-LATE-LG-LAST", Amount = 122m },
                tx);

            await using var hookConn = new PassThroughDbConnection(
                conn,
                ownsInner: false,
                afterNonQuery: sql =>
                {
                    if (sql.Contains("\"OutboxDeliveries\"", StringComparison.Ordinal) && Interlocked.Increment(ref deliveriesSeen) >= 2)
                    {
                        throw new OperationCanceledException("Simulated late OCE after last deliveries chunk (>500 deliveries).");
                    }
                });
            await using var hookTx = hookConn.WrapExistingTransaction(tx);

            await Assert.ThrowsAsync<OperationCanceledException>(() =>
                pgProvider.EnqueueSingleAsync(
                    hookConn,
                    hookTx,
                    "messaging",
                    lastChunkMsg,
                    lastChunkDels,
                    TimeSpan.FromSeconds(10),
                    CancellationToken.None));

            await tx.CommitAsync();
        }

        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"orders\".\"OrderRecords\" WHERE \"OrderNumber\" = 'PG-BIZ-LATE-LG-LAST';"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxMessages\" WHERE \"MessageId\" = 'pg-late-lg-last';"));
        Assert.Equal(deliveriesBeforeCase3, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxDeliveries\";"));

        // 6. Multi-chunk batch pre-send cancellation before Chunk 0 executes:
        // OutboxMessages existence probe returns null so ROLLBACK TO SAVEPOINT is NOT attempted (avoids 3B001 -> 25P02).
        var preCancelBatch = Enumerable.Range(0, 3)
            .Select(i => new DapperPgOrderCreated(Guid.NewGuid(), $"PG-PRESEND-MR-{i:D2}", 50m + i))
            .ToArray();

        await using (var conn = new NpgsqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();

            await conn.ExecuteAsync(
                "INSERT INTO \"orders\".\"OrderRecords\" (\"Id\", \"OrderNumber\", \"Amount\") VALUES (@Id, @OrderNumber, @Amount);",
                new { Id = Guid.NewGuid(), OrderNumber = "PG-BIZ-PRESEND-MR", Amount = 133m },
                tx);

            using var cts = new CancellationTokenSource();
            await using var hookConn = new PassThroughDbConnection(conn, ownsInner: false, beforeNonQuery: () => cts.Cancel());
            await using var hookTx = hookConn.WrapExistingTransaction(tx);

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                batchPublisher.EnqueueBatchAsync(
                    hookConn,
                    hookTx,
                    preCancelBatch,
                    e => new DapperOutboxPublishOptions { MessageId = e.OrderNumber },
                    cts.Token));

            await tx.CommitAsync();
        }

        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"orders\".\"OrderRecords\" WHERE \"OrderNumber\" = 'PG-BIZ-PRESEND-MR';"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxMessages\" WHERE \"MessageId\" LIKE 'PG-PRESEND-MR-%';"));
        Assert.Equal(deliveriesBeforeCase3, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxDeliveries\";"));

        // 7. >500 deliveries single enqueue pre-send cancellation before Chunk 0 executes:
        // OutboxMessages existence probe returns null so ROLLBACK TO SAVEPOINT is NOT attempted (avoids 3B001 -> 25P02).
        var preCancelLargeMsgId = Guid.NewGuid();
        var preCancelLargeMsg = new OutboxMessageRecord(preCancelLargeMsgId, "pg-presend-lg", "evt", 1, "application/json", DateTime.UtcNow, null, null, null, null, null, "{}", "{}");
        var preCancelLargeDels = Enumerable.Range(0, 505)
            .Select(i => new OutboxDeliveryRecord(Guid.NewGuid(), preCancelLargeMsgId, "mem", $"publish:evt/v1:{i}", null, 0, 0, null))
            .ToArray();

        await using (var conn = new NpgsqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();

            await conn.ExecuteAsync(
                "INSERT INTO \"orders\".\"OrderRecords\" (\"Id\", \"OrderNumber\", \"Amount\") VALUES (@Id, @OrderNumber, @Amount);",
                new { Id = Guid.NewGuid(), OrderNumber = "PG-BIZ-PRESEND-LG", Amount = 144m },
                tx);

            using var cts = new CancellationTokenSource();
            await using var hookConn = new PassThroughDbConnection(conn, ownsInner: false, beforeNonQuery: () => cts.Cancel());
            await using var hookTx = hookConn.WrapExistingTransaction(tx);

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                pgProvider.EnqueueSingleAsync(
                    hookConn,
                    hookTx,
                    "messaging",
                    preCancelLargeMsg,
                    preCancelLargeDels,
                    TimeSpan.FromSeconds(10),
                    cts.Token));

            await tx.CommitAsync();
        }

        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"orders\".\"OrderRecords\" WHERE \"OrderNumber\" = 'PG-BIZ-PRESEND-LG';"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxMessages\" WHERE \"MessageId\" = 'pg-presend-lg';"));
        Assert.Equal(deliveriesBeforeCase3, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxDeliveries\";"));
    }

    [Fact]
    public async Task SingleEnqueue_DoubleFault_DoesNotReuseStaleSavepoint_OrSilentlyDiscardCallerWork()
    {
        await using var db = await fixture.CreateDatabaseAsync(initializeDapperSchema: true);
        await db.EnsureBusinessTablesAsync();

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddMessageContract<DapperPgOrderCreated>();
        });
        services.AddAsterDapperPostgreSql(db.ConnectionString, o => o.DefaultTransport = "mem");
        await using var sp = services.BuildServiceProvider();

        var publisher = sp.GetRequiredService<IDapperOutboxPublisher>();

        // Seed duplicate MessageId row so subsequent enqueues trigger real PG 23505 unique constraint violation.
        await using (var seedConn = new NpgsqlConnection(db.ConnectionString))
        {
            await seedConn.OpenAsync();
            await using var seedTx = await seedConn.BeginTransactionAsync();
            await publisher.EnqueueAsync(
                seedConn,
                seedTx,
                new DapperPgOrderCreated(Guid.NewGuid(), "PG-DF-SEED", 10m),
                new DapperOutboxPublishOptions { MessageId = "pg-df-dup-id" });
            await seedTx.CommitAsync();
        }

        // Case A: Enqueue #1 fails with 23505 AND its ROLLBACK TO SAVEPOINT fails (swallowed).
        // After 63 unrelated enqueues (which wrapped the old 64-slot ring), Enqueue #2 on the same tx
        // must NOT match Enqueue #1's stale savepoint to clear 25P02 aborted state.
        await using (var conn = new NpgsqlConnection(db.ConnectionString))
        await using (var otherConn = new NpgsqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await otherConn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();

            await conn.ExecuteAsync(
                "INSERT INTO \"orders\".\"OrderRecords\" (\"Id\", \"OrderNumber\", \"Amount\") VALUES (@Id, @OrderNumber, @Amount);",
                new { Id = Guid.NewGuid(), OrderNumber = "PG-DF-BEFORE", Amount = 20m },
                tx);

            await using var hookConn = new PassThroughDbConnection(
                conn,
                ownsInner: false,
                beforeNonQueryCommand: cmd =>
                {
                    if (cmd.CommandText.StartsWith("ROLLBACK TO SAVEPOINT", StringComparison.Ordinal))
                    {
                        throw new InvalidOperationException("Simulated rollback failure.");
                    }
                });
            await using var hookTx = hookConn.WrapExistingTransaction(tx);

            var ex1 = await Assert.ThrowsAsync<PostgresException>(() =>
                publisher.EnqueueAsync(
                    hookConn,
                    hookTx,
                    new DapperPgOrderCreated(Guid.NewGuid(), "PG-DF-FAIL-1", 21m),
                    new DapperOutboxPublishOptions { MessageId = "pg-df-dup-id" }));
            Assert.Equal("23505", ex1.SqlState);

            // Advance 63 enqueues on a separate connection/transaction (covers any 64-slot global ring).
            await using (var otherTx = await otherConn.BeginTransactionAsync())
            {
                for (var i = 0; i < 63; i++)
                {
                    await publisher.EnqueueAsync(
                        otherConn,
                        otherTx,
                        new DapperPgOrderCreated(Guid.NewGuid(), $"PG-DF-PAD-A-{i}", 1m),
                        new DapperOutboxPublishOptions { MessageId = $"pg-df-pad-a-{i}" });
                }

                await otherTx.RollbackAsync();
            }

            // Enqueue #2 on the original aborted tx (unwrapped connection, normal rollback enabled).
            var ex2 = await Assert.ThrowsAsync<PostgresException>(() =>
                publisher.EnqueueAsync(
                    conn,
                    tx,
                    new DapperPgOrderCreated(Guid.NewGuid(), "PG-DF-FAIL-2", 22m),
                    new DapperOutboxPublishOptions { MessageId = "pg-df-fresh-2" }));
            Assert.Equal("25P02", ex2.SqlState);

            // Transaction MUST remain aborted (25P02); old 64-slot ring cleared 25P02 via Enqueue #1's stale savepoint.
            await using var probeCmd = conn.CreateCommand();
            probeCmd.Transaction = tx;
            probeCmd.CommandText = "SELECT 1;";
            var probeEx = await Assert.ThrowsAsync<PostgresException>(() => probeCmd.ExecuteScalarAsync());
            Assert.Equal("25P02", probeEx.SqlState);
        }

        // Case B: Stale open savepoint left by Enqueue #1 + caller work ("PG-DF-BETWEEN") between calls +
        // tx enters 25P02 + 63 unrelated enqueues + Enqueue #2 -> must NOT match Enqueue #1's stale savepoint
        // to silently discard "PG-DF-BETWEEN" and clear 25P02 (unique name sp2 fails ROLLBACK TO with 3B001, keeping 25P02).
        await using (var conn = new NpgsqlConnection(db.ConnectionString))
        await using (var otherConn = new NpgsqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await otherConn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();

            await conn.ExecuteAsync(
                "INSERT INTO \"orders\".\"OrderRecords\" (\"Id\", \"OrderNumber\", \"Amount\") VALUES (@Id, @OrderNumber, @Amount);",
                new { Id = Guid.NewGuid(), OrderNumber = "PG-DF-BEFORE-2", Amount = 30m },
                tx);

            await using var openSavepointConn = new PassThroughDbConnection(
                conn,
                ownsInner: false,
                beforeNonQueryCommand: cmd =>
                {
                    var marker = "; RELEASE SAVEPOINT ";
                    var idx = cmd.CommandText.LastIndexOf(marker, StringComparison.Ordinal);
                    if (idx > 0)
                    {
                        cmd.CommandText = cmd.CommandText[..idx] + ";";
                    }
                });
            await using var openSavepointTx = openSavepointConn.WrapExistingTransaction(tx);

            await publisher.EnqueueAsync(
                openSavepointConn,
                openSavepointTx,
                new DapperPgOrderCreated(Guid.NewGuid(), "PG-DF-STALE-1", 31m),
                new DapperOutboxPublishOptions { MessageId = "pg-df-stale-1" });

            // Caller performs business work AFTER Enqueue #1.
            await conn.ExecuteAsync(
                "INSERT INTO \"orders\".\"OrderRecords\" (\"Id\", \"OrderNumber\", \"Amount\") VALUES (@Id, @OrderNumber, @Amount);",
                new { Id = Guid.NewGuid(), OrderNumber = "PG-DF-BETWEEN", Amount = 32m },
                tx);

            // Abort tx via an unguarded duplicate insert (23505 -> 25P02) while Enqueue #1's stale savepoint is still open.
            var abortEx = await Assert.ThrowsAsync<PostgresException>(() =>
                conn.ExecuteAsync(
                    "INSERT INTO \"orders\".\"OrderRecords\" (\"Id\", \"OrderNumber\", \"Amount\") VALUES (@Id, @OrderNumber, @Amount);",
                    new { Id = Guid.NewGuid(), OrderNumber = "PG-DF-BETWEEN", Amount = 32m },
                    tx));
            Assert.Equal("23505", abortEx.SqlState);

            await using (var otherTx = await otherConn.BeginTransactionAsync())
            {
                for (var i = 0; i < 63; i++)
                {
                    await publisher.EnqueueAsync(
                        otherConn,
                        otherTx,
                        new DapperPgOrderCreated(Guid.NewGuid(), $"PG-DF-PAD-B-{i}", 1m),
                        new DapperOutboxPublishOptions { MessageId = $"pg-df-pad-b-{i}" });
                }

                await otherTx.RollbackAsync();
            }

            var exAborted2 = await Assert.ThrowsAsync<PostgresException>(() =>
                publisher.EnqueueAsync(
                    conn,
                    tx,
                    new DapperPgOrderCreated(Guid.NewGuid(), "PG-DF-FAIL-3", 33m),
                    new DapperOutboxPublishOptions { MessageId = "pg-df-fresh-3" }));
            Assert.Equal("25P02", exAborted2.SqlState);

            // Transaction MUST remain in 25P02 (3B001 from ROLLBACK TO unknown sp2 keeps aborted state),
            // rather than rolling back to Enqueue #1's stale savepoint, wiping PG-DF-BETWEEN, and clearing 25P02.
            await using var probeCmd = conn.CreateCommand();
            probeCmd.Transaction = tx;
            probeCmd.CommandText = "SELECT COUNT(*) FROM \"orders\".\"OrderRecords\" WHERE \"OrderNumber\" = 'PG-DF-BETWEEN';";
            var probeEx = await Assert.ThrowsAsync<PostgresException>(() => probeCmd.ExecuteScalarAsync());
            Assert.Equal("25P02", probeEx.SqlState);
        }

        // Case C: When tx is NOT aborted and Enqueue #1 left a stale savepoint open, Enqueue #2 failing with 23505
        // rolls back only its own unique savepoint sp2, preserving caller's earlier "PG-DF-BETWEEN-KEEP" work.
        await using (var conn = new NpgsqlConnection(db.ConnectionString))
        await using (var otherConn = new NpgsqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await otherConn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();

            await using var openSavepointConn = new PassThroughDbConnection(
                conn,
                ownsInner: false,
                beforeNonQueryCommand: cmd =>
                {
                    var marker = "; RELEASE SAVEPOINT ";
                    var idx = cmd.CommandText.LastIndexOf(marker, StringComparison.Ordinal);
                    if (idx > 0)
                    {
                        cmd.CommandText = cmd.CommandText[..idx] + ";";
                    }
                });
            await using var openSavepointTx = openSavepointConn.WrapExistingTransaction(tx);

            await publisher.EnqueueAsync(
                openSavepointConn,
                openSavepointTx,
                new DapperPgOrderCreated(Guid.NewGuid(), "PG-DF-STALE-2", 40m),
                new DapperOutboxPublishOptions { MessageId = "pg-df-stale-2" });

            await conn.ExecuteAsync(
                "INSERT INTO \"orders\".\"OrderRecords\" (\"Id\", \"OrderNumber\", \"Amount\") VALUES (@Id, @OrderNumber, @Amount);",
                new { Id = Guid.NewGuid(), OrderNumber = "PG-DF-BETWEEN-KEEP", Amount = 41m },
                tx);

            await using (var otherTx = await otherConn.BeginTransactionAsync())
            {
                for (var i = 0; i < 63; i++)
                {
                    await publisher.EnqueueAsync(
                        otherConn,
                        otherTx,
                        new DapperPgOrderCreated(Guid.NewGuid(), $"PG-DF-PAD-C-{i}", 1m),
                        new DapperOutboxPublishOptions { MessageId = $"pg-df-pad-c-{i}" });
                }

                await otherTx.RollbackAsync();
            }

            var exDup = await Assert.ThrowsAsync<PostgresException>(() =>
                publisher.EnqueueAsync(
                    conn,
                    tx,
                    new DapperPgOrderCreated(Guid.NewGuid(), "PG-DF-FAIL-4", 42m),
                    new DapperOutboxPublishOptions { MessageId = "pg-df-dup-id" }));
            Assert.Equal("23505", exDup.SqlState);

            await tx.CommitAsync();
        }

        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"orders\".\"OrderRecords\" WHERE \"OrderNumber\" IN ('PG-DF-BEFORE', 'PG-DF-BEFORE-2', 'PG-DF-BETWEEN');"));
        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"orders\".\"OrderRecords\" WHERE \"OrderNumber\" = 'PG-DF-BETWEEN-KEEP';"));
    }

    [Fact]
    public async Task PooledParameters_SharedAcrossDistinctNpgsqlDataSources_ExecuteCleanly()
    {
        await using var db = await fixture.CreateDatabaseAsync(initializeDapperSchema: true);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddMessageContract<DapperPgOrderCreated>();
        });
        services.AddAsterDapperPostgreSql(db.ConnectionString, o => o.DefaultTransport = "mem");
        await using var sp = services.BuildServiceProvider();

        var publisher = sp.GetRequiredService<IDapperOutboxPublisher>();
        var pgProvider = new PostgreSqlDapperPersistenceProvider(
            Microsoft.Extensions.Options.Options.Create(new AsterDapperMessagingOptions { ConnectionString = db.ConnectionString }),
            sp.GetRequiredService<ILogger<PostgreSqlDapperPersistenceProvider>>());

        await using var ds1 = NpgsqlDataSource.Create(db.ConnectionString);
        await using var ds2 = NpgsqlDataSource.Create(db.ConnectionString);

        // Execute hot paths on ds1 -> populates static NpgsqlParameter[] pools with ds1 PgTypeInfo.
        await using (var c1 = await ds1.OpenConnectionAsync())
        await using (var tx1 = await c1.BeginTransactionAsync())
        {
            await publisher.EnqueueAsync(c1, tx1, new DapperPgOrderCreated(Guid.NewGuid(), "DS1-1", 10m),
                new DapperOutboxPublishOptions { MessageId = "ds1-imm", NotBefore = null });
            await publisher.EnqueueAsync(c1, tx1, new DapperPgOrderCreated(Guid.NewGuid(), "DS1-2", 20m),
                new DapperOutboxPublishOptions { MessageId = "ds1-sched", NotBefore = DateTimeOffset.UtcNow.AddMinutes(10) });
            await pgProvider.EnqueueSingleAsync(c1, tx1, "messaging",
                new OutboxMessageRecord(Guid.NewGuid(), "ds1-zero", "evt", 1, "application/json", DateTime.UtcNow, null, null, null, null, null, "{}", "{}"),
                [], TimeSpan.FromSeconds(10), CancellationToken.None);
            Assert.True(await pgProvider.TryInsertInboxFirstAsync(
                c1, tx1, "messaging", new InboxInsertRecord("c1", "mem", "ds1-inb", "evt", DateTime.UtcNow), TimeSpan.FromSeconds(10), CancellationToken.None));
            Assert.True(await pgProvider.ExistsInboxAsync(
                c1, tx1, "messaging", "c1", "mem", "ds1-inb", TimeSpan.FromSeconds(10), CancellationToken.None));
            await tx1.CommitAsync();
        }

        // Reuse the same static pools across distinct NpgsqlDataSource ds2 (different PgSerializerOptions).
        await using (var c2 = await ds2.OpenConnectionAsync())
        await using (var tx2 = await c2.BeginTransactionAsync())
        {
            await publisher.EnqueueAsync(c2, tx2, new DapperPgOrderCreated(Guid.NewGuid(), "DS2-1", 30m),
                new DapperOutboxPublishOptions { MessageId = "ds2-imm" });
            await publisher.EnqueueAsync(c2, tx2, new DapperPgOrderCreated(Guid.NewGuid(), "DS2-2", 40m),
                new DapperOutboxPublishOptions { MessageId = "ds2-sched", NotBefore = DateTimeOffset.UtcNow.AddMinutes(10) });
            await pgProvider.EnqueueSingleAsync(c2, tx2, "messaging",
                new OutboxMessageRecord(Guid.NewGuid(), "ds2-zero", "evt", 1, "application/json", DateTime.UtcNow, null, null, null, null, null, "{}", "{}"),
                [], TimeSpan.FromSeconds(10), CancellationToken.None);
            Assert.True(await pgProvider.TryInsertInboxFirstAsync(
                c2, tx2, "messaging", new InboxInsertRecord("c1", "mem", "ds2-inb", "evt", DateTime.UtcNow), TimeSpan.FromSeconds(10), CancellationToken.None));
            Assert.True(await pgProvider.ExistsInboxAsync(
                c2, tx2, "messaging", "c1", "mem", "ds2-inb", TimeSpan.FromSeconds(10), CancellationToken.None));
            await tx2.CommitAsync();
        }

        // Dispose ds1 and verify ds2 continues cleanly across Claim / Reschedule / MarkPublishedBatch.
        await ds1.DisposeAsync();
        await using (var c2 = await ds2.OpenConnectionAsync())
        {
            var claimed = await pgProvider.ClaimAsync(c2, "messaging", 10, TimeSpan.FromMinutes(1), ["mem"], TimeSpan.FromSeconds(10), CancellationToken.None);
            Assert.Equal(2, claimed.Count); // ds1-imm and ds2-imm
            Assert.True(await pgProvider.RescheduleAsync(c2, "messaging", claimed[0].DeliveryId, claimed[0].LeaseToken, TimeSpan.FromSeconds(1), "retry", TimeSpan.FromSeconds(10), CancellationToken.None));
            var lost = await pgProvider.MarkPublishedBatchAsync(c2, "messaging", [new OutboxLeaseRef(claimed[1].DeliveryId, claimed[1].LeaseToken)], TimeSpan.FromSeconds(10), CancellationToken.None);
            Assert.Empty(lost);
        }

        Assert.Equal(6, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxMessages\";"));
        Assert.Equal(2, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"InboxMessages\";"));
    }

    private sealed class CapturingLoggerProvider : ILoggerProvider
    {
        public List<(int EventId, LogLevel Level, string Message)> Logs { get; } = [];
        public ILogger CreateLogger(string categoryName) => new CapturingLogger(Logs);
        public void Dispose() { }

        private sealed class CapturingLogger(List<(int EventId, LogLevel Level, string Message)> logs) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;
            public bool IsEnabled(LogLevel logLevel) => true;
            public void Log<TState>(LogLevel logLevel, EventId eventId, TState state, Exception? exception, Func<TState, Exception?, string> formatter)
            {
                logs.Add((eventId.Id, logLevel, formatter(state, exception)));
            }
        }
    }

    private sealed class PassThroughDbConnection(
        DbConnection inner,
        bool ownsInner = true,
        Action? beforeNonQuery = null,
        Action<string>? afterNonQuery = null,
        Action<DbCommand>? beforeNonQueryCommand = null) : DbConnection
    {
        [AllowNull]
        public override string ConnectionString { get => inner.ConnectionString; set => inner.ConnectionString = value ?? string.Empty; }
        public override string Database => inner.Database;
        public override string DataSource => inner.DataSource;
        public override string ServerVersion => inner.ServerVersion;
        public override ConnectionState State => inner.State;
        public override void ChangeDatabase(string databaseName) => inner.ChangeDatabase(databaseName);
        public override void Close() => inner.Close();
        public override void Open() => inner.Open();
        public override Task OpenAsync(CancellationToken cancellationToken) => inner.OpenAsync(cancellationToken);
        public PassThroughDbTransaction WrapExistingTransaction(DbTransaction tx) =>
            new(this, tx, ownsInner: false);
        protected override DbTransaction BeginDbTransaction(IsolationLevel isolationLevel) =>
            new PassThroughDbTransaction(this, inner.BeginTransaction(isolationLevel), ownsInner: true);
        protected override DbCommand CreateDbCommand() =>
            new PassThroughDbCommand(this, inner.CreateCommand(), beforeNonQuery, afterNonQuery, beforeNonQueryCommand);
        protected override void Dispose(bool disposing)
        {
            if (disposing && ownsInner) inner.Dispose();
            base.Dispose(disposing);
        }
        public override async ValueTask DisposeAsync()
        {
            if (ownsInner) await inner.DisposeAsync().ConfigureAwait(false);
            await base.DisposeAsync().ConfigureAwait(false);
        }
    }

    private sealed class PassThroughDbTransaction(PassThroughDbConnection conn, DbTransaction inner, bool ownsInner = true) : DbTransaction
    {
        internal DbTransaction Inner => inner;
        public override IsolationLevel IsolationLevel => inner.IsolationLevel;
        protected override DbConnection DbConnection => conn;
        public override void Commit() => inner.Commit();
        public override Task CommitAsync(CancellationToken cancellationToken = default) => inner.CommitAsync(cancellationToken);
        public override void Rollback() => inner.Rollback();
        public override Task RollbackAsync(CancellationToken cancellationToken = default) => inner.RollbackAsync(cancellationToken);
        protected override void Dispose(bool disposing)
        {
            if (disposing && ownsInner) inner.Dispose();
            base.Dispose(disposing);
        }
        public override async ValueTask DisposeAsync()
        {
            if (ownsInner) await inner.DisposeAsync().ConfigureAwait(false);
            await base.DisposeAsync().ConfigureAwait(false);
        }
    }

    private sealed class PassThroughDbCommand(
        PassThroughDbConnection conn,
        DbCommand inner,
        Action? beforeNonQuery = null,
        Action<string>? afterNonQuery = null,
        Action<DbCommand>? beforeNonQueryCommand = null) : DbCommand
    {
        private DbConnection? _conn = conn;
        private DbTransaction? _tx;
        private readonly PassThroughParameterCollection _parameters = new(inner.Parameters);

        [AllowNull]
        public override string CommandText { get => inner.CommandText; set => inner.CommandText = value ?? string.Empty; }
        public override int CommandTimeout { get => inner.CommandTimeout; set => inner.CommandTimeout = value; }
        public override CommandType CommandType { get => inner.CommandType; set => inner.CommandType = value; }
        public override bool DesignTimeVisible { get => inner.DesignTimeVisible; set => inner.DesignTimeVisible = value; }
        public override UpdateRowSource UpdatedRowSource { get => inner.UpdatedRowSource; set => inner.UpdatedRowSource = value; }
        protected override DbConnection? DbConnection { get => _conn; set => _conn = value; }
        protected override DbParameterCollection DbParameterCollection => _parameters;
        protected override DbTransaction? DbTransaction
        {
            get => _tx;
            set
            {
                _tx = value;
                inner.Transaction = value is PassThroughDbTransaction wrapped ? wrapped.Inner : value;
            }
        }
        public override void Cancel() => inner.Cancel();
        public override void Prepare() => inner.Prepare();
        public override int ExecuteNonQuery()
        {
            beforeNonQuery?.Invoke();
            beforeNonQueryCommand?.Invoke(inner);
            var result = inner.ExecuteNonQuery();
            afterNonQuery?.Invoke(inner.CommandText);
            return result;
        }

        public override async Task<int> ExecuteNonQueryAsync(CancellationToken cancellationToken)
        {
            beforeNonQuery?.Invoke();
            beforeNonQueryCommand?.Invoke(inner);
            var result = await inner.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            afterNonQuery?.Invoke(inner.CommandText);
            return result;
        }
        public override object? ExecuteScalar() => inner.ExecuteScalar();
        public override Task<object?> ExecuteScalarAsync(CancellationToken cancellationToken) => inner.ExecuteScalarAsync(cancellationToken);
        protected override DbDataReader ExecuteDbDataReader(CommandBehavior behavior) => inner.ExecuteReader(behavior);
        protected override Task<DbDataReader> ExecuteDbDataReaderAsync(CommandBehavior behavior, CancellationToken cancellationToken) => inner.ExecuteReaderAsync(behavior, cancellationToken);
        protected override DbParameter CreateDbParameter() => new PassThroughDbParameter(inner.CreateParameter());
        protected override void Dispose(bool disposing)
        {
            if (disposing) inner.Dispose();
            base.Dispose(disposing);
        }
    }

    private sealed class PassThroughDbParameter(DbParameter inner) : DbParameter
    {
        internal DbParameter Inner => inner;
        public override DbType DbType { get => inner.DbType; set => inner.DbType = value; }
        public override ParameterDirection Direction { get => inner.Direction; set => inner.Direction = value; }
        public override bool IsNullable { get => inner.IsNullable; set => inner.IsNullable = value; }
        [AllowNull]
        public override string ParameterName { get => inner.ParameterName; set => inner.ParameterName = value ?? string.Empty; }
        [AllowNull]
        public override string SourceColumn { get => inner.SourceColumn; set => inner.SourceColumn = value ?? string.Empty; }
        public override object? Value { get => inner.Value; set => inner.Value = value; }
        public override bool SourceColumnNullMapping { get => inner.SourceColumnNullMapping; set => inner.SourceColumnNullMapping = value; }
        public override int Size { get => inner.Size; set => inner.Size = value; }
        public override void ResetDbType() => inner.ResetDbType();
    }

    private sealed class PassThroughParameterCollection(DbParameterCollection inner) : DbParameterCollection
    {
        private readonly List<DbParameter> _wrappers = [];
        public override int Count => _wrappers.Count;
        public override object SyncRoot => ((ICollection)_wrappers).SyncRoot;
        private static DbParameter Unwrap(object value) => value is PassThroughDbParameter w ? w.Inner : (DbParameter)value;
        public override int Add(object value) { _wrappers.Add((DbParameter)value); return inner.Add(Unwrap(value)); }
        public override void AddRange(Array values) { foreach (var v in values) _ = Add(v); }
        public override void Clear() { _wrappers.Clear(); inner.Clear(); }
        public override bool Contains(object value) => _wrappers.Contains((DbParameter)value);
        public override bool Contains(string value) => inner.Contains(value);
        public override void CopyTo(Array array, int index) => ((ICollection)_wrappers).CopyTo(array, index);
        public override IEnumerator GetEnumerator() => _wrappers.GetEnumerator();
        public override int IndexOf(object value) => _wrappers.IndexOf((DbParameter)value);
        public override int IndexOf(string parameterName) => inner.IndexOf(parameterName);
        public override void Insert(int index, object value) { _wrappers.Insert(index, (DbParameter)value); inner.Insert(index, Unwrap(value)); }
        public override void Remove(object value) { _wrappers.Remove((DbParameter)value); inner.Remove(Unwrap(value)); }
        public override void RemoveAt(int index) { _wrappers.RemoveAt(index); inner.RemoveAt(index); }
        public override void RemoveAt(string parameterName) { var idx = IndexOf(parameterName); if (idx >= 0) RemoveAt(idx); }
        protected override DbParameter GetParameter(int index) => _wrappers[index];
        protected override DbParameter GetParameter(string parameterName) => _wrappers[IndexOf(parameterName)];
        protected override void SetParameter(int index, DbParameter value) { _wrappers[index] = value; inner[index] = Unwrap(value); }
        protected override void SetParameter(string parameterName, DbParameter value) { var idx = IndexOf(parameterName); SetParameter(idx, value); }
    }
}
