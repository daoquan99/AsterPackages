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
}
