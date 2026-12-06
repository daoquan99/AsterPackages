using System.Data;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using Aster.Messaging.Sagas;
using Aster.Messaging.Transport.InMemory;
using Dapper;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Aster.Messaging.Persistence.Dapper.SqlServer.IntegrationTests;

[Collection(DapperSqlServerTestGroup.Name)]
public sealed class DapperSqlServerProviderIntegrationTests(DapperSqlServerContainerFixture fixture)
{
    [AsterMessage("dapper.sql.order-created", 1)]
    public sealed record DapperSqlOrderCreated(Guid OrderId, string OrderNumber, decimal Amount);

    [AsterMessage("dapper.sql.order-confirmed", 1)]
    public sealed record DapperSqlOrderConfirmed(string OrderNumber);

    public sealed class TestSagaState
    {
        public string OrderNumber { get; set; } = string.Empty;
        public bool Confirmed { get; set; }
    }

    public sealed class AmbientSessionTestState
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

    public sealed class AmbientOuterObserverMiddleware(AmbientSessionTestState state) : IConsumeMiddleware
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

    public sealed class AmbientNocountConsumer(
        IDapperConsumeSession session,
        IDapperOutboxPublisher outbox,
        IEnumerable<ISagaStore> sagaStores,
        AmbientSessionTestState state) : IConsumer<DapperSqlOrderCreated>
    {
        public async Task Consume(ConsumeContext<DapperSqlOrderCreated> context)
        {
            state.IncrementCalls();
            Assert.True(session.IsActive);
            Assert.NotNull(session.Connection);
            Assert.NotNull(session.Transaction);

            // Simulate user SQL or stored procedure turning NOCOUNT ON before outbox/saga mutations.
            await session.Connection!.ExecuteAsync(
                "SET NOCOUNT ON; INSERT INTO [orders].[OrderRecords] ([Id], [OrderNumber], [Amount]) VALUES (@Id, @OrderNumber, @Amount);",
                new { Id = context.Message.OrderId, context.Message.OrderNumber, context.Message.Amount },
                session.Transaction);

            var sagaStore = sagaStores.Last();
            await sagaStore.Insert(
                new SagaInstance<TestSagaState>(
                    "dapper-sql-saga",
                    context.Message.OrderNumber,
                    "created",
                    new TestSagaState { OrderNumber = context.Message.OrderNumber, Confirmed = false },
                    null,
                    null,
                    context.Envelope.TenantId),
                context.CancellationToken);

            await outbox.EnqueueAsync(new DapperSqlOrderConfirmed(context.Message.OrderNumber), context.CancellationToken);

            if (state.ShouldFail)
            {
                throw new InvalidOperationException("Simulated consumer failure inside ambient transaction.");
            }

            state.Done.TrySetResult();
        }
    }

    public sealed class RcsiConcurrentState
    {
        private int _runs;
        private int _outerStarted;
        private int _outerSettled;
        public int Runs => Volatile.Read(ref _runs);
        public int IncrementRuns() => Interlocked.Increment(ref _runs);
        public void OnOuterStarted()
        {
            if (Interlocked.Increment(ref _outerStarted) >= 2)
            {
                BothStarted.TrySetResult();
            }
        }
        public void OnOuterSettled()
        {
            if (Interlocked.Increment(ref _outerSettled) >= 2)
            {
                BothSettled.TrySetResult();
            }
        }
        public TaskCompletionSource FirstEntered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource ReleaseFirst { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource BothStarted { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource BothSettled { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    public sealed class RcsiOuterObserverMiddleware(RcsiConcurrentState state) : IConsumeMiddleware
    {
        public async Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
        {
            state.OnOuterStarted();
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

    public sealed class RcsiConcurrentConsumer(RcsiConcurrentState state) : IConsumer<DapperSqlOrderCreated>
    {
        public async Task Consume(ConsumeContext<DapperSqlOrderCreated> context)
        {
            var run = state.IncrementRuns();
            if (run == 1)
            {
                state.FirstEntered.TrySetResult();
                await state.ReleaseFirst.Task.WaitAsync(TimeSpan.FromSeconds(10), context.CancellationToken);
            }
        }
    }

    [Fact]
    public async Task SchemaInitializer_IsIdempotent_UnderConcurrency_And_CreatesSequenceAndVersionTable()
    {
        await using var db = await fixture.CreateDatabaseAsync(initializeDapperSchema: false, schema: "custom_msg");

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterDapperSqlServer(db.ConnectionString, o => o.Schema = "custom_msg");
        await using var sp = services.BuildServiceProvider();

        var init = sp.GetRequiredService<IDapperMessagingSchemaInitializer>();
        await Task.WhenAll(init.EnsureSchemaAsync(), init.EnsureSchemaAsync());
        await init.EnsureSchemaAsync();

        var versionCount = await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [custom_msg].[__AsterDapperSchemaVersions];");
        var hasSeq = await db.QueryScalarAsync<int>("SELECT CASE WHEN COL_LENGTH(N'[custom_msg].[OutboxDeliveries]', N'Sequence') IS NOT NULL THEN 1 ELSE 0 END;");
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
                services.AddAsterDapperSqlServer(emptyDb.ConnectionString);
            })
            .Build();

        var ex1 = await Assert.ThrowsAsync<InvalidOperationException>(() => hostMissing.StartAsync());
        Assert.Contains("does not exist", ex1.Message, StringComparison.OrdinalIgnoreCase);

        await using var partialDb = await fixture.CreateDatabaseAsync(initializeDapperSchema: true);
        await partialDb.ExecuteSqlAsync("""
            DROP INDEX [IX_OutboxDeliveries_Claim] ON [messaging].[OutboxDeliveries];
            ALTER TABLE [messaging].[OutboxDeliveries] DROP COLUMN [Sequence];
            """);

        using var hostMissingSeq = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddAsterMessaging(m => m.AddTransport<InMemoryTransport>("mem"));
                services.AddAsterDapperSqlServer(partialDb.ConnectionString);
            })
            .Build();

        var ex2 = await Assert.ThrowsAsync<InvalidOperationException>(() => hostMissingSeq.StartAsync());
        Assert.Contains("Sequence", ex2.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public async Task Interop_EfMigrations_And_Dapper_Work_Bidirectionally()
    {
        // Direction A: Database migrated by EF Core ONLY (__AsterDapperSchemaVersions does NOT exist).
        await using var efDb = await fixture.CreateDatabaseAsync(initializeDapperSchema: false, migrateEfSchema: true);
        await efDb.EnsureBusinessTablesAsync();

        using var dapperHost = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddMessageContract<DapperSqlOrderCreated>();
                    m.AddMessageContract<DapperSqlOrderConfirmed>();
                });
                services.AddAsterDapperSqlServer(efDb.ConnectionString, o => o.DefaultTransport = "mem");
                services.AddAsterDapperSagaStore(o => o.Sagas.Add(typeof(TestSagaState)));
            })
            .Build();

        await dapperHost.StartAsync();
        try
        {
            var dapperPublisher = dapperHost.Services.GetRequiredService<IDapperOutboxPublisher>();
            var dapperStore = dapperHost.Services.GetRequiredService<IOutboxStore>();
            var dapperSagaStore = dapperHost.Services.GetServices<ISagaStore>().Single();

            await using (var conn = new SqlConnection(efDb.ConnectionString))
            {
                await conn.OpenAsync();
                await using var tx = await conn.BeginTransactionAsync();
                await dapperPublisher.EnqueueAsync(conn, tx, new DapperSqlOrderCreated(Guid.NewGuid(), "INTEROP-EF-1", 42m));
                await tx.CommitAsync();
            }

            await dapperSagaStore.Insert(
                new SagaInstance<TestSagaState>(
                    "interop-saga",
                    "INTEROP-EF-1",
                    "open",
                    new TestSagaState { OrderNumber = "INTEROP-EF-1", Confirmed = false },
                    null,
                    null,
                    tenantId: "tenant-x"),
                CancellationToken.None);

            // EF Store reads Dapper-enqueued delivery; EF DbContext loads & updates Dapper-inserted saga.
            var efServices = new ServiceCollection();
            efServices.AddLogging();
            efServices.AddDbContext<DapperInteropOrdersDbContext>(o => o.UseSqlServer(efDb.ConnectionString));
            efServices.AddAsterMessaging(m =>
            {
                m.AddTransport<InMemoryTransport>("mem");
                m.AddMessageContract<DapperSqlOrderCreated>();
                m.AddMessageContract<DapperSqlOrderConfirmed>();
            });
            efServices.AddAsterSqlServerOutboxStore(efDb.ConnectionString);
            efServices.AddAsterOutbox<DapperInteropOrdersDbContext>(o => o.DefaultTransport = "mem");
            efServices.AddAsterSagaStore<DapperInteropOrdersDbContext>(o => o.Sagas.Add(typeof(TestSagaState)));

            await using var efSp = efServices.BuildServiceProvider();
            var efOutboxStore = efSp.GetRequiredService<IOutboxStore>();
            var efClaimed = await efOutboxStore.Claim(10, TimeSpan.FromMinutes(1), ["mem"]);
            var claimedOne = Assert.Single(efClaimed);
            Assert.Equal("publish:dapper.sql.order-created/v1", claimedOne.Destination);
            Assert.True(await efOutboxStore.MarkPublished(claimedOne.DeliveryId, claimedOne.LeaseToken));

            await using (var scope = efSp.CreateAsyncScope())
            {
                var efPublisher = scope.ServiceProvider.GetRequiredService<IOutboxPublisher<DapperInteropOrdersDbContext>>();
                var efDbCtx = scope.ServiceProvider.GetRequiredService<DapperInteropOrdersDbContext>();
                var efSagaStore = scope.ServiceProvider.GetServices<ISagaStore>().Single();

                var loaded = await efSagaStore.Load<TestSagaState>("interop-saga", "INTEROP-EF-1", CancellationToken.None);
                Assert.NotNull(loaded);
                Assert.Equal("tenant-x", loaded.TenantId);
                loaded.Data.Confirmed = true;
                await efSagaStore.Update(
                    new SagaInstance<TestSagaState>("interop-saga", "INTEROP-EF-1", "done", loaded.Data, DateTimeOffset.UtcNow, loaded.ConcurrencyToken, "tenant-x"),
                    CancellationToken.None);

                await efPublisher.EnqueueAsync(efDbCtx, new DapperSqlOrderConfirmed("INTEROP-EF-1"));
                await efDbCtx.SaveChangesAsync();
            }

            // Dapper Store claims EF-enqueued message; Dapper SagaStore sees EF's update.
            var dapperClaimed = await dapperStore.Claim(10, TimeSpan.FromMinutes(1), ["mem"]);
            var item = Assert.Single(dapperClaimed);
            Assert.Equal("publish:dapper.sql.order-confirmed/v1", item.Destination);
            Assert.True(await dapperStore.MarkPublished(item.DeliveryId, item.LeaseToken));

            var finalSaga = await dapperSagaStore.Load<TestSagaState>("interop-saga", "INTEROP-EF-1", CancellationToken.None);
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
    public async Task CallerTransaction_And_BatchBulkVsMixedNotBefore_PreserveFifoOrder()
    {
        await using var db = await fixture.CreateDatabaseAsync(initializeDapperSchema: true);
        await db.EnsureBusinessTablesAsync();

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddMessageContract<DapperSqlOrderCreated>();
        });
        services.AddAsterDapperSqlServer(db.ConnectionString, o => o.DefaultTransport = "mem");
        await using var sp = services.BuildServiceProvider();

        var publisher = sp.GetRequiredService<IDapperOutboxPublisher>();
        var batchPublisher = sp.GetRequiredService<IDapperOutboxBatchPublisher>();
        var store = sp.GetRequiredService<IOutboxStore>();

        // 1. Caller rollback rolls back both business row and outbox row.
        await using (var conn = new SqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();
            await conn.ExecuteAsync(
                "INSERT INTO [orders].[OrderRecords] ([Id], [OrderNumber], [Amount]) VALUES (@Id, @OrderNumber, @Amount);",
                new { Id = Guid.NewGuid(), OrderNumber = "ROLLBACK-1", Amount = 10m },
                tx);
            await publisher.EnqueueAsync(conn, tx, new DapperSqlOrderCreated(Guid.NewGuid(), "ROLLBACK-1", 10m));
            await tx.RollbackAsync();
        }

        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [orders].[OrderRecords];"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages];"));

        // 2. Batch >= 32 (50 items) uses SqlBulkCopy and preserves strict FIFO sequence.
        var bulkEvents = Enumerable.Range(0, 50)
            .Select(i => new DapperSqlOrderCreated(Guid.NewGuid(), $"BULK-{i:D3}", 100m + i))
            .ToArray();
        await using (var conn = new SqlConnection(db.ConnectionString))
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
            .Select(i => new DapperSqlOrderCreated(Guid.NewGuid(), $"MIX-{i:D3}", 200m + i))
            .ToArray();
        await using (var conn = new SqlConnection(db.ConnectionString))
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
        Assert.Equal(4, immediateMixed.Count); // MIX-000, MIX-010, MIX-020, MIX-030
    }

    [Fact]
    public async Task AmbientConsumeSession_SetNocountOn_CheckFirst_And_RollbackAtomicity()
    {
        await using var db = await fixture.CreateDatabaseAsync(initializeDapperSchema: true);
        await db.EnsureBusinessTablesAsync();

        var state = new AmbientSessionTestState { ShouldFail = false };

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddSingleton(state);
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddMessageContract<DapperSqlOrderCreated>();
                    m.AddMessageContract<DapperSqlOrderConfirmed>();
                    m.AddConsumer<AmbientNocountConsumer>();
                    m.ConfigureEndpoint<AmbientNocountConsumer>(e => e.Name = "orders-inbox");
                    m.UseConsumeMiddleware<AmbientOuterObserverMiddleware>(ConsumeMiddlewarePosition.Outer);
                });
                services.AddAsterDapperSqlServer(db.ConnectionString, o => o.DefaultTransport = "mem");
                services.AddAsterDapperInbox(o =>
                {
                    o.Consumers.Add(typeof(AmbientNocountConsumer));
                    o.DuplicateCheck = InboxDuplicateCheck.CheckFirst;
                });
                services.AddAsterDapperSagaStore(o => o.Sagas.Add(typeof(TestSagaState)));
            })
            .Build();

        await host.StartAsync();
        try
        {
            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
            await publisher.Publish(
                new DapperSqlOrderCreated(Guid.NewGuid(), "AMB-OK-1", 88m),
                new PublishOptions { MessageId = "amb-msg-1", TenantId = "tenant-a" });
            await state.Done.Task.WaitAsync(TimeSpan.FromSeconds(10));

            Assert.Equal(1, state.ConsumerCalls);
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [orders].[OrderRecords] WHERE OrderNumber = N'AMB-OK-1';"));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages] WHERE MessageId = N'amb-msg-1' AND ConsumerName = N'orders-inbox';"));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[SagaStates] WHERE CorrelationId = N'AMB-OK-1';"));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages];"));

            // Duplicate delivery under CheckFirst + NOCOUNT session must skip cleanly.
            await publisher.Publish(
                new DapperSqlOrderCreated(Guid.NewGuid(), "AMB-OK-1", 88m),
                new PublishOptions { MessageId = "amb-msg-1", TenantId = "tenant-a" });
            await state.SecondSettled.Task.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.Equal(1, state.ConsumerCalls);

            // Now force exception inside handler -> business row + saga + outbox + inbox ALL roll back!
            state.ShouldFail = true;
            await publisher.Publish(
                new DapperSqlOrderCreated(Guid.NewGuid(), "AMB-FAIL-2", 99m),
                new PublishOptions { MessageId = "amb-msg-2", TenantId = "tenant-a" });

            var dlq = host.Services.GetRequiredService<IDeadLetterAdmin>();
            var deadline = DateTime.UtcNow.AddSeconds(10);
            while ((await dlq.Inspect("mem", "orders-inbox", 10)).Count == 0 && DateTime.UtcNow < deadline)
            {
                await Task.Delay(30);
            }

            Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [orders].[OrderRecords] WHERE OrderNumber = N'AMB-FAIL-2';"));
            Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages] WHERE MessageId = N'amb-msg-2';"));
            Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[SagaStates] WHERE CorrelationId = N'AMB-FAIL-2';"));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages];"));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Rcsi_ConcurrentDuplicateDelivery_SuppressesSecondSafely()
    {
        await using var db = await fixture.CreateDatabaseAsync(initializeDapperSchema: true, enableRcsi: true);
        var state = new RcsiConcurrentState();

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddSingleton(state);
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddMessageContract<DapperSqlOrderCreated>();
                    m.AddConsumer<RcsiConcurrentConsumer>();
                    m.ConfigureEndpoint<RcsiConcurrentConsumer>(e =>
                    {
                        e.Name = "rcsi-ep";
                        e.ConcurrentMessageLimit = 2;
                    });
                    m.UseConsumeMiddleware<RcsiOuterObserverMiddleware>(ConsumeMiddlewarePosition.Outer);
                });
                services.AddAsterDapperSqlServer(db.ConnectionString, o => o.DefaultTransport = "mem");
                services.AddAsterDapperInbox(o => o.Consumers.Add(typeof(RcsiConcurrentConsumer)));
            })
            .Build();

        await host.StartAsync();
        try
        {
            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
            await Task.WhenAll(
                publisher.Publish(new DapperSqlOrderCreated(Guid.NewGuid(), "RCSI-1", 10m), new PublishOptions { MessageId = "rcsi-dup" }),
                publisher.Publish(new DapperSqlOrderCreated(Guid.NewGuid(), "RCSI-1", 10m), new PublishOptions { MessageId = "rcsi-dup" }));

            await Task.WhenAll(state.FirstEntered.Task, state.BothStarted.Task).WaitAsync(TimeSpan.FromSeconds(10));
            state.ReleaseFirst.TrySetResult();
            await state.BothSettled.Task.WaitAsync(TimeSpan.FromSeconds(10));

            Assert.Equal(1, state.Runs);
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages] WHERE MessageId = N'rcsi-dup';"));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task SagaStore_Update_Rejects_OverlengthToken_WithMatching8BytePrefix_And_EnforcesTenantIsolation()
    {
        await using var db = await fixture.CreateDatabaseAsync(initializeDapperSchema: true);

        var services = new ServiceCollection();
        services.AddLogging();
        services.AddAsterMessaging(m => m.AddTransport<InMemoryTransport>("mem"));
        services.AddAsterDapperSqlServer(db.ConnectionString, o => o.DefaultTransport = "mem");
        services.AddAsterDapperSagaStore(o => o.Sagas.Add(typeof(TestSagaState)));
        await using var sp = services.BuildServiceProvider();

        var sagaStore = sp.GetServices<ISagaStore>().Single();
        await sagaStore.Insert(
            new SagaInstance<TestSagaState>(
                "dapper-sql-saga",
                "corr-ver-len",
                "active",
                new TestSagaState { OrderNumber = "ORD-1", Confirmed = false },
                completedAtUtc: null,
                concurrencyToken: null,
                tenantId: "Tenant-Secret-A"),
            CancellationToken.None);

        var loaded = await sagaStore.Load<TestSagaState>("dapper-sql-saga", "corr-ver-len", CancellationToken.None);
        Assert.NotNull(loaded);
        var actualVersion = Assert.IsType<byte[]>(loaded.ConcurrencyToken);
        Assert.Equal(8, actualVersion.Length);

        // Cross-tenant (including case-only difference under CI collation) must reject without leaking tenant.
        var caseMismatch = new SagaInstance<TestSagaState>(
            loaded.SagaName,
            loaded.CorrelationId,
            "done",
            loaded.Data,
            null,
            actualVersion,
            tenantId: "tenant-secret-a");
        var tenantEx = await Assert.ThrowsAsync<MessageRejectedException>(() => sagaStore.Update(caseMismatch, CancellationToken.None));
        Assert.DoesNotContain("Tenant-Secret-A", tenantEx.ToString(), StringComparison.OrdinalIgnoreCase);

        // Overlength 16-byte token sharing the exact 8-byte prefix must NOT truncate to match rowversion.
        var padded16 = new byte[16];
        actualVersion.CopyTo(padded16, 0);
        padded16[8] = 0xAA;
        var badTokenInstance = new SagaInstance<TestSagaState>(
            loaded.SagaName,
            loaded.CorrelationId,
            "done",
            loaded.Data,
            null,
            padded16,
            tenantId: "Tenant-Secret-A");
        await Assert.ThrowsAsync<SagaConcurrencyException>(() => sagaStore.Update(badTokenInstance, CancellationToken.None));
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
            m.AddMessageContract<DapperSqlOrderCreated>();
        });
        services.AddAsterDapperSqlServer(db.ConnectionString, o => o.DefaultTransport = "mem");
        await using var sp = services.BuildServiceProvider();

        var publisher = sp.GetRequiredService<IDapperOutboxPublisher>();
        var store = sp.GetRequiredService<IOutboxStore>();
        var admin = sp.GetRequiredService<IOutboxAdmin>();

        var prefix128 = new string('s', 96) + Guid.NewGuid().ToString("N");
        await using (var conn = new SqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();
            await publisher.EnqueueAsync(
                conn,
                tx,
                new DapperSqlOrderCreated(Guid.NewGuid(), "SCHED-128", 10m),
                new DapperOutboxPublishOptions { MessageId = prefix128, NotBefore = DateTimeOffset.UtcNow.AddHours(1) });
            await tx.CommitAsync();
        }

        Assert.False(await admin.CancelScheduled(prefix128 + "x"));
        Assert.True(await admin.CancelScheduled(prefix128));
        Assert.False(await admin.CancelScheduled(prefix128));

        // Store connections force Enlist=false so ambient TransactionScope rollback does not undo store marks.
        await using (var conn = new SqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();
            await publisher.EnqueueAsync(
                conn,
                tx,
                new DapperSqlOrderCreated(Guid.NewGuid(), "ENLIST-1", 11m),
                new DapperOutboxPublishOptions { MessageId = "enlist-sql-1" });
            await tx.CommitAsync();
        }

        using (var scope = new System.Transactions.TransactionScope(System.Transactions.TransactionScopeAsyncFlowOption.Enabled))
        {
            var claimed = Assert.Single(await store.Claim(1, TimeSpan.FromMinutes(1), ["mem"]));
            Assert.True(await store.MarkPublished(claimed.DeliveryId, claimed.LeaseToken));
        }

        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] WHERE Status = 2;"));
    }

    [Fact]
    public async Task DeletePublishedOutboxSql_Step2RecheckAlone_DeletesOnlyFullyEligibleCandidate()
    {
        await using var db = await fixture.CreateDatabaseAsync(initializeDapperSchema: true, enableRcsi: false);

        var cutoff = new DateTime(2026, 6, 15, 11, 0, 0, DateTimeKind.Utc);
        var createdOld = cutoff.AddHours(-1);
        var publishedOld = cutoff.AddMinutes(-10);

        var idPending = Guid.NewGuid();
        var idInFlight = Guid.NewGuid();
        var idRecentPublished = Guid.NewGuid();
        var idEligible = Guid.NewGuid();

        await using (var conn = new SqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = """
                SET NOCOUNT ON;
                INSERT [messaging].[OutboxMessages] (Id, MessageId, MessageType, SchemaVersion, ContentType, Payload, Headers, CreatedAtUtc)
                VALUES
                    (@idA, N'dapper-step2-status0', N'T', 1, N'application/json', N'{}', N'{}', @createdOld),
                    (@idB, N'dapper-step2-status1', N'T', 1, N'application/json', N'{}', N'{}', @createdOld),
                    (@idC, N'dapper-step2-status2-recent', N'T', 1, N'application/json', N'{}', N'{}', @createdOld),
                    (@idD, N'dapper-step2-status2-eligible', N'T', 1, N'application/json', N'{}', N'{}', @createdOld);

                INSERT [messaging].[OutboxDeliveries] (Id, OutboxMessageId, TransportName, Destination, Status, AttemptCount, PublishedAtUtc, CreatedAtUtc, NextAttemptAtUtc)
                VALUES
                    (NEWID(), @idA, N'mem', N'publish:T/v1', 0, 0, NULL, @createdOld, @createdOld),
                    (NEWID(), @idB, N'mem', N'publish:T/v1', 1, 1, NULL, @createdOld, @createdOld),
                    (NEWID(), @idC, N'mem', N'publish:T/v1', 2, 1, @cutoff, @createdOld, @createdOld),
                    (NEWID(), @idD, N'mem', N'publish:T/v1', 2, 1, @publishedOld, @createdOld, @createdOld);
                """;
            cmd.Parameters.Add("@idA", SqlDbType.UniqueIdentifier).Value = idPending;
            cmd.Parameters.Add("@idB", SqlDbType.UniqueIdentifier).Value = idInFlight;
            cmd.Parameters.Add("@idC", SqlDbType.UniqueIdentifier).Value = idRecentPublished;
            cmd.Parameters.Add("@idD", SqlDbType.UniqueIdentifier).Value = idEligible;
            cmd.Parameters.Add("@createdOld", SqlDbType.DateTime2).Value = createdOld;
            cmd.Parameters.Add("@cutoff", SqlDbType.DateTime2).Value = cutoff;
            cmd.Parameters.Add("@publishedOld", SqlDbType.DateTime2).Value = publishedOld;
            await cmd.ExecuteNonQueryAsync();
        }

        var fullSql = SqlServerDapperPersistenceProvider.BuildDeletePublishedOutboxSql("messaging");
        const string marker = "SET NOCOUNT OFF;";
        var markerIndex = fullSql.IndexOf(marker, StringComparison.Ordinal);
        Assert.True(markerIndex >= 0, "Expected two-step @candidates with SET NOCOUNT OFF; marker in BuildDeletePublishedOutboxSql.");
        var step2Sql = fullSql[(markerIndex + marker.Length)..];

        int deleted;
        await using (var conn = new SqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = $"""
                SET NOCOUNT ON;
                DECLARE @candidates TABLE (Id uniqueidentifier NOT NULL PRIMARY KEY);
                INSERT @candidates (Id) VALUES (@idA), (@idB), (@idC), (@idD);
                SET NOCOUNT OFF;
                {step2Sql}
                """;
            cmd.Parameters.Add("@cutoff", SqlDbType.DateTime2).Value = cutoff;
            cmd.Parameters.Add("@idA", SqlDbType.UniqueIdentifier).Value = idPending;
            cmd.Parameters.Add("@idB", SqlDbType.UniqueIdentifier).Value = idInFlight;
            cmd.Parameters.Add("@idC", SqlDbType.UniqueIdentifier).Value = idRecentPublished;
            cmd.Parameters.Add("@idD", SqlDbType.UniqueIdentifier).Value = idEligible;
            deleted = await cmd.ExecuteNonQueryAsync();
        }

        Assert.Equal(1, deleted);

        foreach (var survivingId in new[] { idPending, idInFlight, idRecentPublished })
        {
            Assert.Equal(1, await db.QueryScalarAsync<int>($"SELECT COUNT(*) FROM [messaging].[OutboxMessages] WHERE Id = '{survivingId}';"));
            Assert.Equal(1, await db.QueryScalarAsync<int>($"SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] WHERE OutboxMessageId = '{survivingId}';"));
        }

        Assert.Equal(0, await db.QueryScalarAsync<int>($"SELECT COUNT(*) FROM [messaging].[OutboxMessages] WHERE Id = '{idEligible}';"));
        Assert.Equal(0, await db.QueryScalarAsync<int>($"SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] WHERE OutboxMessageId = '{idEligible}';"));
    }

    [Fact]
    public async Task Inbox_ConcurrentDistinctMessageIds_DoNotSerializeOrTimeout_UnderOpenTransaction()
    {
        await using var db = await fixture.CreateDatabaseAsync(initializeDapperSchema: true, enableRcsi: true);

        var provider = new SqlServerDapperPersistenceProvider();
        await using var conn1 = new SqlConnection(db.ConnectionString);
        await conn1.OpenAsync();
        await using var tx1 = (SqlTransaction)await conn1.BeginTransactionAsync(IsolationLevel.ReadCommitted);

        var inserted1 = await provider.TryInsertInboxFirstAsync(
            conn1,
            tx1,
            "messaging",
            new InboxInsertRecord("conc-ep", "mem", "inbox-conc-A", "test.evt", DateTime.UtcNow),
            TimeSpan.FromSeconds(5),
            CancellationToken.None);
        Assert.True(inserted1);

        // With WITH (UPDLOCK, HOLDLOCK), Tx1 holds a RangeS-U gap lock on PK_InboxMessages and blocks distinct inbox-conc-B until timeout.
        await using var conn2 = new SqlConnection(db.ConnectionString);
        await conn2.OpenAsync();
        await using var tx2 = (SqlTransaction)await conn2.BeginTransactionAsync(IsolationLevel.ReadCommitted);

        var inserted2 = await provider.TryInsertInboxFirstAsync(
            conn2,
            tx2,
            "messaging",
            new InboxInsertRecord("conc-ep", "mem", "inbox-conc-B", "test.evt", DateTime.UtcNow),
            TimeSpan.FromSeconds(2),
            CancellationToken.None);
        Assert.True(inserted2);

        await tx2.CommitAsync();
        await tx1.CommitAsync();
    }
}
