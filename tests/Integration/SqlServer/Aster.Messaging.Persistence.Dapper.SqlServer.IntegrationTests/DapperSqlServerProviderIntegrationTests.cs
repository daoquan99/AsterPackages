using System.Collections;
using System.Data;
using System.Data.Common;
using System.Diagnostics.CodeAnalysis;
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
using Microsoft.Extensions.Logging;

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

    [Fact]
    public async Task BulkInsert_WithCheckConstraints_KeepsForeignKeyTrusted()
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

        var batchPublisher = sp.GetRequiredService<IDapperOutboxBatchPublisher>();
        var events = Enumerable.Range(0, 40)
            .Select(i => new DapperSqlOrderCreated(Guid.NewGuid(), $"FK-{i:D3}", 10m + i))
            .ToArray();

        await using (var conn = new SqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();
            await batchPublisher.EnqueueBatchAsync(conn, tx, events);
            await tx.CommitAsync();
        }

        var isNotTrusted = await db.QueryScalarAsync<int>(
            "SELECT CAST(is_not_trusted AS int) FROM sys.foreign_keys WHERE name = N'FK_OutboxDeliveries_OutboxMessages_OutboxMessageId';");
        Assert.Equal(0, isNotTrusted);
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
            m.AddMessageContract<DapperSqlOrderCreated>();
        });
        services.AddAsterDapperSqlServer(o =>
        {
            o.DefaultTransport = "mem";
            o.ConnectionFactory = _ => new PassThroughDbConnection(new SqlConnection(db.ConnectionString));
        });
        services.AddAsterDapperSagaStore(o => o.Sagas.Add(typeof(TestSagaState)));
        await using var sp = services.BuildServiceProvider();

        var publisher = sp.GetRequiredService<IDapperOutboxPublisher>();
        var batchPublisher = sp.GetRequiredService<IDapperOutboxBatchPublisher>();
        var store = sp.GetRequiredService<IOutboxStore>();
        var batchStore = sp.GetRequiredService<IOutboxBatchStore>();
        var admin = sp.GetRequiredService<IOutboxAdmin>();
        var cleanup = sp.GetRequiredService<IMessagingCleanupStore>();
        var sagaStore = sp.GetServices<ISagaStore>().Single();

        // Single + small batch (< 32) + large batch (>= 32) via wrapped connection/transaction.
        await using (var wrappedConn = new PassThroughDbConnection(new SqlConnection(db.ConnectionString)))
        {
            await wrappedConn.OpenAsync();
            await using var wrappedTx = await wrappedConn.BeginTransactionAsync();

            await publisher.EnqueueAsync(
                wrappedConn,
                wrappedTx,
                new DapperSqlOrderCreated(Guid.NewGuid(), "WRAP-SINGLE", 1m),
                new DapperOutboxPublishOptions { MessageId = "wrap-single" });

            var smallBatch = Enumerable.Range(0, 5)
                .Select(i => new DapperSqlOrderCreated(Guid.NewGuid(), $"WRAP-SM-{i:D2}", 10m + i))
                .ToArray();
            await batchPublisher.EnqueueBatchAsync(
                wrappedConn,
                wrappedTx,
                smallBatch,
                e => new DapperOutboxPublishOptions { MessageId = e.OrderNumber });

            var largeBatch = Enumerable.Range(0, 40)
                .Select(i => new DapperSqlOrderCreated(Guid.NewGuid(), $"WRAP-LG-{i:D2}", 100m + i))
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
        Assert.Equal("wrap-single", claimed[0].Envelope.MessageId);
        Assert.Equal("WRAP-SM-00", claimed[1].Envelope.MessageId);
        Assert.Equal("WRAP-LG-39", claimed[45].Envelope.MessageId);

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
            new SagaInstance<TestSagaState>("wrap-saga", "wrap-corr-1", "active", new TestSagaState { OrderNumber = "W1" }, null, null),
            CancellationToken.None);
        var loaded = await sagaStore.Load<TestSagaState>("wrap-saga", "wrap-corr-1", CancellationToken.None);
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
            ALTER TABLE [messaging].[OutboxDeliveries]
            ADD CONSTRAINT [CK_TestFailDelivery] CHECK ([Destination] NOT LIKE N'%fail-delivery%');
            """);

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

        // 1. Single enqueue failure caught and committed
        await using (var conn = new SqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();
            await conn.ExecuteAsync(
                "INSERT INTO [orders].[OrderRecords] ([Id], [OrderNumber], [Amount]) VALUES (@Id, @OrderNumber, @Amount);",
                new { Id = Guid.NewGuid(), OrderNumber = "BIZ-SINGLE-1", Amount = 5m },
                tx);

            await Assert.ThrowsAsync<SqlException>(() =>
                publisher.EnqueueAsync(
                    conn,
                    tx,
                    new DapperSqlOrderCreated(Guid.NewGuid(), "FAIL-1", 5m),
                    new DapperOutboxPublishOptions { MessageId = "fail-single-1", SendTo = "fail-delivery" }));

            await tx.CommitAsync();
        }

        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [orders].[OrderRecords] WHERE OrderNumber = N'BIZ-SINGLE-1';"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages];"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxDeliveries];"));

        // 2. Multi-row batch (< 32) failure caught and committed
        var smallBatch = Enumerable.Range(0, 5)
            .Select(i => new DapperSqlOrderCreated(Guid.NewGuid(), $"FAIL-SM-{i}", 10m))
            .ToArray();
        await using (var conn = new SqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();
            await conn.ExecuteAsync(
                "INSERT INTO [orders].[OrderRecords] ([Id], [OrderNumber], [Amount]) VALUES (@Id, @OrderNumber, @Amount);",
                new { Id = Guid.NewGuid(), OrderNumber = "BIZ-MULTI-1", Amount = 6m },
                tx);

            await Assert.ThrowsAsync<SqlException>(() =>
                batchPublisher.EnqueueBatchAsync(
                    conn,
                    tx,
                    smallBatch,
                    e => new DapperOutboxPublishOptions
                    {
                        MessageId = e.OrderNumber,
                        SendTo = e.OrderNumber == "FAIL-SM-4" ? "fail-delivery" : "ok-queue",
                    }));

            await tx.CommitAsync();
        }

        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [orders].[OrderRecords] WHERE OrderNumber = N'BIZ-MULTI-1';"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages];"));

        // 3. Bulk batch (>= 32) failure caught and committed
        var bulkBatch = Enumerable.Range(0, 35)
            .Select(i => new DapperSqlOrderCreated(Guid.NewGuid(), $"FAIL-LG-{i}", 20m))
            .ToArray();
        await using (var conn = new SqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();
            await conn.ExecuteAsync(
                "INSERT INTO [orders].[OrderRecords] ([Id], [OrderNumber], [Amount]) VALUES (@Id, @OrderNumber, @Amount);",
                new { Id = Guid.NewGuid(), OrderNumber = "BIZ-BULK-1", Amount = 7m },
                tx);

            await Assert.ThrowsAsync<SqlException>(() =>
                batchPublisher.EnqueueBatchAsync(
                    conn,
                    tx,
                    bulkBatch,
                    e => new DapperOutboxPublishOptions
                    {
                        MessageId = e.OrderNumber,
                        SendTo = e.OrderNumber == "FAIL-LG-34" ? "fail-delivery" : "ok-queue",
                    }));

            await tx.CommitAsync();
        }

        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [orders].[OrderRecords] WHERE OrderNumber = N'BIZ-BULK-1';"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages];"));

        // 4. Mid-batch cancellation on single enqueue (blocked on OutboxDeliveries after OutboxMessages inserted)
        await using (var blockerConn = new SqlConnection(db.ConnectionString))
        {
            await blockerConn.OpenAsync();
            await using var blockerTx = await blockerConn.BeginTransactionAsync();
            await blockerConn.ExecuteAsync(
                "SELECT TOP (1) 1 FROM [messaging].[OutboxDeliveries] WITH (TABLOCKX, HOLDLOCK);",
                transaction: blockerTx);

            await using var conn = new SqlConnection(db.ConnectionString);
            await conn.OpenAsync();
            await using var tx = await conn.BeginTransactionAsync();
            await conn.ExecuteAsync(
                "INSERT INTO [orders].[OrderRecords] ([Id], [OrderNumber], [Amount]) VALUES (@Id, @OrderNumber, @Amount);",
                new { Id = Guid.NewGuid(), OrderNumber = "BIZ-CANCEL-1", Amount = 8m },
                tx);

            using var cts = new CancellationTokenSource();
            var enqueueTask = publisher.EnqueueAsync(
                conn,
                tx,
                new DapperSqlOrderCreated(Guid.NewGuid(), "CANCEL-1", 8m),
                new DapperOutboxPublishOptions { MessageId = "cancel-single-1", SendTo = "ok-queue" },
                cts.Token);

            // Wait deterministically until OutboxMessages INSERT executes inside the single T-SQL batch and blocks on OutboxDeliveries.
            await using var probeConn = new SqlConnection(db.ConnectionString);
            await probeConn.OpenAsync();
            var seen = 0;
            for (var i = 0; i < 200; i++)
            {
                seen = await probeConn.ExecuteScalarAsync<int>(
                    "SELECT COUNT(*) FROM [messaging].[OutboxMessages] WITH (READUNCOMMITTED) WHERE MessageId = N'cancel-single-1';");
                if (seen > 0)
                {
                    break;
                }

                await Task.Delay(15);
            }

            Assert.True(seen > 0, "Expected OutboxMessages row to be visible under READUNCOMMITTED before cancelling mid-batch.");
            cts.Cancel();
            await Assert.ThrowsAnyAsync<Exception>(() => enqueueTask);

            await blockerTx.RollbackAsync();
            await tx.CommitAsync();
        }

        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [orders].[OrderRecords] WHERE OrderNumber = N'BIZ-CANCEL-1';"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages];"));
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
            m.AddMessageContract<DapperSqlOrderCreated>();
        });
        services.AddAsterDapperSqlServer(db.ConnectionString, o =>
        {
            o.DefaultTransport = "mem";
            o.BulkInsertThreshold = 10;
        });
        await using var sp = services.BuildServiceProvider();

        var publisher = sp.GetRequiredService<IDapperOutboxPublisher>();
        var batchPublisher = sp.GetRequiredService<IDapperOutboxBatchPublisher>();

        // Case 1: Single enqueue #1 -> business write B -> single enqueue #2 cancelled right before ExecuteAsync (SqlClient never sends batch).
        await using (var conn = new SqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var tx = (SqlTransaction)await conn.BeginTransactionAsync();

            await conn.ExecuteAsync(
                "INSERT INTO [orders].[OrderRecords] ([Id], [OrderNumber], [Amount]) VALUES (@Id, @OrderNumber, @Amount);",
                new { Id = Guid.NewGuid(), OrderNumber = "BIZ-P2A-A", Amount = 10m },
                tx);

            await publisher.EnqueueAsync(
                conn,
                tx,
                new DapperSqlOrderCreated(Guid.NewGuid(), "P2A-1", 10m),
                new DapperOutboxPublishOptions { MessageId = "p2a-msg-1" });

            await conn.ExecuteAsync(
                "INSERT INTO [orders].[OrderRecords] ([Id], [OrderNumber], [Amount]) VALUES (@Id, @OrderNumber, @Amount);",
                new { Id = Guid.NewGuid(), OrderNumber = "BIZ-P2A-B", Amount = 20m },
                tx);

            using var cts2 = new CancellationTokenSource();
            await using var hookConn = new PassThroughDbConnection(conn, ownsInner: false, beforeNonQuery: () => cts2.Cancel());
            await using var hookTx = hookConn.WrapExistingTransaction(tx);

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                publisher.EnqueueAsync(
                    hookConn,
                    hookTx,
                    new DapperSqlOrderCreated(Guid.NewGuid(), "P2A-2", 20m),
                    new DapperOutboxPublishOptions { MessageId = "p2a-msg-2" },
                    cts2.Token));

            await tx.CommitAsync();
        }

        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [orders].[OrderRecords] WHERE OrderNumber = N'BIZ-P2A-A';"));
        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [orders].[OrderRecords] WHERE OrderNumber = N'BIZ-P2A-B';"));
        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages] WHERE MessageId = N'p2a-msg-1';"));
        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] d INNER JOIN [messaging].[OutboxMessages] m ON m.Id = d.OutboxMessageId WHERE m.MessageId = N'p2a-msg-1';"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages] WHERE MessageId = N'p2a-msg-2';"));

        // Case 2: Bulk batch enqueue #1 (ExecuteInSavepointAsync) -> business write C -> multi-row batch enqueue #2 cancelled before SAVE TRANSACTION.
        var batch1 = Enumerable.Range(0, 12)
            .Select(i => new DapperSqlOrderCreated(Guid.NewGuid(), $"p2a-b1-{i:D2}", 30m + i))
            .ToArray();
        var batch2 = Enumerable.Range(0, 3)
            .Select(i => new DapperSqlOrderCreated(Guid.NewGuid(), $"p2a-b2-{i:D2}", 50m + i))
            .ToArray();

        await using (var conn = new SqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var tx = (SqlTransaction)await conn.BeginTransactionAsync();

            await batchPublisher.EnqueueBatchAsync(conn, tx, batch1, e => new DapperOutboxPublishOptions { MessageId = e.OrderNumber });

            await conn.ExecuteAsync(
                "INSERT INTO [orders].[OrderRecords] ([Id], [OrderNumber], [Amount]) VALUES (@Id, @OrderNumber, @Amount);",
                new { Id = Guid.NewGuid(), OrderNumber = "BIZ-P2A-C", Amount = 40m },
                tx);

            using var cts2 = new CancellationTokenSource();
            await using var hookConn = new PassThroughDbConnection(conn, ownsInner: false, beforeNonQuery: () => cts2.Cancel());
            await using var hookTx = hookConn.WrapExistingTransaction(tx);

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                batchPublisher.EnqueueBatchAsync(hookConn, hookTx, batch2, e => new DapperOutboxPublishOptions { MessageId = e.OrderNumber }, cts2.Token));

            await tx.CommitAsync();
        }

        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [orders].[OrderRecords] WHERE OrderNumber = N'BIZ-P2A-C';"));
        Assert.Equal(12, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages] WHERE MessageId LIKE N'p2a-b1-%';"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages] WHERE MessageId LIKE N'p2a-b2-%';"));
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
            m.AddMessageContract<DapperSqlOrderCreated>();
        });
        services.AddAsterDapperSqlServer(db.ConnectionString, o =>
        {
            o.DefaultTransport = "mem";
            o.BulkInsertThreshold = 100;
        });
        await using var sp = services.BuildServiceProvider();

        var batchPublisher = sp.GetRequiredService<IDapperOutboxBatchPublisher>();
        var store = sp.GetRequiredService<IOutboxStore>();

        var events = Enumerable.Range(0, 25)
            .Select(i => new DapperSqlOrderCreated(Guid.NewGuid(), $"MR-{i:D2}", 10m + i))
            .ToArray();
        await using (var conn = new SqlConnection(db.ConnectionString))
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
    public async Task Enqueue_WithXactAbortOn_AndPreSendCancellation_KeepsTransactionCommittableAndPreservesEarlierWrites()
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
        services.AddAsterDapperSqlServer(db.ConnectionString, o =>
        {
            o.DefaultTransport = "mem";
            o.BulkInsertThreshold = 10;
        });
        await using var sp = services.BuildServiceProvider();

        var publisher = sp.GetRequiredService<IDapperOutboxPublisher>();
        var batchPublisher = sp.GetRequiredService<IDapperOutboxBatchPublisher>();
        var provider = new SqlServerDapperPersistenceProvider();

        // Case A: Multi-row batch enqueue (EnqueueBatchMultiRowAsync) with SET XACT_ABORT ON + pre-send cancel on first chunk carrying SAVE.
        var batch = Enumerable.Range(0, 3)
            .Select(i => new DapperSqlOrderCreated(Guid.NewGuid(), $"XA-MR-{i:D2}", 20m + i))
            .ToArray();

        await using (var conn = new SqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await conn.ExecuteAsync("SET XACT_ABORT ON;");
            await using var tx = (SqlTransaction)await conn.BeginTransactionAsync();

            await conn.ExecuteAsync(
                "INSERT INTO [orders].[OrderRecords] ([Id], [OrderNumber], [Amount]) VALUES (@Id, @OrderNumber, @Amount);",
                new { Id = Guid.NewGuid(), OrderNumber = "BIZ-XA-BATCH", Amount = 100m },
                tx);

            await publisher.EnqueueAsync(
                conn,
                tx,
                new DapperSqlOrderCreated(Guid.NewGuid(), "XA-OK-1", 10m),
                new DapperOutboxPublishOptions { MessageId = "xa-ok-1" });

            using var cts = new CancellationTokenSource();
            await using var hookConn = new PassThroughDbConnection(conn, ownsInner: false, beforeNonQuery: () => cts.Cancel());
            await using var hookTx = hookConn.WrapExistingTransaction(tx);

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                batchPublisher.EnqueueBatchAsync(
                    hookConn,
                    hookTx,
                    batch,
                    e => new DapperOutboxPublishOptions { MessageId = e.OrderNumber },
                    cts.Token));

            Assert.Equal(1, await conn.ExecuteScalarAsync<int>("SELECT XACT_STATE();", transaction: tx));
            Assert.Equal(16384, await conn.ExecuteScalarAsync<int>("SELECT @@OPTIONS & 16384;", transaction: tx));
            await tx.CommitAsync();
        }

        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [orders].[OrderRecords] WHERE OrderNumber = N'BIZ-XA-BATCH';"));
        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages] WHERE MessageId = N'xa-ok-1';"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages] WHERE MessageId LIKE N'XA-MR-%';"));

        // Case B: >200 deliveries single enqueue (EnqueueSingleAsync >200 deliveries) with SET XACT_ABORT ON + pre-send cancel on first chunk carrying SAVE.
        var largeMsgId = Guid.NewGuid();
        var largeMsg = new OutboxMessageRecord(largeMsgId, "xa-large-cancel", "evt", 1, "application/json", DateTime.UtcNow, null, null, null, null, null, "{}", "{}");
        var largeDeliveries = Enumerable.Range(0, 205)
            .Select(i => new OutboxDeliveryRecord(Guid.NewGuid(), largeMsgId, "mem", $"publish:evt/v1:{i}", null, 0, 0, null))
            .ToArray();

        await using (var conn = new SqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await conn.ExecuteAsync("SET XACT_ABORT ON;");
            await using var tx = (SqlTransaction)await conn.BeginTransactionAsync();

            await conn.ExecuteAsync(
                "INSERT INTO [orders].[OrderRecords] ([Id], [OrderNumber], [Amount]) VALUES (@Id, @OrderNumber, @Amount);",
                new { Id = Guid.NewGuid(), OrderNumber = "BIZ-XA-LARGE", Amount = 200m },
                tx);

            using var cts = new CancellationTokenSource();
            await using var hookConn = new PassThroughDbConnection(conn, ownsInner: false, beforeNonQuery: () => cts.Cancel());
            await using var hookTx = hookConn.WrapExistingTransaction(tx);

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                provider.EnqueueSingleAsync(
                    hookConn,
                    hookTx,
                    "messaging",
                    largeMsg,
                    largeDeliveries,
                    TimeSpan.FromSeconds(10),
                    cts.Token));

            Assert.Equal(1, await conn.ExecuteScalarAsync<int>("SELECT XACT_STATE();", transaction: tx));
            Assert.Equal(16384, await conn.ExecuteScalarAsync<int>("SELECT @@OPTIONS & 16384;", transaction: tx));
            await tx.CommitAsync();
        }

        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [orders].[OrderRecords] WHERE OrderNumber = N'BIZ-XA-LARGE';"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages] WHERE MessageId = N'xa-large-cancel';"));

        // Case C: <=200 deliveries single enqueue (EnqueueSingleAsync <=200 deliveries) with SET XACT_ABORT ON + pre-send cancel.
        await using (var conn = new SqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await conn.ExecuteAsync("SET XACT_ABORT ON;");
            await using var tx = (SqlTransaction)await conn.BeginTransactionAsync();

            await conn.ExecuteAsync(
                "INSERT INTO [orders].[OrderRecords] ([Id], [OrderNumber], [Amount]) VALUES (@Id, @OrderNumber, @Amount);",
                new { Id = Guid.NewGuid(), OrderNumber = "BIZ-XA-SINGLE", Amount = 300m },
                tx);

            using var cts = new CancellationTokenSource();
            await using var hookConn = new PassThroughDbConnection(conn, ownsInner: false, beforeNonQuery: () => cts.Cancel());
            await using var hookTx = hookConn.WrapExistingTransaction(tx);

            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                publisher.EnqueueAsync(
                    hookConn,
                    hookTx,
                    new DapperSqlOrderCreated(Guid.NewGuid(), "XA-SINGLE", 300m),
                    new DapperOutboxPublishOptions { MessageId = "xa-single-cancel" },
                    cts.Token));

            Assert.Equal(1, await conn.ExecuteScalarAsync<int>("SELECT XACT_STATE();", transaction: tx));
            Assert.Equal(16384, await conn.ExecuteScalarAsync<int>("SELECT @@OPTIONS & 16384;", transaction: tx));
            await tx.CommitAsync();
        }

        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [orders].[OrderRecords] WHERE OrderNumber = N'BIZ-XA-SINGLE';"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages] WHERE MessageId = N'xa-single-cancel';"));

        // Case D: Multi-row batch enqueue with SET XACT_ABORT ON + late OCE right after Chunk 0 (OutboxMessages) executes -> must roll back chunk-0 messages without leaving orphans.
        var deliveriesBeforeCaseD = await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxDeliveries];");
        var chunk0Batch = Enumerable.Range(0, 3)
            .Select(i => new DapperSqlOrderCreated(Guid.NewGuid(), $"XA-C0-{i:D2}", 40m + i))
            .ToArray();

        await using (var conn = new SqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await conn.ExecuteAsync("SET XACT_ABORT ON;");
            await using var tx = (SqlTransaction)await conn.BeginTransactionAsync();

            await conn.ExecuteAsync(
                "INSERT INTO [orders].[OrderRecords] ([Id], [OrderNumber], [Amount]) VALUES (@Id, @OrderNumber, @Amount);",
                new { Id = Guid.NewGuid(), OrderNumber = "BIZ-XA-BATCH-C0", Amount = 400m },
                tx);

            await using var hookConn = new PassThroughDbConnection(
                conn,
                ownsInner: false,
                afterNonQuery: sql =>
                {
                    if (sql.Contains("[OutboxMessages]", StringComparison.Ordinal))
                    {
                        throw new OperationCanceledException("Simulated late OCE right after SQL chunk-0 OutboxMessages execution.");
                    }
                });
            await using var hookTx = hookConn.WrapExistingTransaction(tx);

            await Assert.ThrowsAsync<OperationCanceledException>(() =>
                batchPublisher.EnqueueBatchAsync(
                    hookConn,
                    hookTx,
                    chunk0Batch,
                    e => new DapperOutboxPublishOptions { MessageId = e.OrderNumber }));

            Assert.Equal(1, await conn.ExecuteScalarAsync<int>("SELECT XACT_STATE();", transaction: tx));
            Assert.Equal(16384, await conn.ExecuteScalarAsync<int>("SELECT @@OPTIONS & 16384;", transaction: tx));
            await tx.CommitAsync();
        }

        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [orders].[OrderRecords] WHERE OrderNumber = N'BIZ-XA-BATCH-C0';"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages] WHERE MessageId LIKE N'XA-C0-%';"));
        Assert.Equal(deliveriesBeforeCaseD, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxDeliveries];"));

        // Case E: >200 deliveries single enqueue with SET XACT_ABORT ON + late OCE right after Chunk 0 (OutboxMessages) executes -> must roll back chunk-0 message without leaving orphans.
        var chunk0LargeMsgId = Guid.NewGuid();
        var chunk0LargeMsg = new OutboxMessageRecord(chunk0LargeMsgId, "xa-large-c0", "evt", 1, "application/json", DateTime.UtcNow, null, null, null, null, null, "{}", "{}");
        var chunk0LargeDels = Enumerable.Range(0, 205)
            .Select(i => new OutboxDeliveryRecord(Guid.NewGuid(), chunk0LargeMsgId, "mem", $"publish:evt/v1:{i}", null, 0, 0, null))
            .ToArray();

        await using (var conn = new SqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await conn.ExecuteAsync("SET XACT_ABORT ON;");
            await using var tx = (SqlTransaction)await conn.BeginTransactionAsync();

            await conn.ExecuteAsync(
                "INSERT INTO [orders].[OrderRecords] ([Id], [OrderNumber], [Amount]) VALUES (@Id, @OrderNumber, @Amount);",
                new { Id = Guid.NewGuid(), OrderNumber = "BIZ-XA-LARGE-C0", Amount = 500m },
                tx);

            await using var hookConn = new PassThroughDbConnection(
                conn,
                ownsInner: false,
                afterNonQuery: sql =>
                {
                    if (sql.Contains("[OutboxMessages]", StringComparison.Ordinal))
                    {
                        throw new OperationCanceledException("Simulated late OCE right after SQL chunk-0 OutboxMessages execution (>200 deliveries).");
                    }
                });
            await using var hookTx = hookConn.WrapExistingTransaction(tx);

            await Assert.ThrowsAsync<OperationCanceledException>(() =>
                provider.EnqueueSingleAsync(
                    hookConn,
                    hookTx,
                    "messaging",
                    chunk0LargeMsg,
                    chunk0LargeDels,
                    TimeSpan.FromSeconds(10),
                    CancellationToken.None));

            Assert.Equal(1, await conn.ExecuteScalarAsync<int>("SELECT XACT_STATE();", transaction: tx));
            Assert.Equal(16384, await conn.ExecuteScalarAsync<int>("SELECT @@OPTIONS & 16384;", transaction: tx));
            await tx.CommitAsync();
        }

        Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [orders].[OrderRecords] WHERE OrderNumber = N'BIZ-XA-LARGE-C0';"));
        Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages] WHERE MessageId = N'xa-large-c0';"));
        Assert.Equal(deliveriesBeforeCaseD, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxDeliveries];"));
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

    private sealed class PassThroughDbConnection(DbConnection inner, bool ownsInner = true, Action? beforeNonQuery = null, Action<string>? afterNonQuery = null) : DbConnection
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
            new PassThroughDbCommand(this, inner.CreateCommand(), beforeNonQuery, afterNonQuery);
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

    private sealed class PassThroughDbCommand(PassThroughDbConnection conn, DbCommand inner, Action? beforeNonQuery = null, Action<string>? afterNonQuery = null) : DbCommand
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
        public override int ExecuteNonQuery() { beforeNonQuery?.Invoke(); var res = inner.ExecuteNonQuery(); afterNonQuery?.Invoke(inner.CommandText); return res; }
        public override async Task<int> ExecuteNonQueryAsync(CancellationToken cancellationToken) { beforeNonQuery?.Invoke(); var res = await inner.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false); afterNonQuery?.Invoke(inner.CommandText); return res; }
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
