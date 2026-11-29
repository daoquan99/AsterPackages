using System.Collections.Concurrent;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.InMemory;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Aster.Messaging.Persistence.SqlServer.IntegrationTests;

[Collection(SqlServerTestGroup.Name)]
public sealed class InboxMiddlewareTests(SqlServerContainerFixture fixture)
{
    [Fact]
    public async Task Inbox_ConsumerFaultsBeforeCommit_RollsBackInboxAndBusiness()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        var faulted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        InMemoryTransport? transportRef = null;

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<InventoryDbContext>(o => o.UseSqlServer(db.ConnectionString));
                services.AddSingleton(faulted);
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem", t => transportRef = t);
                    m.AddConsumer<FaultingInventoryConsumer>();
                    m.ConfigureEndpoint<FaultingInventoryConsumer>(e => e.Name = "inventory-fault");
                });
                services.AddAsterSqlServerOutboxStore(db.ConnectionString);
                services.AddAsterInbox<InventoryDbContext>(o => o.Consumers.Add(typeof(FaultingInventoryConsumer)));
            })
            .Build();

        await host.StartAsync();
        try
        {
            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
            await publisher.Publish(new OrderCreatedEvent(Guid.NewGuid(), "ORD-FAULT-1", 10m));

            await faulted.Task.WaitAsync(TimeSpan.FromSeconds(10));

            // Wait until InMemory dead-letter reflects the consumer fault.
            await WaitUntilAsync(() => transportRef!.GetDeadLetters("inventory-fault").Count == 1);

            Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [inventory].[StockReservations];"));
            Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages];"));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Inbox_CrashBeforeCommit_RedeliveredAndAppliedOnce()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        var crashOnce = 0;
        var applied = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var consumerRuns = 0;
        var hooks = new InboxTestHooks
        {
            BeforeCommit = () =>
            {
                if (Interlocked.Increment(ref crashOnce) == 1)
                {
                    throw new SimulatedCrashException("Simulated crash before inbox commit");
                }

                return Task.CompletedTask;
            },
        };

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<InventoryDbContext>(o => o.UseSqlServer(db.ConnectionString));
                services.AddSingleton(hooks);
                services.AddSingleton(new InventoryConsumerState(applied, () => Interlocked.Increment(ref consumerRuns)));
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddConsumer<RecordingInventoryConsumer>();
                    m.ConfigureEndpoint<RecordingInventoryConsumer>(e => e.Name = "inventory-crash-before");
                });
                services.AddAsterSqlServerOutboxStore(db.ConnectionString);
                services.AddAsterInbox<InventoryDbContext>(o => o.Consumers.Add(typeof(RecordingInventoryConsumer)));
            })
            .Build();

        await host.StartAsync();
        try
        {
            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
            await publisher.Publish(new OrderCreatedEvent(Guid.NewGuid(), "ORD-CRASH-BEFORE", 25m));

            // Wait for redelivery to succeed (second attempt commits).
            await WaitUntilAsync(async () =>
                await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [inventory].[StockReservations];") == 1
                && await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages];") == 1);

            Assert.Equal(2, Volatile.Read(ref consumerRuns));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [inventory].[StockReservations];"));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages];"));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Inbox_CrashAfterCommitBeforeAck_DuplicateSuppressed()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        var crashOnce = 0;
        var consumerRuns = 0;
        var firstCommitted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var redeliveryFinished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var outerRuns = 0;

        var hooks = new InboxTestHooks
        {
            AfterCommit = () =>
            {
                firstCommitted.TrySetResult();
                if (Interlocked.Increment(ref crashOnce) == 1)
                {
                    throw new SimulatedCrashException("Simulated crash after commit before ACK");
                }

                return Task.CompletedTask;
            },
        };

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<InventoryDbContext>(o => o.UseSqlServer(db.ConnectionString));
                services.AddSingleton(hooks);
                services.AddSingleton(new OuterCompletionSignal(() =>
                {
                    // Attempt 1 throws SimulatedCrashException before OuterObservationMiddleware completes,
                    // so the first completion of OuterObservationMiddleware is the redelivered duplicate.
                    if (Interlocked.Increment(ref outerRuns) >= 1)
                    {
                        redeliveryFinished.TrySetResult();
                    }
                }));
                services.AddSingleton(new InventoryConsumerState(new TaskCompletionSource(), () => Interlocked.Increment(ref consumerRuns)));
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddConsumer<RecordingInventoryConsumer>();
                    m.ConfigureEndpoint<RecordingInventoryConsumer>(e => e.Name = "inventory-crash-after");
                    m.UseConsumeMiddleware<OuterObservationMiddleware>();
                });
                services.AddAsterSqlServerOutboxStore(db.ConnectionString);
                services.AddAsterInbox<InventoryDbContext>(o => o.Consumers.Add(typeof(RecordingInventoryConsumer)));
            })
            .Build();

        await host.StartAsync();
        try
        {
            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
            await publisher.Publish(new OrderCreatedEvent(Guid.NewGuid(), "ORD-CRASH-AFTER", 30m));

            await firstCommitted.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await redeliveryFinished.Task.WaitAsync(TimeSpan.FromSeconds(10));

            // Consumer ran ONCE; redelivery was suppressed by Inbox and ACKed.
            Assert.Equal(1, Volatile.Read(ref consumerRuns));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [inventory].[StockReservations];"));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages];"));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Inbox_DuplicateAfterCommit_AckedBusinessEffectOnce()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        var consumerRuns = 0;
        var outerRuns = 0;
        var secondDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        InMemoryTransport? transportRef = null;

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<InventoryDbContext>(o => o.UseSqlServer(db.ConnectionString));
                services.AddSingleton(new OuterCompletionSignal(() =>
                {
                    if (Interlocked.Increment(ref outerRuns) == 2)
                    {
                        secondDone.TrySetResult();
                    }
                }));
                services.AddSingleton(new InventoryConsumerState(new TaskCompletionSource(), () => Interlocked.Increment(ref consumerRuns)));
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem", t => transportRef = t);
                    m.AddConsumer<RecordingInventoryConsumer>();
                    m.ConfigureEndpoint<RecordingInventoryConsumer>(e => e.Name = "inventory-dup");
                    m.UseConsumeMiddleware<OuterObservationMiddleware>();
                });
                services.AddAsterSqlServerOutboxStore(db.ConnectionString);
                services.AddAsterInbox<InventoryDbContext>(o => o.Consumers.Add(typeof(RecordingInventoryConsumer)));
            })
            .Build();

        await host.StartAsync();
        try
        {
            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
            const string sharedMessageId = "dup-msg-001";
            var msg = new OrderCreatedEvent(Guid.NewGuid(), "ORD-DUP-1", 40m);

            await publisher.Publish(msg, new PublishOptions { MessageId = sharedMessageId });
            await WaitUntilAsync(() => Volatile.Read(ref outerRuns) == 1);

            // Publish exact duplicate MessageId again.
            await publisher.Publish(msg, new PublishOptions { MessageId = sharedMessageId });
            await secondDone.Task.WaitAsync(TimeSpan.FromSeconds(10));

            Assert.Equal(1, Volatile.Read(ref consumerRuns));
            Assert.Empty(transportRef!.GetDeadLetters("inventory-dup"));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [inventory].[StockReservations];"));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages];"));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Inbox_ConcurrentDuplicates_SecondBlocksThenSuppressed()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        var firstEnteredConsumer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirstConsumer = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondEnteredOuter = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var bothCompleted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var outerEntries = 0;
        var outerCompletions = 0;
        var consumerRuns = 0;

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<InventoryDbContext>(o => o.UseSqlServer(db.ConnectionString));
                services.AddSingleton(new GatedConsumerState(firstEnteredConsumer, releaseFirstConsumer, () => Interlocked.Increment(ref consumerRuns)));
                services.AddSingleton(new OuterEntryAndExitSignal(
                    () =>
                    {
                        if (Interlocked.Increment(ref outerEntries) == 2)
                        {
                            secondEnteredOuter.TrySetResult();
                        }
                    },
                    () =>
                    {
                        if (Interlocked.Increment(ref outerCompletions) == 2)
                        {
                            bothCompleted.TrySetResult();
                        }
                    }));
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddConsumer<GatedInventoryConsumer>();
                    m.ConfigureEndpoint<GatedInventoryConsumer>(e =>
                    {
                        e.Name = "inventory-concurrent";
                        e.ConcurrentMessageLimit = 2;
                    });
                    m.UseConsumeMiddleware<OuterEntryExitMiddleware>();
                });
                services.AddAsterSqlServerOutboxStore(db.ConnectionString);
                services.AddAsterInbox<InventoryDbContext>(o => o.Consumers.Add(typeof(GatedInventoryConsumer)));
            })
            .Build();

        await host.StartAsync();
        try
        {
            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
            const string sharedMessageId = "concurrent-dup-msg-001";
            var msg = new OrderCreatedEvent(Guid.NewGuid(), "ORD-CONC-1", 75m);

            await publisher.Publish(msg, new PublishOptions { MessageId = sharedMessageId });
            await firstEnteredConsumer.Task.WaitAsync(TimeSpan.FromSeconds(10));

            // Now publish duplicate while first transaction is still open and holding PK_InboxMessages X lock.
            await publisher.Publish(msg, new PublishOptions { MessageId = sharedMessageId });
            await secondEnteredOuter.Task.WaitAsync(TimeSpan.FromSeconds(10));

            // Prove the second delivery's SQL session is actively blocked on a LCK_* wait for [messaging].[InboxMessages]
            // before releasing the first transaction.
            string? observedWaitType = null;
            await WaitUntilAsync(async () =>
            {
                observedWaitType = await db.QueryScalarAsync<string>("""
                    SELECT TOP 1 r.wait_type
                    FROM sys.dm_exec_requests r
                    INNER JOIN sys.dm_tran_locks l ON l.request_session_id = r.session_id
                    INNER JOIN sys.partitions p ON p.hobt_id = l.resource_associated_entity_id
                    WHERE r.database_id = DB_ID()
                      AND r.blocking_session_id > 0
                      AND r.wait_type LIKE N'LCK_%'
                      AND l.request_status = N'WAIT'
                      AND l.resource_database_id = DB_ID()
                      AND p.object_id = OBJECT_ID(N'[messaging].[InboxMessages]');
                    """);
                return !string.IsNullOrEmpty(observedWaitType);
            });

            Assert.NotNull(observedWaitType);
            Assert.StartsWith("LCK_", observedWaitType, StringComparison.OrdinalIgnoreCase);

            // Second delivery must NOT complete while first is still uncommitted (blocked on SQL PK lock).
            Assert.False(bothCompleted.Task.IsCompleted);
            Assert.Equal(1, Volatile.Read(ref consumerRuns));

            // Release first -> commits -> second unblocks with 2627 on PK_InboxMessages and suppresses duplicate!
            releaseFirstConsumer.TrySetResult();
            await bothCompleted.Task.WaitAsync(TimeSpan.FromSeconds(10));

            Assert.Equal(1, Volatile.Read(ref consumerRuns));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [inventory].[StockReservations];"));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages];"));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Inbox_ConsumerEnqueuesOutbox_AtomicWithInbox()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        var done = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<InventoryDbContext>(o => o.UseSqlServer(db.ConnectionString));
                services.AddSingleton(done);
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddConsumer<ChainingInventoryConsumer>();
                    m.ConfigureEndpoint<ChainingInventoryConsumer>(e => e.Name = "inventory-chain");
                    m.AddMessageContract<StockReservedEvent>();
                });
                services.AddAsterOutbox<InventoryDbContext>(o => o.DefaultTransport = "mem");
                services.AddAsterSqlServerOutboxStore(db.ConnectionString);
                services.AddAsterInbox<InventoryDbContext>(o => o.Consumers.Add(typeof(ChainingInventoryConsumer)));
            })
            .Build();

        await host.StartAsync();
        try
        {
            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
            await publisher.Publish(new OrderCreatedEvent(Guid.NewGuid(), "ORD-CHAIN-1", 60m));

            await done.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await WaitUntilAsync(async () =>
                await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages];") == 1);

            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [inventory].[StockReservations];"));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages];"));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages];"));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxDeliveries];"));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Inbox_SameMessageDifferentConsumers_BothProcessed()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        var consumerARan = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var consumerBRan = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<InventoryDbContext>(o => o.UseSqlServer(db.ConnectionString));
                services.AddSingleton(new MultiConsumerSignals(consumerARan, consumerBRan));
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddConsumer<EndpointAConsumer>();
                    m.ConfigureEndpoint<EndpointAConsumer>(e => e.Name = "endpoint-alpha");
                    m.AddConsumer<EndpointBConsumer>();
                    m.ConfigureEndpoint<EndpointBConsumer>(e => e.Name = "endpoint-beta");
                });
                services.AddAsterSqlServerOutboxStore(db.ConnectionString);
                services.AddAsterInbox<InventoryDbContext>(o =>
                {
                    o.Consumers.Add(typeof(EndpointAConsumer));
                    o.Consumers.Add(typeof(EndpointBConsumer));
                });
            })
            .Build();

        await host.StartAsync();
        try
        {
            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
            await publisher.Publish(new OrderCreatedEvent(Guid.NewGuid(), "ORD-TWO-EP", 12m), new PublishOptions { MessageId = "shared-two-ep-id" });

            await Task.WhenAll(
                consumerARan.Task.WaitAsync(TimeSpan.FromSeconds(10)),
                consumerBRan.Task.WaitAsync(TimeSpan.FromSeconds(10)));

            await WaitUntilAsync(async () =>
                await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages];") == 2);

            Assert.Equal(2, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages];"));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Inbox_WithRetryOnFailureStrategy_TransientCommitFailure_NoDoubleEffect()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        var attempts = 0;
        var consumerRuns = 0;
        var outerDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        // Simulates a retrying ExecutionStrategy where attempt 1 commits and then experiences a transient
        // network drop while reading commit ack, forcing attempt 2 to run. On attempt 2, ChangeTracker.Clear()
        // clears stale tracked entities and PK_InboxMessages catches the duplicate -> NO double business effect!
        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<InventoryDbContext>(o => o.UseSqlServer(db.ConnectionString, sql =>
                    sql.ExecutionStrategy(deps => new SimulatedPostCommitRetryStrategy(deps, () => Interlocked.Increment(ref attempts)))));
                services.AddSingleton(new OuterCompletionSignal(() => outerDone.TrySetResult()));
                services.AddSingleton(new InventoryConsumerState(new TaskCompletionSource(), () => Interlocked.Increment(ref consumerRuns)));
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddConsumer<RecordingInventoryConsumer>();
                    m.ConfigureEndpoint<RecordingInventoryConsumer>(e => e.Name = "inventory-retry");
                    m.UseConsumeMiddleware<OuterObservationMiddleware>();
                });
                services.AddAsterSqlServerOutboxStore(db.ConnectionString);
                services.AddAsterInbox<InventoryDbContext>(o => o.Consumers.Add(typeof(RecordingInventoryConsumer)));
            })
            .Build();

        await host.StartAsync();
        try
        {
            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
            await publisher.Publish(new OrderCreatedEvent(Guid.NewGuid(), "ORD-RETRY-1", 88m));

            await outerDone.Task.WaitAsync(TimeSpan.FromSeconds(10));

            Assert.Equal(2, Volatile.Read(ref attempts));
            Assert.Equal(1, Volatile.Read(ref consumerRuns));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [inventory].[StockReservations];"));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages];"));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Inbox_BusinessUniqueViolation_IsNotTreatedAsDuplicate()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        // Pre-insert a business row with OrderNumber = "ORD-DUP-BIZ" so consumer hits UQ_StockReservations_OrderNumber (2627/2601).
        await db.ExecuteSqlAsync(
            $"INSERT INTO [inventory].[StockReservations] (Id, OrderNumber, Quantity) VALUES ('{Guid.NewGuid()}', N'ORD-DUP-BIZ', 1);");

        InMemoryTransport? transportRef = null;
        var consumerRuns = 0;

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<InventoryDbContext>(o => o.UseSqlServer(db.ConnectionString));
                services.AddSingleton(new InventoryConsumerState(new TaskCompletionSource(), () => Interlocked.Increment(ref consumerRuns)));
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem", t => transportRef = t);
                    m.AddConsumer<RecordingInventoryConsumer>();
                    m.ConfigureEndpoint<RecordingInventoryConsumer>(e => e.Name = "inventory-biz-uq");
                });
                services.AddAsterSqlServerOutboxStore(db.ConnectionString);
                services.AddAsterInbox<InventoryDbContext>(o => o.Consumers.Add(typeof(RecordingInventoryConsumer)));
            })
            .Build();

        await host.StartAsync();
        try
        {
            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
            await publisher.Publish(new OrderCreatedEvent(Guid.NewGuid(), "ORD-DUP-BIZ", 50m), new PublishOptions { MessageId = "biz-uq-msg-1" });

            // Must dead-letter (NOT suppress as duplicate!) and roll back InboxMessages.
            await WaitUntilAsync(() => transportRef!.GetDeadLetters("inventory-biz-uq").Count == 1);

            Assert.Equal(1, Volatile.Read(ref consumerRuns));
            Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages];"));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Inbox_ConsumerNotMapped_FailsAtStart()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<UnmappedDbContext>(o => o.UseSqlServer(db.ConnectionString));
                services.AddSingleton(new InventoryConsumerState(new TaskCompletionSource(), () => { }));
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddConsumer<RecordingInventoryConsumer>();
                });
                services.AddAsterSqlServerOutboxStore(db.ConnectionString);
                services.AddAsterInbox<UnmappedDbContext>(o => o.Consumers.Add(typeof(RecordingInventoryConsumer)));
            })
            .Build();

        await Assert.ThrowsAsync<MessagingConfigurationException>(() => host.StartAsync());
    }

    [Fact]
    public async Task Inbox_ConsumerNameTooLong_FailsAtStart()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        var tooLongEndpoint = new string('a', 201); // Valid EndpointAddress (<= 256) but > 200 ConsumerName column.

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<InventoryDbContext>(o => o.UseSqlServer(db.ConnectionString));
                services.AddSingleton(new InventoryConsumerState(new TaskCompletionSource(), () => { }));
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddConsumer<RecordingInventoryConsumer>();
                    m.ConfigureEndpoint<RecordingInventoryConsumer>(e => e.Name = tooLongEndpoint);
                });
                services.AddAsterSqlServerOutboxStore(db.ConnectionString);
                services.AddAsterInbox<InventoryDbContext>(o => o.Consumers.Add(typeof(RecordingInventoryConsumer)));
            })
            .Build();

        await Assert.ThrowsAsync<MessagingConfigurationException>(() => host.StartAsync());
    }

    [Fact]
    public async Task Inbox_DuplicateConsumerAcrossTwoRegistrations_FailsAtStart()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<InventoryDbContext>(o => o.UseSqlServer(db.ConnectionString));
                services.AddDbContext<OrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
                services.AddSingleton(new InventoryConsumerState(new TaskCompletionSource(), () => { }));
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddConsumer<RecordingInventoryConsumer>();
                });
                services.AddAsterSqlServerOutboxStore(db.ConnectionString);
                services.AddAsterInbox<InventoryDbContext>(o => o.Consumers.Add(typeof(RecordingInventoryConsumer)));
                services.AddAsterInbox<OrdersDbContext>(o => o.Consumers.Add(typeof(RecordingInventoryConsumer)));
            })
            .Build();

        await Assert.ThrowsAsync<MessagingConfigurationException>(() => host.StartAsync());
    }

    private static async Task WaitUntilAsync(Func<bool> predicate, TimeSpan? timeout = null)
    {
        var deadline = DateTime.UtcNow + (timeout ?? TimeSpan.FromSeconds(10));
        while (!predicate())
        {
            if (DateTime.UtcNow >= deadline)
            {
                throw new TimeoutException("Condition was not satisfied before timeout.");
            }

            await Task.Delay(25);
        }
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

    private sealed record InventoryConsumerState(TaskCompletionSource Applied, Action OnRun);

    private sealed record OuterCompletionSignal(Action OnCompleted);

    private sealed record OuterEntryAndExitSignal(Action OnEntry, Action OnExit);

    private sealed record GatedConsumerState(TaskCompletionSource Entered, TaskCompletionSource Release, Action OnRun);

    private sealed record MultiConsumerSignals(TaskCompletionSource A, TaskCompletionSource B);

    private sealed class OuterObservationMiddleware(OuterCompletionSignal signal) : IConsumeMiddleware
    {
        public async Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
        {
            await next();
            signal.OnCompleted();
        }
    }

    private sealed class OuterEntryExitMiddleware(OuterEntryAndExitSignal signal) : IConsumeMiddleware
    {
        public async Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
        {
            signal.OnEntry();
            await next();
            signal.OnExit();
        }
    }

    private sealed class FaultingInventoryConsumer(InventoryDbContext db, TaskCompletionSource faulted) : IConsumer<OrderCreatedEvent>
    {
        public async Task Consume(ConsumeContext<OrderCreatedEvent> context)
        {
            db.Reservations.Add(new StockReservation { Id = Guid.NewGuid(), OrderNumber = context.Message.OrderNumber, Quantity = 1 });
            await db.SaveChangesAsync(context.CancellationToken);
            faulted.TrySetResult();
            throw new InvalidOperationException("Consumer business failure before commit");
        }
    }

    private sealed class RecordingInventoryConsumer(InventoryDbContext db, InventoryConsumerState state) : IConsumer<OrderCreatedEvent>
    {
        public Task Consume(ConsumeContext<OrderCreatedEvent> context)
        {
            state.OnRun();
            db.Reservations.Add(new StockReservation { Id = Guid.NewGuid(), OrderNumber = context.Message.OrderNumber, Quantity = 1 });
            state.Applied.TrySetResult();
            return Task.CompletedTask;
        }
    }

    private sealed class GatedInventoryConsumer(InventoryDbContext db, GatedConsumerState state) : IConsumer<OrderCreatedEvent>
    {
        public async Task Consume(ConsumeContext<OrderCreatedEvent> context)
        {
            state.OnRun();
            db.Reservations.Add(new StockReservation { Id = Guid.NewGuid(), OrderNumber = context.Message.OrderNumber, Quantity = 1 });
            state.Entered.TrySetResult();
            await state.Release.Task.WaitAsync(TimeSpan.FromSeconds(10));
        }
    }

    private sealed class ChainingInventoryConsumer(
        InventoryDbContext db,
        IOutboxPublisher<InventoryDbContext> outbox,
        TaskCompletionSource done) : IConsumer<OrderCreatedEvent>
    {
        public async Task Consume(ConsumeContext<OrderCreatedEvent> context)
        {
            db.Reservations.Add(new StockReservation { Id = Guid.NewGuid(), OrderNumber = context.Message.OrderNumber, Quantity = 2 });
            await outbox.EnqueueAsync(new StockReservedEvent(context.Message.OrderId, context.Message.OrderNumber), cancellationToken: context.CancellationToken);
            done.TrySetResult();
        }
    }

    private sealed class EndpointAConsumer(MultiConsumerSignals signals) : IConsumer<OrderCreatedEvent>
    {
        public Task Consume(ConsumeContext<OrderCreatedEvent> context)
        {
            signals.A.TrySetResult();
            return Task.CompletedTask;
        }
    }

    private sealed class EndpointBConsumer(MultiConsumerSignals signals) : IConsumer<OrderCreatedEvent>
    {
        public Task Consume(ConsumeContext<OrderCreatedEvent> context)
        {
            signals.B.TrySetResult();
            return Task.CompletedTask;
        }
    }

    /// <summary>
    /// Custom EF Core <see cref="ExecutionStrategy"/> simulating a transient commit-ack loss on the first attempt
    /// (causing EF Core to retry the entire delegate after the first transaction actually committed).
    /// </summary>
    private sealed class SimulatedPostCommitRetryStrategy(ExecutionStrategyDependencies dependencies, Func<int> onAttempt)
        : ExecutionStrategy(dependencies, maxRetryCount: 3, maxRetryDelay: TimeSpan.FromMilliseconds(10))
    {
        private static readonly AsyncLocal<int> Depth = new();

        protected override bool ShouldRetryOn(Exception exception) => exception is SimulatedTransientCommitException;

        public override async Task<TResult> ExecuteAsync<TState, TResult>(
            TState state,
            Func<DbContext, TState, CancellationToken, Task<TResult>> operation,
            Func<DbContext, TState, CancellationToken, Task<ExecutionResult<TResult>>>? verifySucceeded,
            CancellationToken cancellationToken = default)
        {
            // Only intercept top-level ExecutionStrategy invocations (InboxConsumeMiddleware),
            // letting nested BeginTransaction/SaveChanges calls pass through cleanly.
            if (Depth.Value > 0)
            {
                return await operation(Dependencies.CurrentContext.Context, state, cancellationToken);
            }

            return await base.ExecuteAsync(
                state,
                async (ctx, s, ct) =>
                {
                    Depth.Value++;
                    try
                    {
                        var attempt = onAttempt();
                        var result = await operation(ctx, s, ct);
                        if (attempt == 1)
                        {
                            throw new SimulatedTransientCommitException();
                        }

                        return result;
                    }
                    finally
                    {
                        Depth.Value--;
                    }
                },
                verifySucceeded,
                cancellationToken);
        }

        private sealed class SimulatedTransientCommitException : Exception;
    }
}
