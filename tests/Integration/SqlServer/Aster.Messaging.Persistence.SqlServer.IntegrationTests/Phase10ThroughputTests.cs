using System.Collections.Concurrent;
using System.Data;
using System.Data.Common;
using System.Diagnostics;
using System.Text;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Options;

namespace Aster.Messaging.Persistence.SqlServer.IntegrationTests;

[Collection(SqlServerTestGroup.Name)]
public sealed class Phase10ThroughputTests(SqlServerContainerFixture fixture)
{
    private const string Sentinel = "ASTER-SECRET-SENTINEL";

    [Fact]
    public async Task MarkPublishedBatch_MixedValidAndStale_ReturnsOnlyLost()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        var idValid1 = await InsertDeliveryAsync(db.ConnectionString, "mem", "mb-1");
        var idStaleToken = await InsertDeliveryAsync(db.ConnectionString, "mem", "mb-2");
        var idNotLeased = await InsertDeliveryAsync(db.ConnectionString, "mem", "mb-3");
        var idMissing = Guid.NewGuid();

        var store = new SqlServerOutboxStore(db.ConnectionString, "messaging");
        var claimed = await store.Claim(10, TimeSpan.FromSeconds(30), ["mem"]);
        var map = claimed.ToDictionary(c => c.DeliveryId);

        // Release idNotLeased so its Status returns to 0 (Pending, not Leased).
        Assert.True(await store.ReleaseLease(idNotLeased, map[idNotLeased].LeaseToken));

        var deliveries = new[]
        {
            new OutboxLeaseRef(idValid1, map[idValid1].LeaseToken),
            new OutboxLeaseRef(idStaleToken, Guid.NewGuid()), // wrong token -> lost
            new OutboxLeaseRef(idNotLeased, map[idNotLeased].LeaseToken), // Status != 1 -> lost
            new OutboxLeaseRef(idMissing, Guid.NewGuid()), // nonexistent -> lost
        };

        var batchStore = Assert.IsAssignableFrom<IOutboxBatchStore>(store);
        var lost = await batchStore.MarkPublishedBatch(deliveries);

        Assert.Equal(3, lost.Count);
        Assert.DoesNotContain(idValid1, lost);
        Assert.Contains(idStaleToken, lost);
        Assert.Contains(idNotLeased, lost);
        Assert.Contains(idMissing, lost);

        // Bounds checks per §1.4
        Assert.Empty(await batchStore.MarkPublishedBatch(Array.Empty<OutboxLeaseRef>()));
        await Assert.ThrowsAsync<ArgumentNullException>(() => batchStore.MarkPublishedBatch(null!));
        var over5000 = Enumerable.Range(0, 5001).Select(_ => new OutboxLeaseRef(Guid.NewGuid(), Guid.NewGuid())).ToArray();
        await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => batchStore.MarkPublishedBatch(over5000));
    }

    [Fact]
    public async Task MarkPublishedBatch_SameEffectsAsSingle()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        var idSingle = await InsertDeliveryAsync(db.ConnectionString, "mem", "eff-single", lastError: "previous-error");
        var idBatch = await InsertDeliveryAsync(db.ConnectionString, "mem", "eff-batch", lastError: "previous-error");

        var store = new SqlServerOutboxStore(db.ConnectionString, "messaging");
        var claimed = await store.Claim(10, TimeSpan.FromSeconds(30), ["mem"]);
        var map = claimed.ToDictionary(c => c.DeliveryId);

        Assert.True(await store.MarkPublished(idSingle, map[idSingle].LeaseToken));
        var batchStore = Assert.IsAssignableFrom<IOutboxBatchStore>(store);
        Assert.Empty(await batchStore.MarkPublishedBatch([new OutboxLeaseRef(idBatch, map[idBatch].LeaseToken)]));

        var singleState = await ReadColumnsAsync(db.ConnectionString, idSingle);
        var batchState = await ReadColumnsAsync(db.ConnectionString, idBatch);

        Assert.Equal((byte)OutboxDeliveryStatus.Published, singleState.Status);
        Assert.Equal((byte)OutboxDeliveryStatus.Published, batchState.Status);
        Assert.NotNull(singleState.PublishedAtUtc);
        Assert.NotNull(batchState.PublishedAtUtc);
        Assert.Null(singleState.LeaseToken);
        Assert.Null(batchState.LeaseToken);
        Assert.Null(singleState.LeaseUntilUtc);
        Assert.Null(batchState.LeaseUntilUtc);
        Assert.Null(singleState.LastError);
        Assert.Null(batchState.LastError);
    }

    [Fact]
    public async Task MarkPublishedBatch_PaddingRowsNeverMatch()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        var store = new SqlServerOutboxStore(db.ConnectionString, "messaging");
        var batchStore = Assert.IsAssignableFrom<IOutboxBatchStore>(store);

        // Seed a row whose LeaseToken is Guid.Empty (edge case if DB row was manually forged with zero GUID) and a row whose Id is Guid.Empty.
        await db.ExecuteSqlAsync("""
            INSERT INTO [messaging].[OutboxMessages]
                (Id, MessageId, MessageType, SchemaVersion, ContentType, Payload, Headers, CreatedAtUtc)
            VALUES
                ('11111111-1111-1111-1111-111111111111', N'pad-1', N'orders.order-created', 1, N'application/json', N'{}', N'{}', SYSUTCDATETIME()),
                ('00000000-0000-0000-0000-000000000000', N'pad-0', N'orders.order-created', 1, N'application/json', N'{}', N'{}', SYSUTCDATETIME());

            INSERT INTO [messaging].[OutboxDeliveries]
                (Id, OutboxMessageId, TransportName, Destination, Status, AttemptCount, LeaseToken, LeaseUntilUtc, NextAttemptAtUtc)
            VALUES
                ('00000000-0000-0000-0000-000000000000', '00000000-0000-0000-0000-000000000000', N'mem', N'publish:orders.order-created/v1', 1, 1, '00000000-0000-0000-0000-000000000000', DATEADD(second, 60, SYSUTCDATETIME()), DATEADD(second, 60, SYSUTCDATETIME()));
            """);

        // Send 3 valid leased items (bucket 8 -> 5 padding rows (Guid.Empty, Guid.Empty)) plus chunk boundary 505 items (> 500 chunk).
        var ids = new List<Guid>(505);
        for (var i = 0; i < 505; i++)
        {
            ids.Add(await InsertDeliveryAsync(db.ConnectionString, "mem", $"chunk-{i}"));
        }

        var claimed = new List<ClaimedOutboxDelivery>();
        while (claimed.Count < 505)
        {
            var page = await store.Claim(200, TimeSpan.FromSeconds(60), ["mem"]);
            if (page.Count == 0)
            {
                break;
            }

            claimed.AddRange(page);
        }

        Assert.Equal(505, claimed.Count);

        // First call with 3 items (pads to bucket 8 with (Guid.Empty, Guid.Empty))
        var lost3 = await batchStore.MarkPublishedBatch(claimed.Take(3).Select(c => new OutboxLeaseRef(c.DeliveryId, c.LeaseToken)).ToArray());
        Assert.Empty(lost3);

        // Assert forged zero-GUID row was NOT touched by padding rows!
        var emptyRowStatus = await db.QueryScalarAsync<byte>("SELECT Status FROM [messaging].[OutboxDeliveries] WHERE Id = '00000000-0000-0000-0000-000000000000';");
        Assert.Equal((byte)OutboxDeliveryStatus.Leased, emptyRowStatus);

        // Second call with 502 items (spans two SQL chunks: 500 + 2 -> buckets 500 and 8).
        var lost502 = await batchStore.MarkPublishedBatch(claimed.Skip(3).Select(c => new OutboxLeaseRef(c.DeliveryId, c.LeaseToken)).ToArray());
        Assert.Empty(lost502);

        var publishedCount = await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] WHERE Status = 2;");
        Assert.Equal(505, publishedCount);
    }

    [Fact]
    public async Task Dispatcher_ConcurrencyN_EndToEnd_AllPublishedOnce_NoLoss()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        const int totalMessages = 60;
        var deliveredIds = new ConcurrentBag<string>();
        var publishedPerKey = new ConcurrentDictionary<string, ConcurrentQueue<string>>(StringComparer.Ordinal);
        var allConsumed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var services = new ServiceCollection();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddConsumer<OrderRecordingConsumer>();
            m.ConfigureEndpoint<OrderRecordingConsumer>(e =>
            {
                e.Name = "p10-orders";
                e.ConcurrentMessageLimit = 1;
            });
        });
        services.AddAsterSqlServerOutboxStore(db.ConnectionString);
        services.AddAsterOutboxDispatcher(o =>
        {
            o.BatchSize = 25;
            o.MaxPublishConcurrency = 8;
            o.PollInterval = TimeSpan.FromMilliseconds(20);
        });
        services.AddSingleton(new OrderConsumerTracker(totalMessages, deliveredIds, publishedPerKey, allConsumed));

        await using var provider = services.BuildServiceProvider();
        var runtime = provider.GetRequiredService<MessagingRuntime>();
        var hosted = provider.GetServices<IHostedService>().ToArray();

        // Seed 60 outbox rows (mix of 4 partition keys + null keys).
        var keys = new[] { "pk-0", "pk-1", "pk-2", null };
        for (var i = 0; i < totalMessages; i++)
        {
            await InsertDeliveryAsync(
                db.ConnectionString,
                "mem",
                $"e2e-{i:D3}",
                partitionKey: keys[i % keys.Length],
                payload: $$"""{"OrderId":"{{Guid.NewGuid()}}","OrderNumber":"ORD-{{i}}","Amount":{{i}}}""");
        }

        foreach (var h in hosted)
        {
            await h.StartAsync(CancellationToken.None);
        }

        try
        {
            await allConsumed.Task.WaitAsync(TimeSpan.FromSeconds(20));

            // Wait until SQL Server marks all 60 outbox rows Published.
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(10);
            while (await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] WHERE Status = 2;") < totalMessages)
            {
                if (DateTime.UtcNow >= deadline)
                {
                    throw new TimeoutException("Timed out waiting for all outbox rows to transition to Published.");
                }

                await Task.Delay(25);
            }

            Assert.Equal(totalMessages, deliveredIds.Distinct(StringComparer.Ordinal).Count());
            Assert.Equal(totalMessages, deliveredIds.Count);
        }
        finally
        {
            foreach (var h in hosted.Reverse())
            {
                await h.StopAsync(CancellationToken.None);
            }
        }
    }

    [Fact]
    public async Task Dispatcher_CrashAfterConfirmBeforeBatchMark_DuplicateNotLoss()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        var id1 = await InsertDeliveryAsync(db.ConnectionString, "mem", "crash-bm-1", partitionKey: "k1");
        var id2 = await InsertDeliveryAsync(db.ConnectionString, "mem", "crash-bm-2", partitionKey: "k2");

        var store = new SqlServerOutboxStore(db.ConnectionString, "messaging");
        var delivered = new ConcurrentQueue<string>();
        var pub = new TrackingEnvelopePublisher((_, env, _) =>
        {
            delivered.Enqueue(env.MessageId);
            return Task.FromResult(new TransportPublishResult(true, true));
        });

        var hooks = new OutboxDispatcherTestHooks
        {
            BeforeBatchMark = _ => throw new InvalidOperationException("Simulated crash after confirm before MarkPublishedBatch"),
        };

        using var dispatcher = new OutboxDispatcher(
            store,
            pub,
            new SimpleTopology("mem"),
            new SimpleBusState(),
            Options.Create(new OutboxDispatcherOptions { MaxPublishConcurrency = 2 }),
            testHooks: hooks);

        var processed1 = await dispatcher.RunOnceAsync(CancellationToken.None);
        Assert.Equal(2, processed1);
        Assert.Equal(2, delivered.Count);
        Assert.Equal(2, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] WHERE Status = 1;"));

        // Expire leases; clear crash hook; restarted run delivers duplicate and batch-marks Status = 2.
        await db.ExpireLeaseAsync(id1);
        await db.ExpireLeaseAsync(id2);
        hooks.BeforeBatchMark = null;

        var processed2 = await dispatcher.RunOnceAsync(CancellationToken.None);
        Assert.Equal(2, processed2);
        Assert.Equal(4, delivered.Count);
        Assert.Equal(2, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] WHERE Status = 2;"));
    }

    [Fact]
    public async Task Inbox_CheckFirst_Duplicate_NoTransactionOpened()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        var txInterceptor = new EfCoreTransactionTestInterceptor();
        var consumerRuns = 0;
        var applied = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        InMemoryTransport? memTransport = null;

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<InventoryDbContext>(o =>
                    o.UseSqlServer(db.ConnectionString).AddInterceptors(txInterceptor));
                services.AddSingleton(new RunCounter(() => Interlocked.Increment(ref consumerRuns), applied));
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem", t => memTransport = t);
                    m.AddConsumer<CountingInventoryConsumer>();
                    m.ConfigureEndpoint<CountingInventoryConsumer>(e => e.Name = "inbox-cf-dup");
                });
                services.AddAsterSqlServerOutboxStore(db.ConnectionString);
                services.AddAsterInbox<InventoryDbContext>(o =>
                {
                    o.DuplicateCheck = InboxDuplicateCheck.CheckFirst;
                    o.Consumers.Add(typeof(CountingInventoryConsumer));
                });
            })
            .Build();

        await host.StartAsync();
        try
        {
            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
            const string duplicateMessageId = "cf-msg-1";

            await publisher.Publish(
                new OrderCreatedEvent(Guid.NewGuid(), "ORD-CF-1", 10m),
                new PublishOptions { MessageId = duplicateMessageId });
            await applied.Task.WaitAsync(TimeSpan.FromSeconds(10));

            Assert.True(txInterceptor.TransactionStartingCount >= 1);
            Assert.Equal(1, consumerRuns);

            // Reset interceptor and deliver exact same MessageId again -> CheckFirst suppresses WITHOUT opening a transaction.
            txInterceptor.Reset();
            await publisher.Publish(
                new OrderCreatedEvent(Guid.NewGuid(), "ORD-CF-1", 10m),
                new PublishOptions { MessageId = duplicateMessageId });

            // Wait until InMemory finishes delivering both messages to endpoints.
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(10);
            while (memTransport!.GetDeadLetters("inbox-cf-dup").Count > 0 || txInterceptor.TransactionStartingCount > 0)
            {
                if (DateTime.UtcNow >= deadline)
                {
                    break;
                }

                await Task.Yield();
            }

            // Wait briefly via deterministic double-check barrier: publish a distinct second message so we know the first was processed sequentially/in queue!
            var secondDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            await publisher.Publish(
                new OrderCreatedEvent(Guid.NewGuid(), "ORD-CF-2", 20m),
                new PublishOptions { MessageId = "cf-msg-2" });

            var waitDeadline = DateTime.UtcNow + TimeSpan.FromSeconds(10);
            while (Volatile.Read(ref consumerRuns) < 2)
            {
                if (DateTime.UtcNow >= waitDeadline)
                {
                    throw new TimeoutException("Second non-duplicate message did not complete.");
                }

                await Task.Delay(10);
            }

            // Second distinct message opened exactly 1 transaction; the duplicate opened 0!
            Assert.Equal(2, consumerRuns);
            Assert.Equal(1, txInterceptor.TransactionStartingCount);
            Assert.Equal(1, txInterceptor.TransactionStartedCount);
            Assert.Equal(2, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [inventory].[StockReservations];"));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Inbox_CheckFirst_RaceBothPass_InsertDecides()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        var bothPreChecksDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var preCheckCount = 0;
        var raceInterceptor = new CheckFirstRaceCommandInterceptor(() =>
        {
            if (Interlocked.Increment(ref preCheckCount) == 2)
            {
                bothPreChecksDone.TrySetResult();
            }

            return bothPreChecksDone.Task.WaitAsync(TimeSpan.FromSeconds(10));
        });

        var consumerRuns = 0;
        var winnerDone = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        InMemoryTransport? mem = null;

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<InventoryDbContext>(o =>
                    o.UseSqlServer(db.ConnectionString).AddInterceptors(raceInterceptor));
                services.AddSingleton(new RunCounter(() => Interlocked.Increment(ref consumerRuns), winnerDone));
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem", t => mem = t);
                    m.AddConsumer<CountingInventoryConsumer>();
                    m.ConfigureEndpoint<CountingInventoryConsumer>(e =>
                    {
                        e.Name = "inbox-cf-race";
                        e.ConcurrentMessageLimit = 2;
                    });
                });
                services.AddAsterSqlServerOutboxStore(db.ConnectionString);
                services.AddAsterInbox<InventoryDbContext>(o =>
                {
                    o.DuplicateCheck = InboxDuplicateCheck.CheckFirst;
                    o.Consumers.Add(typeof(CountingInventoryConsumer));
                });
            })
            .Build();

        await host.StartAsync();
        try
        {
            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
            const string sharedMessageId = "race-cf-msg-1";
            var ordNumber = "ORD-RACE-1";

            // Fire two concurrent deliveries of the same MessageId: both execute CheckFirst AnyAsync simultaneously before either opens a transaction.
            await Task.WhenAll(
                publisher.Publish(new OrderCreatedEvent(Guid.NewGuid(), ordNumber, 50m), new PublishOptions { MessageId = sharedMessageId }),
                publisher.Publish(new OrderCreatedEvent(Guid.NewGuid(), ordNumber, 50m), new PublishOptions { MessageId = sharedMessageId }));

            await bothPreChecksDone.Task.WaitAsync(TimeSpan.FromSeconds(10));
            await winnerDone.Task.WaitAsync(TimeSpan.FromSeconds(10));

            // Allow the losing PK-violation attempt to complete cleanly (verify zero DLQ & commit completed).
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(10);
            while (await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [inventory].[StockReservations];") != 1)
            {
                if (DateTime.UtcNow >= deadline)
                {
                    throw new TimeoutException("Expected winning transaction to commit 1 StockReservation.");
                }

                await Task.Delay(15);
            }

            // Wait for InMemoryTransport concurrent deliveries to finish without dead-lettering.
            await Task.Delay(150);
            Assert.Equal(1, Volatile.Read(ref consumerRuns));
            Assert.Empty(mem!.GetDeadLetters("inbox-cf-race"));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages];"));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task LogPrivacy_BatchPaths_NoSentinel()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        var id1 = await InsertDeliveryAsync(db.ConnectionString, "mem", "lp-1", payload: $$"""{"secret":"{{Sentinel}}"}""", headersJson: $$"""{"h":"{{Sentinel}}"}""");
        var id2 = await InsertDeliveryAsync(db.ConnectionString, "mem", "lp-2", payload: $$"""{"secret":"{{Sentinel}}"}""");

        var loggerProvider = new CapturingLoggerProvider();
        using var loggerFactory = LoggerFactory.Create(b =>
        {
            b.AddProvider(loggerProvider);
            b.SetMinimumLevel(LogLevel.Trace);
        });

        var innerStore = new SqlServerOutboxStore(db.ConnectionString, "messaging");
        var wrappingStore = new FaultingBatchMarkStore(innerStore, () => throw new InvalidOperationException($"failure: {Sentinel}"));
        var pub = new TrackingEnvelopePublisher((_, _, _) => Task.FromResult(new TransportPublishResult(true, true)));

        using var dispatcher = new OutboxDispatcher(
            wrappingStore,
            pub,
            new SimpleTopology("mem"),
            new SimpleBusState(),
            Options.Create(new OutboxDispatcherOptions { MaxPublishConcurrency = 4 }),
            loggerFactory.CreateLogger<OutboxDispatcher>());

        await dispatcher.StartAsync(CancellationToken.None);
        await dispatcher.RunOnceAsync(CancellationToken.None);
        await dispatcher.StopAsync(CancellationToken.None);

        Assert.NotEmpty(loggerProvider.Messages);
        Assert.DoesNotContain(loggerProvider.Messages, msg => msg.Contains(Sentinel, StringComparison.Ordinal));
    }

    private sealed class OrderRecordingConsumer(OrderConsumerTracker tracker) : IConsumer<OrderCreatedEvent>
    {
        public Task Consume(ConsumeContext<OrderCreatedEvent> context)
        {
            tracker.DeliveredIds.Add(context.Envelope.MessageId);
            if (context.Envelope.PartitionKey is { } pk)
            {
                var q = tracker.PerKey.GetOrAdd(pk, _ => new ConcurrentQueue<string>());
                q.Enqueue(context.Envelope.MessageId);
            }

            if (tracker.DeliveredIds.Count >= tracker.ExpectedCount)
            {
                tracker.AllDone.TrySetResult();
            }

            return Task.CompletedTask;
        }
    }

    private sealed record OrderConsumerTracker(
        int ExpectedCount,
        ConcurrentBag<string> DeliveredIds,
        ConcurrentDictionary<string, ConcurrentQueue<string>> PerKey,
        TaskCompletionSource AllDone);

    private sealed record RunCounter(Action OnRun, TaskCompletionSource Done);

    private sealed class CountingInventoryConsumer(InventoryDbContext db, RunCounter counter) : IConsumer<OrderCreatedEvent>
    {
        public Task Consume(ConsumeContext<OrderCreatedEvent> context)
        {
            counter.OnRun();
            db.Reservations.Add(new StockReservation
            {
                Id = Guid.NewGuid(),
                OrderNumber = context.Message.OrderNumber,
                Quantity = 1,
            });
            counter.Done.TrySetResult();
            return Task.CompletedTask;
        }
    }

    private sealed class CheckFirstRaceCommandInterceptor(Func<Task> afterCheckFirstSelectAsync) : DbCommandInterceptor
    {
        public override async ValueTask<object?> ScalarExecutedAsync(
            DbCommand command,
            CommandExecutedEventData eventData,
            object? result,
            CancellationToken cancellationToken = default)
        {
            if (command.CommandText.Contains("InboxMessages", StringComparison.Ordinal)
                && command.CommandText.Contains("SELECT", StringComparison.OrdinalIgnoreCase))
            {
                await afterCheckFirstSelectAsync().ConfigureAwait(false);
            }

            return await base.ScalarExecutedAsync(command, eventData, result, cancellationToken).ConfigureAwait(false);
        }

        public override async ValueTask<DbDataReader> ReaderExecutedAsync(
            DbCommand command,
            CommandExecutedEventData eventData,
            DbDataReader result,
            CancellationToken cancellationToken = default)
        {
            if (command.CommandText.Contains("InboxMessages", StringComparison.Ordinal)
                && command.CommandText.Contains("SELECT", StringComparison.OrdinalIgnoreCase))
            {
                await afterCheckFirstSelectAsync().ConfigureAwait(false);
            }

            return await base.ReaderExecutedAsync(command, eventData, result, cancellationToken).ConfigureAwait(false);
        }
    }

    private sealed class FaultingBatchMarkStore(IOutboxStore inner, Func<Task<IReadOnlyList<Guid>>> batchFault) : IOutboxStore, IOutboxBatchStore
    {
        public Task<IReadOnlyList<ClaimedOutboxDelivery>> Claim(
            int batchSize,
            TimeSpan leaseDuration,
            IReadOnlyCollection<string> transportNames,
            CancellationToken cancellationToken = default) =>
            inner.Claim(batchSize, leaseDuration, transportNames, cancellationToken);

        public Task<bool> MarkPublished(Guid deliveryId, Guid leaseToken, CancellationToken cancellationToken = default) =>
            inner.MarkPublished(deliveryId, leaseToken, cancellationToken);

        public Task<IReadOnlyList<Guid>> MarkPublishedBatch(IReadOnlyList<OutboxLeaseRef> deliveries, CancellationToken cancellationToken = default) =>
            batchFault();

        public Task<bool> Reschedule(Guid deliveryId, Guid leaseToken, TimeSpan delay, string error, CancellationToken cancellationToken = default) =>
            inner.Reschedule(deliveryId, leaseToken, delay, error, cancellationToken);

        public Task<bool> MarkDeadLettered(Guid deliveryId, Guid leaseToken, string error, CancellationToken cancellationToken = default) =>
            inner.MarkDeadLettered(deliveryId, leaseToken, error, cancellationToken);

        public Task<bool> ReleaseLease(Guid deliveryId, Guid leaseToken, CancellationToken cancellationToken = default) =>
            inner.ReleaseLease(deliveryId, leaseToken, cancellationToken);
    }

    private sealed class TrackingEnvelopePublisher(Func<string, MessageEnvelope, CancellationToken, Task<TransportPublishResult>> onPublish)
        : ITransportEnvelopePublisher
    {
        public Task<TransportPublishResult> Publish(string transportName, MessageEnvelope envelope, CancellationToken cancellationToken = default) =>
            onPublish(transportName, envelope, cancellationToken);

        public Task<TransportPublishResult> Send(string transportName, string destination, MessageEnvelope envelope, CancellationToken cancellationToken = default) =>
            onPublish(transportName, envelope, cancellationToken);
    }

    private sealed class SimpleTopology(params string[] transports) : IMessagingTopology
    {
        public string DefaultTransport => transports[0];
        public IReadOnlyList<string> Transports => transports;
        public IReadOnlyList<EndpointDefinition> Endpoints => Array.Empty<EndpointDefinition>();
        public IReadOnlyDictionary<string, Type> EndpointConsumers => new Dictionary<string, Type>();
    }

    private sealed class SimpleBusState : IMessageBusState
    {
        public bool IsStarted => true;
        public Task WhenStarted(CancellationToken cancellationToken = default) => Task.CompletedTask;
        public ITransportCapabilities GetTransportCapabilities(string transportName) => new TransportCapabilities { PublisherConfirms = true };
        public TransportHealth GetTransportHealth(string transportName) => new(TransportHealthStatus.Healthy, "ok");
    }

    private static async Task<Guid> InsertDeliveryAsync(
        string connectionString,
        string transportName,
        string messageId,
        string? partitionKey = null,
        string payload = "{}",
        string headersJson = "{}",
        string? lastError = null)
    {
        var msgId = Guid.NewGuid();
        var delId = Guid.NewGuid();
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            INSERT INTO [messaging].[OutboxMessages]
                (Id, MessageId, MessageType, SchemaVersion, ContentType, Payload, Headers, PartitionKey, CreatedAtUtc)
            VALUES
                (@msgId, @messageId, N'orders.order-created', 1, N'application/json', @payload, @headers, @pk, SYSUTCDATETIME());

            INSERT INTO [messaging].[OutboxDeliveries]
                (Id, OutboxMessageId, TransportName, Destination, Status, AttemptCount, LastError)
            VALUES
                (@delId, @msgId, @transport, N'publish:orders.order-created/v1', 0, 0, @lastError);
            """;
        cmd.Parameters.Add("@msgId", SqlDbType.UniqueIdentifier).Value = msgId;
        cmd.Parameters.Add("@delId", SqlDbType.UniqueIdentifier).Value = delId;
        cmd.Parameters.Add("@messageId", SqlDbType.NVarChar, 128).Value = messageId;
        cmd.Parameters.Add("@payload", SqlDbType.NVarChar, -1).Value = payload;
        cmd.Parameters.Add("@headers", SqlDbType.NVarChar, -1).Value = headersJson;
        cmd.Parameters.Add("@pk", SqlDbType.NVarChar, 256).Value = (object?)partitionKey ?? DBNull.Value;
        cmd.Parameters.Add("@transport", SqlDbType.NVarChar, 128).Value = transportName;
        cmd.Parameters.Add("@lastError", SqlDbType.NVarChar, 4000).Value = (object?)lastError ?? DBNull.Value;
        await cmd.ExecuteNonQueryAsync();
        return delId;
    }

    private static async Task<(byte Status, DateTime? PublishedAtUtc, Guid? LeaseToken, DateTime? LeaseUntilUtc, string? LastError)> ReadColumnsAsync(
        string connectionString,
        Guid deliveryId)
    {
        await using var conn = new SqlConnection(connectionString);
        await conn.OpenAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT Status, PublishedAtUtc, LeaseToken, LeaseUntilUtc, LastError
            FROM [messaging].[OutboxDeliveries]
            WHERE Id = @id;
            """;
        cmd.Parameters.Add("@id", SqlDbType.UniqueIdentifier).Value = deliveryId;
        await using var r = await cmd.ExecuteReaderAsync();
        Assert.True(await r.ReadAsync());
        return (
            r.GetByte(0),
            r.IsDBNull(1) ? null : r.GetDateTime(1),
            r.IsDBNull(2) ? null : r.GetGuid(2),
            r.IsDBNull(3) ? null : r.GetDateTime(3),
            r.IsDBNull(4) ? null : r.GetString(4));
    }
}
