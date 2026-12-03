using System.Collections.Concurrent;
using System.Data.Common;
using System.Diagnostics;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using Aster.Messaging.Transport.InMemory;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit.Abstractions;

namespace Aster.Messaging.Persistence.SqlServer.IntegrationTests;

[Collection(SqlServerTestGroup.Name)]
public sealed class InboxRoundTripTests(SqlServerContainerFixture fixture, ITestOutputHelper output)
{
    [Fact]
    public async Task Measure_SqlServer_Inbox_SqlCommandsAndTransactions_PerMessage()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        var diag = new EfRoundTripProbe();
        using var diagSub = DiagnosticListener.AllListeners.Subscribe(diag);

        var (u1, d1) = await RunScenarioAsync(db.ConnectionString, InboxDuplicateCheck.InsertFirst, writeBusinessEntity: true, diag, "insert-biz");
        Assert.Equal(2, u1.Commands.Count);
        Assert.Equal(1, u1.TxStarted);
        Assert.Equal(1, u1.TxCommitted);
        Assert.Equal(0, u1.CommandErrors);
        Assert.Contains("WHERE NOT EXISTS", u1.Commands[0], StringComparison.OrdinalIgnoreCase);

        Assert.Single(d1.Commands);
        Assert.Equal(1, d1.TxStarted);
        Assert.Equal(1, d1.TxRolledBack);
        Assert.Equal(0, d1.CommandErrors);

        var (u2, d2) = await RunScenarioAsync(db.ConnectionString, InboxDuplicateCheck.InsertFirst, writeBusinessEntity: false, diag, "insert-nobiz");
        Assert.Single(u2.Commands);
        Assert.Equal(0, u2.CommandErrors);
        Assert.Single(d2.Commands);
        Assert.Equal(0, d2.CommandErrors);

        var (u3, d3) = await RunScenarioAsync(db.ConnectionString, InboxDuplicateCheck.CheckFirst, writeBusinessEntity: true, diag, "check-biz");
        Assert.Equal(3, u3.Commands.Count);
        Assert.Equal(1, u3.TxStarted);
        Assert.Equal(1, u3.TxCommitted);
        Assert.Equal(0, u3.CommandErrors);

        Assert.Single(d3.Commands);
        Assert.Equal(0, d3.TxStarted);
        Assert.Equal(0, d3.CommandErrors);
    }

    [Fact]
    public async Task SqlServer_Inbox_ConcurrentDuplicates_Rcsi_OnlyOneProcessed()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true, enableRcsi: true);
        await db.EnsureBusinessTablesAsync();

        var firstEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var tracker = new DeliveryTracker();
        var consumerRuns = 0;

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<InventoryDbContext>(o => o.UseSqlServer(db.ConnectionString));
                services.AddSingleton(new GatedState(firstEntered, releaseFirst, () => Interlocked.Increment(ref consumerRuns)));
                services.AddSingleton(tracker);
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddMessageContract<StockReservedEvent>();
                    m.AddConsumer<RcsiGatedConsumer>();
                    m.ConfigureEndpoint<RcsiGatedConsumer>(e =>
                    {
                        e.Name = "rcsi-concurrent";
                        e.ConcurrentMessageLimit = 2;
                    });
                    m.UseConsumeMiddleware<ProbeOuterMiddleware>(ConsumeMiddlewarePosition.Outer);
                });
                services.AddAsterOutbox<InventoryDbContext>(o => o.DefaultTransport = "mem");
                services.AddAsterSqlServerOutboxStore(db.ConnectionString);
                services.AddAsterInbox<InventoryDbContext>(o => o.Consumers.Add(typeof(RcsiGatedConsumer)));
            })
            .Build();

        await host.StartAsync();
        try
        {
            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
            const string sharedId = "rcsi-conc-001";
            var ev = new OrderCreatedEvent(Guid.NewGuid(), "ORD-RCSI-CONC", 15m);

            await publisher.Publish(ev, new PublishOptions { MessageId = sharedId });
            await firstEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            await publisher.Publish(ev, new PublishOptions { MessageId = sharedId });
            await Task.Delay(150);

            Assert.Equal(1, Volatile.Read(ref consumerRuns));

            releaseFirst.TrySetResult();
            await tracker.WaitForCountAsync(2);

            Assert.Equal(1, Volatile.Read(ref consumerRuns));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [inventory].[StockReservations];"));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages];"));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages];"));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task SqlServer_Inbox_ConsumerFails_RollsBackInboxBusinessAndOutbox()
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
                    m.AddMessageContract<StockReservedEvent>();
                    m.AddConsumer<FailingOutboxConsumer>();
                    m.ConfigureEndpoint<FailingOutboxConsumer>(e => e.Name = "sql-rollback-all");
                });
                services.AddAsterOutbox<InventoryDbContext>(o => o.DefaultTransport = "mem");
                services.AddAsterSqlServerOutboxStore(db.ConnectionString);
                services.AddAsterInbox<InventoryDbContext>(o => o.Consumers.Add(typeof(FailingOutboxConsumer)));
            })
            .Build();

        await host.StartAsync();
        try
        {
            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
            await publisher.Publish(new OrderCreatedEvent(Guid.NewGuid(), "ORD-RB-ALL", 25m));
            await faulted.Task.WaitAsync(TimeSpan.FromSeconds(10));

            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(10);
            while (transportRef!.GetDeadLetters("sql-rollback-all").Count == 0)
            {
                if (DateTime.UtcNow >= deadline)
                {
                    throw new TimeoutException("Timed out waiting for dead letter.");
                }

                await Task.Delay(25);
            }

            Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [inventory].[StockReservations];"));
            Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages];"));
            Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[OutboxMessages];"));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task SqlServer_Inbox_ExecutionStrategyRetry_BeforeCommit_CallsNextAgain()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        var consumerRuns = 0;
        var tracker = new DeliveryTracker();

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<InventoryDbContext>(o => o.UseSqlServer(db.ConnectionString, sql =>
                    sql.ExecutionStrategy(deps => new SimulatedTransientBeforeCommitStrategy(deps))));
                services.AddSingleton(tracker);
                services.AddSingleton(new RetryConsumerState(() => Interlocked.Increment(ref consumerRuns)));
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddConsumer<TransientFailingConsumer>();
                    m.ConfigureEndpoint<TransientFailingConsumer>(e => e.Name = "sql-retry-before");
                    m.UseConsumeMiddleware<ProbeOuterMiddleware>(ConsumeMiddlewarePosition.Outer);
                });
                services.AddAsterSqlServerOutboxStore(db.ConnectionString);
                services.AddAsterInbox<InventoryDbContext>(o => o.Consumers.Add(typeof(TransientFailingConsumer)));
            })
            .Build();

        await host.StartAsync();
        try
        {
            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
            await publisher.Publish(new OrderCreatedEvent(Guid.NewGuid(), "ORD-RETRY-BEFORE", 30m));
            await tracker.WaitForCountAsync(1);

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
    public async Task SqlServer_Inbox_SetNocountOn_ProcessesUniqueOnce_AndSuppressesDuplicate()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        var consumerRuns = 0;
        var tracker = new DeliveryTracker();
        var nocountInterceptor = new SetNocountOnConnectionInterceptor();

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<InventoryDbContext>(o => o
                    .UseSqlServer(db.ConnectionString)
                    .AddInterceptors(nocountInterceptor));
                services.AddSingleton(tracker);
                services.AddSingleton(new RetryConsumerState(() => Interlocked.Increment(ref consumerRuns)));
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddConsumer<NocountCountingConsumer>();
                    m.ConfigureEndpoint<NocountCountingConsumer>(e => e.Name = "sql-nocount-on");
                    m.UseConsumeMiddleware<ProbeOuterMiddleware>(ConsumeMiddlewarePosition.Outer);
                });
                services.AddAsterSqlServerOutboxStore(db.ConnectionString);
                services.AddAsterInbox<InventoryDbContext>(o => o.Consumers.Add(typeof(NocountCountingConsumer)));
            })
            .Build();

        await host.StartAsync();
        try
        {
            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
            var msgId = $"sql-nocount-{Guid.NewGuid():N}";
            var ev = new OrderCreatedEvent(Guid.NewGuid(), "ORD-NOCOUNT-1", 10m);

            await publisher.Publish(ev, new PublishOptions { MessageId = msgId });
            await tracker.WaitForCountAsync(1);

            await publisher.Publish(ev, new PublishOptions { MessageId = msgId });
            await tracker.WaitForCountAsync(2);

            Assert.True(nocountInterceptor.AppliedCount > 0);
            Assert.Equal(1, Volatile.Read(ref consumerRuns));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [inventory].[StockReservations];"));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM [messaging].[InboxMessages];"));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    private async Task<(ProbeSnapshot Unique, ProbeSnapshot Duplicate)> RunScenarioAsync(
        string connectionString,
        InboxDuplicateCheck mode,
        bool writeBusinessEntity,
        EfRoundTripProbe diag,
        string label)
    {
        var tracker = new DeliveryTracker();
        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<InventoryDbContext>(o => o.UseSqlServer(connectionString));
                services.AddSingleton(tracker);
                services.AddSingleton(new WriteOptions(writeBusinessEntity));
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddConsumer<ProbeInventoryConsumer>();
                    m.ConfigureEndpoint<ProbeInventoryConsumer>(e => e.Name = $"rt-{label}");
                    m.UseConsumeMiddleware<ProbeOuterMiddleware>(ConsumeMiddlewarePosition.Outer);
                });
                services.AddAsterSqlServerOutboxStore(connectionString);
                services.AddAsterInbox<InventoryDbContext>(o =>
                {
                    o.DuplicateCheck = mode;
                    o.Consumers.Add(typeof(ProbeInventoryConsumer));
                });
            })
            .Build();

        await host.StartAsync();
        try
        {
            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
            var msgId = $"rt-{label}-{Guid.NewGuid():N}";
            var orderNum = $"ORD-{msgId}";

            diag.Reset();
            await publisher.Publish(new OrderCreatedEvent(Guid.NewGuid(), orderNum, 10m), new PublishOptions { MessageId = msgId });
            await tracker.WaitForCountAsync(1);
            var uniqueSnap = diag.Snapshot();
            output.WriteLine($"[{label} - UNIQUE] Commands={uniqueSnap.Commands.Count}, TxStart={uniqueSnap.TxStarted}, TxCommit={uniqueSnap.TxCommitted}, TxRollback={uniqueSnap.TxRolledBack}, Errors={uniqueSnap.CommandErrors}");
            foreach (var c in uniqueSnap.Commands)
            {
                output.WriteLine($"  SQL: {c.ReplaceLineEndings(" ")}");
            }

            diag.Reset();
            await publisher.Publish(new OrderCreatedEvent(Guid.NewGuid(), orderNum, 10m), new PublishOptions { MessageId = msgId });
            await tracker.WaitForCountAsync(2);
            var dupSnap = diag.Snapshot();
            output.WriteLine($"[{label} - DUPLICATE] Commands={dupSnap.Commands.Count}, TxStart={dupSnap.TxStarted}, TxCommit={dupSnap.TxCommitted}, TxRollback={dupSnap.TxRolledBack}, Errors={dupSnap.CommandErrors}");
            foreach (var c in dupSnap.Commands)
            {
                output.WriteLine($"  SQL: {c.ReplaceLineEndings(" ")}");
            }

            return (uniqueSnap, dupSnap);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    private sealed record WriteOptions(bool WriteBusinessEntity);

    private sealed record GatedState(TaskCompletionSource Entered, TaskCompletionSource Release, Func<int> OnRun);

    private sealed record RetryConsumerState(Func<int> IncrementRun);

    private sealed record ProbeSnapshot(
        IReadOnlyList<string> Commands,
        int TxStarted,
        int TxCommitted,
        int TxRolledBack,
        int CommandErrors);

    private sealed class DeliveryTracker
    {
        private int _count;
        private readonly ConcurrentQueue<TaskCompletionSource> _waiters = new();

        public void Record()
        {
            Interlocked.Increment(ref _count);
            while (_waiters.TryDequeue(out var tcs))
            {
                tcs.TrySetResult();
            }
        }

        public async Task WaitForCountAsync(int expected)
        {
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(10);
            while (Volatile.Read(ref _count) < expected)
            {
                if (DateTime.UtcNow >= deadline)
                {
                    throw new TimeoutException($"Timed out waiting for count {expected}, actual {Volatile.Read(ref _count)}");
                }

                var tcs = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                _waiters.Enqueue(tcs);
                if (Volatile.Read(ref _count) >= expected)
                {
                    break;
                }

                await tcs.Task.WaitAsync(TimeSpan.FromSeconds(2));
            }
        }
    }

    private sealed class ProbeOuterMiddleware(DeliveryTracker tracker) : IConsumeMiddleware
    {
        public async Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
        {
            await next().ConfigureAwait(false);
            tracker.Record();
        }
    }

    private sealed class ProbeInventoryConsumer(InventoryDbContext db, WriteOptions opts) : IConsumer<OrderCreatedEvent>
    {
        public Task Consume(ConsumeContext<OrderCreatedEvent> context)
        {
            if (opts.WriteBusinessEntity)
            {
                db.Reservations.Add(new StockReservation
                {
                    Id = Guid.NewGuid(),
                    OrderNumber = context.Message.OrderNumber,
                    Quantity = 1,
                });
            }

            return Task.CompletedTask;
        }
    }

    private sealed class RcsiGatedConsumer(
        InventoryDbContext db,
        IOutboxPublisher<InventoryDbContext> outbox,
        GatedState state) : IConsumer<OrderCreatedEvent>
    {
        public async Task Consume(ConsumeContext<OrderCreatedEvent> context)
        {
            state.OnRun();
            db.Reservations.Add(new StockReservation
            {
                Id = Guid.NewGuid(),
                OrderNumber = context.Message.OrderNumber,
                Quantity = 1,
            });
            await outbox.EnqueueAsync(
                new StockReservedEvent(context.Message.OrderId, context.Message.OrderNumber),
                cancellationToken: context.CancellationToken);
            state.Entered.TrySetResult();
            await state.Release.Task.WaitAsync(TimeSpan.FromSeconds(10));
        }
    }

    private sealed class FailingOutboxConsumer(
        InventoryDbContext db,
        IOutboxPublisher<InventoryDbContext> outbox,
        TaskCompletionSource faulted) : IConsumer<OrderCreatedEvent>
    {
        public async Task Consume(ConsumeContext<OrderCreatedEvent> context)
        {
            db.Reservations.Add(new StockReservation
            {
                Id = Guid.NewGuid(),
                OrderNumber = context.Message.OrderNumber,
                Quantity = 1,
            });
            await outbox.EnqueueAsync(
                new StockReservedEvent(context.Message.OrderId, context.Message.OrderNumber),
                cancellationToken: context.CancellationToken);
            await db.SaveChangesAsync(context.CancellationToken);
            faulted.TrySetResult();
            throw new InvalidOperationException("Simulated consumer failure after SaveChangesAsync");
        }
    }

    private sealed class TransientFailingConsumer(InventoryDbContext db, RetryConsumerState state) : IConsumer<OrderCreatedEvent>
    {
        public Task Consume(ConsumeContext<OrderCreatedEvent> context)
        {
            var run = state.IncrementRun();
            db.Reservations.Add(new StockReservation
            {
                Id = Guid.NewGuid(),
                OrderNumber = context.Message.OrderNumber,
                Quantity = 1,
            });

            if (run == 1)
            {
                throw new SimulatedTransientBeforeCommitException();
            }

            return Task.CompletedTask;
        }
    }

    private sealed class SimulatedTransientBeforeCommitStrategy(ExecutionStrategyDependencies dependencies)
        : ExecutionStrategy(dependencies, maxRetryCount: 3, maxRetryDelay: TimeSpan.FromMilliseconds(5))
    {
        protected override bool ShouldRetryOn(Exception exception) => exception is SimulatedTransientBeforeCommitException;
    }

    private sealed class SimulatedTransientBeforeCommitException : Exception;

    private sealed class NocountCountingConsumer(InventoryDbContext db, RetryConsumerState state) : IConsumer<OrderCreatedEvent>
    {
        public Task Consume(ConsumeContext<OrderCreatedEvent> context)
        {
            state.IncrementRun();
            db.Reservations.Add(new StockReservation
            {
                Id = Guid.NewGuid(),
                OrderNumber = context.Message.OrderNumber,
                Quantity = 1,
            });
            return Task.CompletedTask;
        }
    }

    private sealed class SetNocountOnConnectionInterceptor : DbConnectionInterceptor
    {
        private int _appliedCount;

        public int AppliedCount => Volatile.Read(ref _appliedCount);

        public override void ConnectionOpened(DbConnection connection, ConnectionEndEventData eventData)
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = "SET NOCOUNT ON;";
            cmd.ExecuteNonQuery();
            Interlocked.Increment(ref _appliedCount);
        }

        public override async Task ConnectionOpenedAsync(
            DbConnection connection,
            ConnectionEndEventData eventData,
            CancellationToken cancellationToken = default)
        {
            await using var cmd = connection.CreateCommand();
            cmd.CommandText = "SET NOCOUNT ON;";
            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            Interlocked.Increment(ref _appliedCount);
        }
    }

    private sealed class EfRoundTripProbe : IObserver<DiagnosticListener>, IObserver<KeyValuePair<string, object?>>, IDisposable
    {
        private readonly List<IDisposable> _subscriptions = [];
        private readonly ConcurrentQueue<string> _commands = new();
        private int _txStarted;
        private int _txCommitted;
        private int _txRolledBack;
        private int _commandErrors;

        public void Reset()
        {
            while (_commands.TryDequeue(out _)) { }
            Interlocked.Exchange(ref _txStarted, 0);
            Interlocked.Exchange(ref _txCommitted, 0);
            Interlocked.Exchange(ref _txRolledBack, 0);
            Interlocked.Exchange(ref _commandErrors, 0);
        }

        public ProbeSnapshot Snapshot() =>
            new(
                _commands.ToArray(),
                Volatile.Read(ref _txStarted),
                Volatile.Read(ref _txCommitted),
                Volatile.Read(ref _txRolledBack),
                Volatile.Read(ref _commandErrors));

        public void OnNext(DiagnosticListener value)
        {
            if (value.Name == "Microsoft.EntityFrameworkCore")
            {
                _subscriptions.Add(value.Subscribe(this));
            }
        }

        public void OnNext(KeyValuePair<string, object?> value)
        {
            if (value.Key == RelationalEventId.CommandExecuting.Name && value.Value is CommandEventData cmdData)
            {
                _commands.Enqueue(cmdData.Command.CommandText);
            }
            else if (value.Key == RelationalEventId.CommandError.Name)
            {
                Interlocked.Increment(ref _commandErrors);
            }
            else if (value.Key == RelationalEventId.TransactionStarted.Name)
            {
                Interlocked.Increment(ref _txStarted);
            }
            else if (value.Key == RelationalEventId.TransactionCommitted.Name)
            {
                Interlocked.Increment(ref _txCommitted);
            }
            else if (value.Key == RelationalEventId.TransactionRolledBack.Name)
            {
                Interlocked.Increment(ref _txRolledBack);
            }
        }

        public void OnError(Exception error) { }
        public void OnCompleted() { }

        public void Dispose()
        {
            foreach (var s in _subscriptions)
            {
                s.Dispose();
            }
        }
    }
}
