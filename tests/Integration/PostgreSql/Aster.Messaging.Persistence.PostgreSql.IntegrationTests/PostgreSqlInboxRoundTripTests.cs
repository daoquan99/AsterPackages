using System.Collections.Concurrent;
using System.Diagnostics;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.PostgreSql;
using Aster.Messaging.Transport.InMemory;
using Microsoft.EntityFrameworkCore;
using Microsoft.EntityFrameworkCore.Diagnostics;
using Microsoft.EntityFrameworkCore.Storage;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Xunit.Abstractions;

namespace Aster.Messaging.Persistence.PostgreSql.IntegrationTests;

[Collection(PostgreSqlTestGroup.Name)]
public sealed class PostgreSqlInboxRoundTripTests(PostgreSqlContainerFixture fixture, ITestOutputHelper output)
{
    [Fact]
    public async Task Measure_PostgreSql_Inbox_SqlCommandsAndTransactions_PerMessage()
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
        Assert.Contains("ON CONFLICT", u1.Commands[0], StringComparison.OrdinalIgnoreCase);
        Assert.Contains("RETURNING 1", u1.Commands[0], StringComparison.OrdinalIgnoreCase);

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
    public async Task PostgreSql_Inbox_ConcurrentDuplicates_SecondBlocksThenSuppressed()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        var firstEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var tracker = new DeliveryTracker();
        var consumerRuns = 0;

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<PgInventoryDbContext>(o => o.UseNpgsql(db.ConnectionString));
                services.AddSingleton(new GatedState(firstEntered, releaseFirst, () => Interlocked.Increment(ref consumerRuns)));
                services.AddSingleton(tracker);
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddMessageContract<PostgreSqlIntegrationTests.PgOrderConfirmedEvent>();
                    m.AddConsumer<PgGatedConsumer>();
                    m.ConfigureEndpoint<PgGatedConsumer>(e =>
                    {
                        e.Name = "pg-concurrent";
                        e.ConcurrentMessageLimit = 2;
                    });
                    m.UseConsumeMiddleware<ProbeOuterMiddleware>(ConsumeMiddlewarePosition.Outer);
                });
                services.AddAsterOutbox<PgInventoryDbContext>(o => o.DefaultTransport = "mem");
                services.AddAsterPostgreSqlOutboxStore(db.ConnectionString);
                services.AddAsterInbox<PgInventoryDbContext>(o => o.Consumers.Add(typeof(PgGatedConsumer)));
            })
            .Build();

        await host.StartAsync();
        try
        {
            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
            const string sharedId = "pg-conc-001";
            var ev = new PostgreSqlIntegrationTests.PgOrderCreatedEvent(Guid.NewGuid(), "ORD-PG-CONC", 15m);

            await publisher.Publish(ev, new PublishOptions { MessageId = sharedId });
            await firstEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            await publisher.Publish(ev, new PublishOptions { MessageId = sharedId });

            // Wait until PostgreSQL reports a blocked transactionid/tuple wait from the second consumer session.
            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(10);
            var blockedCount = 0L;
            while (blockedCount == 0)
            {
                if (DateTime.UtcNow >= deadline)
                {
                    throw new TimeoutException("Timed out waiting for second PostgreSQL session to block on InboxMessages.");
                }

                blockedCount = await db.QueryScalarAsync<long>("""
                    SELECT COUNT(*)
                    FROM pg_stat_activity
                    WHERE datname = current_database()
                      AND wait_event_type = 'Lock'
                      AND query LIKE '%InboxMessages%';
                    """);
                if (blockedCount == 0)
                {
                    await Task.Delay(25);
                }
            }

            Assert.Equal(1, Volatile.Read(ref consumerRuns));

            releaseFirst.TrySetResult();
            await tracker.WaitForCountAsync(2);

            Assert.Equal(1, Volatile.Read(ref consumerRuns));
            Assert.Equal(1, await db.QueryScalarAsync<int>("""SELECT COUNT(*) FROM "inventory"."StockReservations";"""));
            Assert.Equal(1, await db.QueryScalarAsync<int>("""SELECT COUNT(*) FROM "messaging"."InboxMessages";"""));
            Assert.Equal(1, await db.QueryScalarAsync<int>("""SELECT COUNT(*) FROM "messaging"."OutboxMessages";"""));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task PostgreSql_Inbox_ConsumerFails_RollsBackInboxBusinessAndOutbox()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        var faulted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        InMemoryTransport? transportRef = null;

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<PgInventoryDbContext>(o => o.UseNpgsql(db.ConnectionString));
                services.AddSingleton(faulted);
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem", t => transportRef = t);
                    m.AddMessageContract<PostgreSqlIntegrationTests.PgOrderConfirmedEvent>();
                    m.AddConsumer<PgFailingOutboxConsumer>();
                    m.ConfigureEndpoint<PgFailingOutboxConsumer>(e => e.Name = "pg-rollback-all");
                });
                services.AddAsterOutbox<PgInventoryDbContext>(o => o.DefaultTransport = "mem");
                services.AddAsterPostgreSqlOutboxStore(db.ConnectionString);
                services.AddAsterInbox<PgInventoryDbContext>(o => o.Consumers.Add(typeof(PgFailingOutboxConsumer)));
            })
            .Build();

        await host.StartAsync();
        try
        {
            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
            await publisher.Publish(new PostgreSqlIntegrationTests.PgOrderCreatedEvent(Guid.NewGuid(), "ORD-PG-RB", 25m));
            await faulted.Task.WaitAsync(TimeSpan.FromSeconds(10));

            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(10);
            while (transportRef!.GetDeadLetters("pg-rollback-all").Count == 0)
            {
                if (DateTime.UtcNow >= deadline)
                {
                    throw new TimeoutException("Timed out waiting for dead letter.");
                }

                await Task.Delay(25);
            }

            Assert.Equal(0, await db.QueryScalarAsync<int>("""SELECT COUNT(*) FROM "inventory"."StockReservations";"""));
            Assert.Equal(0, await db.QueryScalarAsync<int>("""SELECT COUNT(*) FROM "messaging"."InboxMessages";"""));
            Assert.Equal(0, await db.QueryScalarAsync<int>("""SELECT COUNT(*) FROM "messaging"."OutboxMessages";"""));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task PostgreSql_Inbox_ExecutionStrategyRetry_BeforeCommit_CallsNextAgain()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        var consumerRuns = 0;
        var tracker = new DeliveryTracker();

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<PgInventoryDbContext>(o => o.UseNpgsql(db.ConnectionString, npgsql =>
                    npgsql.ExecutionStrategy(deps => new SimulatedTransientBeforeCommitStrategy(deps))));
                services.AddSingleton(tracker);
                services.AddSingleton(new RetryConsumerState(() => Interlocked.Increment(ref consumerRuns)));
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddConsumer<PgTransientFailingConsumer>();
                    m.ConfigureEndpoint<PgTransientFailingConsumer>(e => e.Name = "pg-retry-before");
                    m.UseConsumeMiddleware<ProbeOuterMiddleware>(ConsumeMiddlewarePosition.Outer);
                });
                services.AddAsterPostgreSqlOutboxStore(db.ConnectionString);
                services.AddAsterInbox<PgInventoryDbContext>(o => o.Consumers.Add(typeof(PgTransientFailingConsumer)));
            })
            .Build();

        await host.StartAsync();
        try
        {
            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
            await publisher.Publish(new PostgreSqlIntegrationTests.PgOrderCreatedEvent(Guid.NewGuid(), "ORD-PG-RETRY-B", 30m));
            await tracker.WaitForCountAsync(1);

            Assert.Equal(2, Volatile.Read(ref consumerRuns));
            Assert.Equal(1, await db.QueryScalarAsync<int>("""SELECT COUNT(*) FROM "inventory"."StockReservations";"""));
            Assert.Equal(1, await db.QueryScalarAsync<int>("""SELECT COUNT(*) FROM "messaging"."InboxMessages";"""));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task PostgreSql_Inbox_ExecutionStrategyRetry_AfterCommit_NoDoubleEffect()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        var attempts = 0;
        var consumerRuns = 0;
        var tracker = new DeliveryTracker();

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<PgInventoryDbContext>(o => o.UseNpgsql(db.ConnectionString, npgsql =>
                    npgsql.ExecutionStrategy(deps => new SimulatedPostCommitRetryStrategy(deps, () => Interlocked.Increment(ref attempts)))));
                services.AddSingleton(tracker);
                services.AddSingleton(new RetryConsumerState(() => Interlocked.Increment(ref consumerRuns)));
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddConsumer<PgSuccessConsumer>();
                    m.ConfigureEndpoint<PgSuccessConsumer>(e => e.Name = "pg-retry-after");
                    m.UseConsumeMiddleware<ProbeOuterMiddleware>(ConsumeMiddlewarePosition.Outer);
                });
                services.AddAsterPostgreSqlOutboxStore(db.ConnectionString);
                services.AddAsterInbox<PgInventoryDbContext>(o => o.Consumers.Add(typeof(PgSuccessConsumer)));
            })
            .Build();

        await host.StartAsync();
        try
        {
            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
            await publisher.Publish(new PostgreSqlIntegrationTests.PgOrderCreatedEvent(Guid.NewGuid(), "ORD-PG-RETRY-A", 40m));
            await tracker.WaitForCountAsync(1);

            Assert.Equal(2, Volatile.Read(ref attempts));
            Assert.Equal(1, Volatile.Read(ref consumerRuns));
            Assert.Equal(1, await db.QueryScalarAsync<int>("""SELECT COUNT(*) FROM "inventory"."StockReservations";"""));
            Assert.Equal(1, await db.QueryScalarAsync<int>("""SELECT COUNT(*) FROM "messaging"."InboxMessages";"""));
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
                services.AddDbContext<PgInventoryDbContext>(o => o.UseNpgsql(connectionString));
                services.AddSingleton(tracker);
                services.AddSingleton(new WriteOptions(writeBusinessEntity));
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddConsumer<ProbePgInventoryConsumer>();
                    m.ConfigureEndpoint<ProbePgInventoryConsumer>(e => e.Name = $"pg-rt-{label}");
                    m.UseConsumeMiddleware<ProbeOuterMiddleware>(ConsumeMiddlewarePosition.Outer);
                });
                services.AddAsterPostgreSqlOutboxStore(connectionString);
                services.AddAsterInbox<PgInventoryDbContext>(o =>
                {
                    o.DuplicateCheck = mode;
                    o.Consumers.Add(typeof(ProbePgInventoryConsumer));
                });
            })
            .Build();

        await host.StartAsync();
        try
        {
            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
            var msgId = $"pg-rt-{label}-{Guid.NewGuid():N}";
            var orderNum = $"ORD-{msgId}";

            diag.Reset();
            await publisher.Publish(new PostgreSqlIntegrationTests.PgOrderCreatedEvent(Guid.NewGuid(), orderNum, 10m), new PublishOptions { MessageId = msgId });
            await tracker.WaitForCountAsync(1);
            var uniqueSnap = diag.Snapshot();
            output.WriteLine($"[{label} - UNIQUE] Commands={uniqueSnap.Commands.Count}, TxStart={uniqueSnap.TxStarted}, TxCommit={uniqueSnap.TxCommitted}, TxRollback={uniqueSnap.TxRolledBack}, Errors={uniqueSnap.CommandErrors}");
            foreach (var c in uniqueSnap.Commands)
            {
                output.WriteLine($"  SQL: {c.ReplaceLineEndings(" ")}");
            }

            diag.Reset();
            await publisher.Publish(new PostgreSqlIntegrationTests.PgOrderCreatedEvent(Guid.NewGuid(), orderNum, 10m), new PublishOptions { MessageId = msgId });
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

    private sealed class ProbePgInventoryConsumer(PgInventoryDbContext db, WriteOptions opts)
        : IConsumer<PostgreSqlIntegrationTests.PgOrderCreatedEvent>
    {
        public Task Consume(ConsumeContext<PostgreSqlIntegrationTests.PgOrderCreatedEvent> context)
        {
            if (opts.WriteBusinessEntity)
            {
                db.Reservations.Add(new PgStockReservation
                {
                    Id = Guid.NewGuid(),
                    OrderNumber = context.Message.OrderNumber,
                    CreatedAtUtc = DateTime.UtcNow,
                });
            }

            return Task.CompletedTask;
        }
    }

    private sealed class PgGatedConsumer(
        PgInventoryDbContext db,
        IOutboxPublisher<PgInventoryDbContext> outbox,
        GatedState state) : IConsumer<PostgreSqlIntegrationTests.PgOrderCreatedEvent>
    {
        public async Task Consume(ConsumeContext<PostgreSqlIntegrationTests.PgOrderCreatedEvent> context)
        {
            state.OnRun();
            db.Reservations.Add(new PgStockReservation
            {
                Id = Guid.NewGuid(),
                OrderNumber = context.Message.OrderNumber,
                CreatedAtUtc = DateTime.UtcNow,
            });
            await outbox.EnqueueAsync(
                new PostgreSqlIntegrationTests.PgOrderConfirmedEvent(context.Message.OrderNumber),
                cancellationToken: context.CancellationToken);
            state.Entered.TrySetResult();
            await state.Release.Task.WaitAsync(TimeSpan.FromSeconds(10));
        }
    }

    private sealed class PgFailingOutboxConsumer(
        PgInventoryDbContext db,
        IOutboxPublisher<PgInventoryDbContext> outbox,
        TaskCompletionSource faulted) : IConsumer<PostgreSqlIntegrationTests.PgOrderCreatedEvent>
    {
        public async Task Consume(ConsumeContext<PostgreSqlIntegrationTests.PgOrderCreatedEvent> context)
        {
            db.Reservations.Add(new PgStockReservation
            {
                Id = Guid.NewGuid(),
                OrderNumber = context.Message.OrderNumber,
                CreatedAtUtc = DateTime.UtcNow,
            });
            await outbox.EnqueueAsync(
                new PostgreSqlIntegrationTests.PgOrderConfirmedEvent(context.Message.OrderNumber),
                cancellationToken: context.CancellationToken);
            await db.SaveChangesAsync(context.CancellationToken);
            faulted.TrySetResult();
            throw new InvalidOperationException("Simulated PG consumer failure after SaveChangesAsync");
        }
    }

    private sealed class PgTransientFailingConsumer(PgInventoryDbContext db, RetryConsumerState state)
        : IConsumer<PostgreSqlIntegrationTests.PgOrderCreatedEvent>
    {
        public Task Consume(ConsumeContext<PostgreSqlIntegrationTests.PgOrderCreatedEvent> context)
        {
            var run = state.IncrementRun();
            db.Reservations.Add(new PgStockReservation
            {
                Id = Guid.NewGuid(),
                OrderNumber = context.Message.OrderNumber,
                CreatedAtUtc = DateTime.UtcNow,
            });

            if (run == 1)
            {
                throw new SimulatedTransientCommitException();
            }

            return Task.CompletedTask;
        }
    }

    private sealed class PgSuccessConsumer(PgInventoryDbContext db, RetryConsumerState state)
        : IConsumer<PostgreSqlIntegrationTests.PgOrderCreatedEvent>
    {
        public Task Consume(ConsumeContext<PostgreSqlIntegrationTests.PgOrderCreatedEvent> context)
        {
            state.IncrementRun();
            db.Reservations.Add(new PgStockReservation
            {
                Id = Guid.NewGuid(),
                OrderNumber = context.Message.OrderNumber,
                CreatedAtUtc = DateTime.UtcNow,
            });
            return Task.CompletedTask;
        }
    }

    private sealed class SimulatedTransientBeforeCommitStrategy(ExecutionStrategyDependencies dependencies)
        : ExecutionStrategy(dependencies, maxRetryCount: 3, maxRetryDelay: TimeSpan.FromMilliseconds(5))
    {
        protected override bool ShouldRetryOn(Exception exception) => exception is SimulatedTransientCommitException;
    }

    private sealed class SimulatedPostCommitRetryStrategy(ExecutionStrategyDependencies dependencies, Func<int> onAttempt)
        : ExecutionStrategy(dependencies, maxRetryCount: 3, maxRetryDelay: TimeSpan.FromMilliseconds(5))
    {
        private static readonly AsyncLocal<int> Depth = new();

        protected override bool ShouldRetryOn(Exception exception) => exception is SimulatedTransientCommitException;

        public override async Task<TResult> ExecuteAsync<TState, TResult>(
            TState state,
            Func<DbContext, TState, CancellationToken, Task<TResult>> operation,
            Func<DbContext, TState, CancellationToken, Task<ExecutionResult<TResult>>>? verifySucceeded,
            CancellationToken cancellationToken = default)
        {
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
                        var res = await operation(ctx, s, ct);
                        if (attempt == 1)
                        {
                            throw new SimulatedTransientCommitException();
                        }

                        return res;
                    }
                    finally
                    {
                        Depth.Value--;
                    }
                },
                verifySucceeded,
                cancellationToken);
        }
    }

    private sealed class SimulatedTransientCommitException : Exception;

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
