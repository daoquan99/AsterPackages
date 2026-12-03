using System.Data;
using System.Globalization;
using System.Text.Json;
using System.Transactions;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.ConformanceTests;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.PostgreSql;
using Aster.Messaging.Sagas;
using Aster.Messaging.Transport.InMemory;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Time.Testing;
using Npgsql;
using NpgsqlTypes;

namespace Aster.Messaging.Persistence.PostgreSql.IntegrationTests;

[Collection(PostgreSqlTestGroup.Name)]
public sealed class PostgreSqlIntegrationTests(PostgreSqlContainerFixture fixture)
{
    private const string SecretSentinel = "ASTER-SECRET-SENTINEL";

    [AsterMessage("pg.test.order-created", 1)]
    public sealed record PgOrderCreatedEvent(Guid OrderId, string OrderNumber, decimal Amount);

    [AsterMessage("pg.test.order-confirmed", 1)]
    public sealed record PgOrderConfirmedEvent(string OrderNumber);

    public sealed class CheckFirstInboxConsumer(CheckFirstState state) : IConsumer<PgOrderCreatedEvent>
    {
        public Task Consume(ConsumeContext<PgOrderCreatedEvent> context)
        {
            state.IncrementRuns();
            return Task.CompletedTask;
        }
    }

    public sealed class CheckFirstState
    {
        private int _runs;
        private int _outerCompletions;

        public TaskCompletionSource FirstDone { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public TaskCompletionSource SecondDone { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
        public int Runs => Volatile.Read(ref _runs);

        public void IncrementRuns() => Interlocked.Increment(ref _runs);

        public void RecordOuterCompletion()
        {
            var n = Interlocked.Increment(ref _outerCompletions);
            if (n == 1)
            {
                FirstDone.TrySetResult();
            }
            else if (n >= 2)
            {
                SecondDone.TrySetResult();
            }
        }
    }

    public sealed class CheckFirstOuterMiddleware(CheckFirstState state) : IConsumeMiddleware
    {
        public async Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
        {
            await next().ConfigureAwait(false);
            state.RecordOuterCompletion();
        }
    }

    public sealed class TxSagaState
    {
        public string OrderNumber { get; set; } = string.Empty;
        public bool Created { get; set; }
    }

    public sealed class TxSagaCoordinatorState
    {
        public bool ShouldThrowInHandler { get; set; }
        public TaskCompletionSource DeadLettered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);
    }

    public sealed class TxSagaDeadLetterObserver(TxSagaCoordinatorState coord) : IDeadLetterObserver
    {
        public Task OnDeadLettering(DeadLetterContext context, CancellationToken cancellationToken)
        {
            coord.DeadLettered.TrySetResult();
            return Task.CompletedTask;
        }
    }

    public sealed class TxSagaBridgeConsumer(
        PgOrdersDbContext dbContext,
        IOutboxPublisher<PgOrdersDbContext> outbox,
        IEnumerable<ISagaStore> sagaStores,
        TxSagaCoordinatorState coord) : IConsumer<PgOrderCreatedEvent>
    {
        public async Task Consume(ConsumeContext<PgOrderCreatedEvent> context)
        {
            dbContext.Orders.Add(new PgOrderRecord
            {
                Id = context.Message.OrderId,
                OrderNumber = context.Message.OrderNumber,
                Amount = context.Message.Amount,
                CreatedAtUtc = DateTime.UtcNow,
            });

            var sagaStore = sagaStores.Single(s => s.CanStore(typeof(TxSagaBridgeConsumer)));
            await sagaStore.Insert(
                new SagaInstance<TxSagaState>(
                    "pg-order-saga",
                    context.Message.OrderNumber,
                    SagaStates.Initial,
                    new TxSagaState { OrderNumber = context.Message.OrderNumber, Created = true },
                    completedAtUtc: null,
                    concurrencyToken: null),
                context.CancellationToken);

            await outbox.EnqueueAsync(
                dbContext,
                new PgOrderConfirmedEvent(context.Message.OrderNumber),
                cancellationToken: context.CancellationToken);

            if (coord.ShouldThrowInHandler)
            {
                throw new InvalidOperationException("Simulated atomic handler failure");
            }
        }
    }

    [Fact]
    public async Task Migration_Initial_CreatesExpectedSchema()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await using var conn = new NpgsqlConnection(db.ConnectionString);
        await conn.OpenAsync();

        var tables = await QueryStringsAsync(conn, """
            SELECT table_name
            FROM information_schema.tables
            WHERE table_schema = 'messaging' AND table_type = 'BASE TABLE'
            ORDER BY table_name;
            """);

        Assert.Equal(["InboxMessages", "OutboxDeliveries", "OutboxMessages", "SagaStates", "__EFMigrationsHistory"], tables);

        var columns = await QueryColumnsAsync(conn, "messaging");
        AssertCol(columns, "OutboxMessages", "Id", "uuid", null, "NO");
        AssertCol(columns, "OutboxMessages", "MessageId", "character varying", 128, "NO");
        AssertCol(columns, "OutboxMessages", "MessageType", "character varying", 256, "NO");
        AssertCol(columns, "OutboxMessages", "SchemaVersion", "integer", null, "NO");
        AssertCol(columns, "OutboxMessages", "ContentType", "character varying", 128, "NO");
        AssertCol(columns, "OutboxMessages", "Payload", "text", null, "NO");
        AssertCol(columns, "OutboxMessages", "Headers", "text", null, "NO");
        AssertCol(columns, "OutboxMessages", "CreatedAtUtc", "timestamp with time zone", null, "NO");
        AssertCol(columns, "OutboxMessages", "CorrelationId", "character varying", 128, "YES");
        AssertCol(columns, "OutboxMessages", "CausationId", "character varying", 128, "YES");
        AssertCol(columns, "OutboxMessages", "TraceParent", "character varying", 256, "YES");
        AssertCol(columns, "OutboxMessages", "TenantId", "character varying", 128, "YES");
        AssertCol(columns, "OutboxMessages", "PartitionKey", "character varying", 256, "YES");

        AssertCol(columns, "OutboxDeliveries", "Id", "uuid", null, "NO");
        AssertCol(columns, "OutboxDeliveries", "OutboxMessageId", "uuid", null, "NO");
        AssertCol(columns, "OutboxDeliveries", "TransportName", "character varying", 128, "NO");
        AssertCol(columns, "OutboxDeliveries", "Destination", "character varying", 512, "NO");
        AssertCol(columns, "OutboxDeliveries", "RoutingKey", "character varying", 256, "YES");
        AssertCol(columns, "OutboxDeliveries", "Status", "smallint", null, "NO");
        AssertCol(columns, "OutboxDeliveries", "AttemptCount", "integer", null, "NO");
        AssertCol(columns, "OutboxDeliveries", "NextAttemptAtUtc", "timestamp with time zone", null, "NO");
        AssertCol(columns, "OutboxDeliveries", "LeaseToken", "uuid", null, "YES");
        AssertCol(columns, "OutboxDeliveries", "LeaseUntilUtc", "timestamp with time zone", null, "YES");
        AssertCol(columns, "OutboxDeliveries", "CreatedAtUtc", "timestamp with time zone", null, "NO");
        AssertCol(columns, "OutboxDeliveries", "PublishedAtUtc", "timestamp with time zone", null, "YES");
        AssertCol(columns, "OutboxDeliveries", "DeadLetteredAtUtc", "timestamp with time zone", null, "YES");
        AssertCol(columns, "OutboxDeliveries", "LastError", "character varying", 4000, "YES");
        AssertCol(columns, "OutboxDeliveries", "Sequence", "bigint", null, "NO");

        AssertCol(columns, "InboxMessages", "ConsumerName", "character varying", 200, "NO");
        AssertCol(columns, "InboxMessages", "TransportName", "character varying", 128, "NO");
        AssertCol(columns, "InboxMessages", "MessageId", "character varying", 128, "NO");
        AssertCol(columns, "InboxMessages", "MessageType", "character varying", 256, "NO");
        AssertCol(columns, "InboxMessages", "ProcessedAtUtc", "timestamp with time zone", null, "NO");

        AssertCol(columns, "SagaStates", "SagaName", "character varying", 200, "NO");
        AssertCol(columns, "SagaStates", "CorrelationId", "character varying", 128, "NO");
        AssertCol(columns, "SagaStates", "TenantId", "character varying", 128, "YES");
        AssertCol(columns, "SagaStates", "CurrentState", "character varying", 128, "NO");
        AssertCol(columns, "SagaStates", "Data", "text", null, "NO");
        AssertCol(columns, "SagaStates", "CreatedAtUtc", "timestamp with time zone", null, "NO");
        AssertCol(columns, "SagaStates", "UpdatedAtUtc", "timestamp with time zone", null, "NO");
        AssertCol(columns, "SagaStates", "CompletedAtUtc", "timestamp with time zone", null, "YES");
        AssertCol(columns, "SagaStates", "Version", "bytea", null, "NO");

        // Verify partial indexes exist with expected WHERE predicates.
        var indexes = await QueryStringsAsync(conn, """
            SELECT indexname || '=' || indexdef
            FROM pg_indexes
            WHERE schemaname = 'messaging'
            ORDER BY indexname;
            """);

        Assert.Contains(indexes, s => s.StartsWith("IX_OutboxDeliveries_Claim=", StringComparison.Ordinal) && s.Contains("\"Status\" < 2", StringComparison.Ordinal));
        Assert.Contains(indexes, s => s.StartsWith("IX_OutboxDeliveries_Cleanup=", StringComparison.Ordinal));
        Assert.Contains(indexes, s => s.StartsWith("IX_InboxMessages_ProcessedAtUtc=", StringComparison.Ordinal));
        Assert.Contains(indexes, s => s.StartsWith("IX_SagaStates_Completed=", StringComparison.Ordinal) && s.Contains("\"CompletedAtUtc\" IS NOT NULL", StringComparison.Ordinal));
    }

    [Fact]
    public async Task Migration_NoPendingModelChanges()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        var services = new ServiceCollection();
        services.AddAsterPostgreSqlMessagingSchema(db.ConnectionString);
        await using var sp = services.BuildServiceProvider();
        await using var scope = sp.CreateAsyncScope();
        var ctx = scope.ServiceProvider.GetRequiredService<AsterPostgreSqlMessagingSchemaDbContext>();

        Assert.False(ctx.Database.HasPendingModelChanges());
    }

    [Fact]
    public async Task Migration_Idempotent()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: false);

        var services = new ServiceCollection();
        services.AddAsterPostgreSqlMessagingSchema(db.ConnectionString);
        await using var sp = services.BuildServiceProvider();

        await AsterPostgreSqlMessagingSchemaMigrator.MigrateAsync(sp);
        await AsterPostgreSqlMessagingSchemaMigrator.MigrateAsync(sp);

        var historyCount = await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"__EFMigrationsHistory\";");
        Assert.True(historyCount >= 1);
    }

    [Fact]
    public async Task Migration_NotApplied_StartFails_3501()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: false);
        var loggerProvider = new PgCapturingLoggerProvider();

        using var host = Host.CreateDefaultBuilder()
            .ConfigureLogging(b =>
            {
                b.ClearProviders();
                b.AddProvider(loggerProvider);
            })
            .ConfigureServices(services =>
            {
                services.AddDbContext<PgOrdersDbContext>(o => o.UseNpgsql(db.ConnectionString));
                services.AddAsterOutbox<PgOrdersDbContext>(o => o.DefaultTransport = "mem");
                services.AddAsterPostgreSqlOutboxStore(db.ConnectionString);
            })
            .Build();

        var ex = await Assert.ThrowsAsync<MessagingConfigurationException>(() => host.StartAsync());
        Assert.Contains("run AsterPostgreSqlMessagingSchemaMigrator", ex.Message, StringComparison.Ordinal);
        Assert.Contains(loggerProvider.Entries, e => e.EventId.Id == 3501 && e.Level == LogLevel.Error);
    }

    [Fact]
    public async Task Model_DialectMismatch_StartFails()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        // Outbox DbContext configured with legacy/SqlServer dialect must fail startup.
        using (var hostLegacyOutbox = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<PgLegacyDialectDbContext>(o => o.UseNpgsql(db.ConnectionString));
                services.AddAsterOutbox<PgLegacyDialectDbContext>(o => o.DefaultTransport = "mem");
                services.AddAsterPostgreSqlOutboxStore(db.ConnectionString);
            })
            .Build())
        {
            var ex = await Assert.ThrowsAsync<MessagingConfigurationException>(() => hostLegacyOutbox.StartAsync());
            Assert.Contains("configure entities with AsterStoreDialect.PostgreSql", ex.Message, StringComparison.Ordinal);
        }

        // Saga-only DbContext configured with legacy/SqlServer dialect must also fail startup (R10-10).
        using (var hostLegacySaga = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<PgLegacySagaOnlyDbContext>(o => o.UseNpgsql(db.ConnectionString));
                services.AddAsterSagaStore<PgLegacySagaOnlyDbContext>(o => o.Sagas.Add(typeof(TxSagaBridgeConsumer)));
                services.AddAsterPostgreSqlOutboxStore(db.ConnectionString);
            })
            .Build())
        {
            var ex = await Assert.ThrowsAsync<MessagingConfigurationException>(() => hostLegacySaga.StartAsync());
            Assert.Contains("configure entities with AsterStoreDialect.PostgreSql", ex.Message, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task DateTime_AllWritten_KindUtc()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        var services = new ServiceCollection();
        services.AddDbContext<PgOrdersDbContext>(o => o.UseNpgsql(db.ConnectionString));
        services.AddAsterOutbox<PgOrdersDbContext>(o => o.DefaultTransport = "mem");
        services.AddAsterSagaStore<PgOrdersDbContext>(o => o.Sagas.Add(typeof(TxSagaBridgeConsumer)));
        services.AddAsterPostgreSqlOutboxStore(db.ConnectionString);

        await using var sp = services.BuildServiceProvider();

        var deliveryId = Guid.NewGuid();
        var msgId = Guid.NewGuid();
        var nowUtc = new DateTime(2025, 6, 1, 12, 0, 0, DateTimeKind.Utc);
        await PostgreSqlConformanceDataHelper.SeedAsync(
            db.ConnectionString,
            [
                new OutboxSeed
                {
                    OutboxMessageId = msgId,
                    DeliveryId = deliveryId,
                    MessageId = $"utc-{Guid.NewGuid():N}",
                    NextAttemptAtUtc = nowUtc.AddSeconds(-5),
                    CreatedAtUtc = nowUtc.AddSeconds(-10),
                },
            ],
            CancellationToken.None);

        var store = sp.GetRequiredService<IOutboxStore>();
        var claimed = Assert.Single(await store.Claim(1, TimeSpan.FromMinutes(2), ["mem"]));
        Assert.Equal(TimeSpan.Zero, claimed.Envelope.CreatedAtUtc.Offset);

        Assert.True(await store.MarkPublished(claimed.DeliveryId, claimed.LeaseToken));
        var pubSnap = await PostgreSqlConformanceDataHelper.ReadDeliveryAsync(db.ConnectionString, deliveryId, CancellationToken.None);
        Assert.NotNull(pubSnap);
        Assert.Equal(DateTimeKind.Utc, pubSnap.NextAttemptAtUtc.Kind);
        Assert.Equal(DateTimeKind.Utc, pubSnap.PublishedAtUtc!.Value.Kind);

        await using var scope = sp.CreateAsyncScope();
        var sagaStore = scope.ServiceProvider.GetServices<ISagaStore>().Single();
        await sagaStore.Insert(
            new SagaInstance<TxSagaState>(
                "utc-saga",
                "corr-utc",
                "active",
                new TxSagaState { OrderNumber = "ORD-UTC" },
                completedAtUtc: new DateTimeOffset(2027, 6, 1, 12, 5, 0, TimeSpan.Zero),
                concurrencyToken: null),
            CancellationToken.None);

        var loaded = await sagaStore.Load<TxSagaState>("utc-saga", "corr-utc", CancellationToken.None);
        Assert.NotNull(loaded);
        Assert.Equal(TimeSpan.Zero, loaded.CompletedAtUtc!.Value.Offset);
    }

    [Fact]
    public async Task Statistics_NoSeqScan_After20kAnalyze()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await Seed20kDeliveriesAndVacuumAsync(db);

        await using var checkConn = new NpgsqlConnection(db.ConnectionString);
        await checkConn.OpenAsync();

        var queries = new[]
        {
            """
            EXPLAIN (FORMAT JSON)
            SELECT
                COUNT(*) FILTER (WHERE "Status" = 0),
                COUNT(*) FILTER (WHERE "Status" = 1)
            FROM "messaging"."OutboxDeliveries"
            WHERE "Status" < 2;
            """,
            """
            EXPLAIN (FORMAT JSON)
            SELECT COUNT(*)
            FROM "messaging"."OutboxDeliveries"
            WHERE "Status" = 3;
            """,
            """
            EXPLAIN (FORMAT JSON)
            SELECT "NextAttemptAtUtc"
            FROM "messaging"."OutboxDeliveries"
            WHERE "Status" < 2 AND "Status" = 0 AND "NextAttemptAtUtc" <= now()
            ORDER BY "NextAttemptAtUtc" ASC
            LIMIT 1;
            """,
        };

        foreach (var explainSql in queries)
        {
            await using var cmd = checkConn.CreateCommand();
            cmd.CommandText = explainSql;
            var jsonPlan = (string)(await cmd.ExecuteScalarAsync())!;
            AssertNoSeqScanOnTable(jsonPlan, "OutboxDeliveries");
        }

        await using var sp = PostgreSqlConformanceDataHelper.BuildStoreProvider(db.ConnectionString);
        var admin = sp.GetRequiredService<IOutboxAdmin>();
        var stats = await admin.GetStatistics();
        Assert.Equal(1_000, stats.Pending);
        Assert.Equal(1_000, stats.Leased);
        Assert.Equal(1_000, stats.DeadLettered);
        Assert.NotNull(stats.OldestPendingAge);
        Assert.True(stats.OldestPendingAge!.Value >= TimeSpan.FromSeconds(100));
    }

    [Fact]
    public async Task DatabaseTarget_Mismatch_FailsClosed_NoNamesInError()
    {
        await using var dbA = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await using var dbB = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        var connWithSentinelA = new NpgsqlConnectionStringBuilder(dbA.ConnectionString)
        {
            Password = SecretSentinel,
        }.ConnectionString;

        var connWithSentinelB = new NpgsqlConnectionStringBuilder(dbB.ConnectionString)
        {
            Password = SecretSentinel,
        }.ConnectionString;

        var loggerProvider = new PgCapturingLoggerProvider();

        using var host = Host.CreateDefaultBuilder()
            .ConfigureLogging(b =>
            {
                b.ClearProviders();
                b.AddProvider(loggerProvider);
            })
            .ConfigureServices(services =>
            {
                services.AddDbContext<PgOrdersDbContext>(o => o.UseNpgsql(connWithSentinelB));
                services.AddAsterOutbox<PgOrdersDbContext>(o => o.DefaultTransport = "mem");
                services.AddAsterPostgreSqlOutboxStore(dbA.ConnectionString);
            })
            .Build();

        var ex = await Assert.ThrowsAsync<MessagingConfigurationException>(() => host.StartAsync());
        Assert.Null(ex.InnerException);
        Assert.DoesNotContain(dbA.DatabaseName, ex.Message, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain(dbB.DatabaseName, ex.Message, StringComparison.OrdinalIgnoreCase);
        Assert.DoesNotContain(SecretSentinel, ex.Message, StringComparison.Ordinal);

        Assert.Contains(loggerProvider.Entries, e => e.EventId.Id == 3502 && e.Level == LogLevel.Error);
        foreach (var msg in loggerProvider.Messages)
        {
            Assert.DoesNotContain(dbA.DatabaseName, msg, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain(dbB.DatabaseName, msg, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain(SecretSentinel, msg, StringComparison.Ordinal);
        }

        _ = connWithSentinelA;
    }

    [Fact]
    public async Task ConflictRetry_40P01_RetriedThenFails()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: false);
        await db.ExecuteSqlAsync("""
            CREATE TABLE "DeadlockProbe" (
                "Id" integer PRIMARY KEY,
                "V" integer NOT NULL
            );
            INSERT INTO "DeadlockProbe" ("Id", "V") VALUES (1, 0), (2, 0);
            """);

        // 1. Genuine PG 40P01 is classified; 23505 and 55P03 are not.
        var deadlockEx = await ProvokeDeadlock40P01Async(db.ConnectionString, CancellationToken.None);
        Assert.Equal(PostgresErrorCodes.DeadlockDetected, deadlockEx.SqlState);
        Assert.True(PostgreSqlOutboxStore.IsTransientConflict(deadlockEx));
        Assert.True(PostgreSqlOutboxStore.IsTransientConflict(new InvalidOperationException("wrapped", deadlockEx)));

        var dupEx = await Assert.ThrowsAsync<PostgresException>(() =>
            db.ExecuteSqlAsync("INSERT INTO \"DeadlockProbe\" (\"Id\", \"V\") VALUES (1, 0);"));
        Assert.Equal(PostgresErrorCodes.UniqueViolation, dupEx.SqlState);
        Assert.False(PostgreSqlOutboxStore.IsTransientConflict(dupEx));

        var lockTimeoutEx = await ProvokeLockTimeout55P03Async(db.ConnectionString, CancellationToken.None);
        Assert.Equal(PostgresErrorCodes.LockNotAvailable, lockTimeoutEx.SqlState);
        Assert.False(PostgreSqlOutboxStore.IsTransientConflict(lockTimeoutEx));

        // 2. Retry wrapper recovers after a single genuine 40P01.
        var loggerProvider = new PgCapturingLoggerProvider();
        var logger = loggerProvider.CreateLogger("PGTest");
        var attemptsRecover = 0;
        var value = await PostgreSqlOutboxStore.ExecuteWithConflictRetry(
            async ct =>
            {
                attemptsRecover++;
                if (attemptsRecover == 1)
                {
                    throw await ProvokeDeadlock40P01Async(db.ConnectionString, ct);
                }

                await db.ExecuteSqlAsync("UPDATE \"DeadlockProbe\" SET \"V\" = \"V\" + 10 WHERE \"Id\" = 1;", ct);
                return 42;
            },
            logger,
            CancellationToken.None);

        Assert.Equal(42, value);
        Assert.Equal(2, attemptsRecover);
        Assert.Single(loggerProvider.Entries, e => e.EventId.Id == 3503 && e.Level == LogLevel.Warning);

        // 3. Exhausting 3 retries (4 total attempts) throws MessagingException with Data key & null InnerException.
        var exhaustLoggerProvider = new PgCapturingLoggerProvider();
        var exhaustLogger = exhaustLoggerProvider.CreateLogger("PGTest");
        var attemptsExhaust = 0;
        var exhaustedEx = await Assert.ThrowsAsync<MessagingException>(() =>
            PostgreSqlOutboxStore.ExecuteWithConflictRetry<int>(
                async ct =>
                {
                    attemptsExhaust++;
                    throw await ProvokeDeadlock40P01Async(db.ConnectionString, ct);
                },
                exhaustLogger,
                CancellationToken.None));

        Assert.Equal(4, attemptsExhaust);
        Assert.Null(exhaustedEx.InnerException);
        Assert.Equal(true, exhaustedEx.Data["Aster.Messaging.Persistence.DeadlockRetryExhausted"]);
        Assert.Equal(3, exhaustLoggerProvider.Entries.Count(e => e.EventId.Id == 3503 && e.Level == LogLevel.Warning));
    }

    [Fact]
    public async Task ConnectionString_IncludeErrorDetail_Forced_False()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true, includeErrorDetailFalse: false);
        var loggerProvider = new PgCapturingLoggerProvider();

        // Store input requests Include Error Detail=true AND DbContext omits Include Error Detail=false.
        var storeInput = new NpgsqlConnectionStringBuilder(db.ConnectionString)
        {
            IncludeErrorDetail = true,
        }.ConnectionString;

        using var host = Host.CreateDefaultBuilder()
            .ConfigureLogging(b =>
            {
                b.ClearProviders();
                b.AddProvider(loggerProvider);
            })
            .ConfigureServices(services =>
            {
                services.AddDbContext<PgOrdersDbContext>(o => o.UseNpgsql(db.ConnectionString));
                services.AddAsterOutbox<PgOrdersDbContext>(o => o.DefaultTransport = "mem");
                services.AddAsterPostgreSqlOutboxStore(storeInput);
            })
            .Build();

        await host.StartAsync();
        try
        {
            var warning3504 = loggerProvider.Entries.Where(e => e.EventId.Id == 3504 && e.Level == LogLevel.Warning).ToArray();
            Assert.NotEmpty(warning3504);

            // Normalized store connection must have Include Error Detail=false.
            var safe = PostgreSqlSchemaValidation.ValidateAndBuildStoreConnectionString(storeInput, disableEnlist: true, out var requested);
            Assert.True(requested);
            var parsed = new NpgsqlConnectionStringBuilder(safe);
            Assert.False(parsed.IncludeErrorDetail);
            Assert.False(parsed.Enlist);
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Theory]
    [InlineData("omit", true)]
    [InlineData("false", false)]
    [InlineData("no-space-false", false)]
    [InlineData("mixed-case-space-false", false)]
    [InlineData("true", true)]
    public async Task Validator_IncludeErrorDetail_DbContextVariants_Logs3504Accurately(string variant, bool expectWarning)
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true, includeErrorDetailFalse: false);
        var loggerProvider = new PgCapturingLoggerProvider();

        var storeBuilder = new NpgsqlConnectionStringBuilder(db.ConnectionString)
        {
            IncludeErrorDetail = false,
        };
        var storeConnStr = storeBuilder.ConnectionString;
        var password = storeBuilder.Password!;

        var baseNoKey = new NpgsqlConnectionStringBuilder(db.ConnectionString);
        baseNoKey.Remove("Include Error Detail");
        var rawBase = baseNoKey.ConnectionString;

        var dbContextConnStr = variant switch
        {
            "omit" => rawBase,
            "false" => $"{rawBase};Include Error Detail=false",
            "no-space-false" => $"{rawBase};IncludeErrorDetail=false",
            "mixed-case-space-false" => $"{rawBase}; include error detail = FALSE ",
            "true" => $"{rawBase};Include Error Detail=true",
            _ => throw new ArgumentOutOfRangeException(nameof(variant), variant, null),
        };

        using var host = Host.CreateDefaultBuilder()
            .ConfigureLogging(b =>
            {
                b.ClearProviders();
                b.AddProvider(loggerProvider);
            })
            .ConfigureServices(services =>
            {
                services.AddDbContext<PgOrdersDbContext>(o => o.UseNpgsql(dbContextConnStr));
                services.AddAsterOutbox<PgOrdersDbContext>(o => o.DefaultTransport = "mem");
                services.AddAsterPostgreSqlOutboxStore(storeConnStr);
            })
            .Build();

        await host.StartAsync();
        try
        {
            var warning3504 = loggerProvider.Entries
                .Where(e => e.EventId.Id == 3504 && e.Level == LogLevel.Warning)
                .ToArray();

            if (expectWarning)
            {
                var entry = Assert.Single(warning3504);
                Assert.Contains($"'{nameof(PgOrdersDbContext)}'", entry.Message, StringComparison.Ordinal);
                Assert.DoesNotContain("PostgreSqlOutboxStore", entry.Message, StringComparison.Ordinal);
            }
            else
            {
                Assert.Empty(warning3504);
            }

            foreach (var msg in loggerProvider.Messages)
            {
                Assert.DoesNotContain(password, msg, StringComparison.Ordinal);
            }
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task UniqueClassifier_23505_ByConstraint()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        await using var sp = PostgreSqlConformanceDataHelper.BuildStoreProvider(db.ConnectionString);
        var classifier = sp.GetRequiredService<IDbUniqueViolationClassifier>();

        var inbox = new InboxMessage
        {
            ConsumerName = "c1",
            TransportName = "mem",
            MessageId = $"u-{Guid.NewGuid():N}",
            MessageType = "evt",
            ProcessedAtUtc = DateTime.UtcNow,
        };

        var options = new DbContextOptionsBuilder<PgOrdersDbContext>().UseNpgsql(db.ConnectionString).Options;
        await using (var ctx1 = new PgOrdersDbContext(options))
        {
            ctx1.Set<InboxMessage>().Add(inbox);
            await ctx1.SaveChangesAsync();
        }

        await using (var ctx2 = new PgOrdersDbContext(options))
        {
            ctx2.Set<InboxMessage>().Add(new InboxMessage
            {
                ConsumerName = inbox.ConsumerName,
                TransportName = inbox.TransportName,
                MessageId = inbox.MessageId,
                MessageType = inbox.MessageType,
                ProcessedAtUtc = DateTime.UtcNow,
            });

            var dbUpdateEx = await Assert.ThrowsAsync<DbUpdateException>(() => ctx2.SaveChangesAsync());
            Assert.True(classifier.IsUniqueViolation(dbUpdateEx, "PK_InboxMessages"));
            Assert.False(classifier.IsUniqueViolation(dbUpdateEx, "UX_OutboxMessages_MessageId"));
        }
    }

    [Fact]
    public async Task LogPrivacy_PostgreSql_NoSentinel()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: false);

        var connWithSentinel = new NpgsqlConnectionStringBuilder(db.ConnectionString)
        {
            Password = SecretSentinel,
        }.ConnectionString;

        var loggerProvider = new PgCapturingLoggerProvider();

        using var host = Host.CreateDefaultBuilder()
            .ConfigureLogging(b =>
            {
                b.ClearProviders();
                b.AddProvider(loggerProvider);
                b.SetMinimumLevel(LogLevel.Trace);
            })
            .ConfigureServices(services =>
            {
                services.AddDbContext<PgOrdersDbContext>(o => o.UseNpgsql(connWithSentinel));
                services.AddAsterOutbox<PgOrdersDbContext>(o => o.DefaultTransport = "mem");
                services.AddAsterPostgreSqlOutboxStore(connWithSentinel);
            })
            .Build();

        var ex = await Assert.ThrowsAsync<MessagingConfigurationException>(() => host.StartAsync());
        Assert.DoesNotContain(SecretSentinel, ex.Message, StringComparison.Ordinal);

        foreach (var msg in loggerProvider.Messages)
        {
            Assert.DoesNotContain(SecretSentinel, msg, StringComparison.Ordinal);
        }
    }

    [Fact]
    public async Task PostgreSqlTestHooks_BeforeClaimCommit_CrashRollsBackLease()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        var seed = new OutboxSeed
        {
            MessageId = $"hook-{Guid.NewGuid():N}",
            TransportName = "mem",
            NextAttemptAtUtc = DateTime.UtcNow.AddSeconds(-5),
        };
        await PostgreSqlConformanceDataHelper.SeedAsync(db.ConnectionString, [seed], CancellationToken.None);

        var crashOnce = 0;
        var services = new ServiceCollection();
        services.AddSingleton(new PostgreSqlTestHooks
        {
            BeforeClaimCommit = () =>
            {
                if (Interlocked.Increment(ref crashOnce) == 1)
                {
                    throw new InvalidOperationException("Simulated crash before claim commit");
                }

                return Task.CompletedTask;
            },
        });
        services.AddAsterPostgreSqlOutboxStore(db.ConnectionString);

        await using var sp = services.BuildServiceProvider();
        var store = sp.GetRequiredService<IOutboxStore>();

        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            store.Claim(5, TimeSpan.FromMinutes(1), ["mem"]));

        var snapAfterCrash = await PostgreSqlConformanceDataHelper.ReadDeliveryAsync(db.ConnectionString, seed.DeliveryId, CancellationToken.None);
        Assert.NotNull(snapAfterCrash);
        Assert.Equal(OutboxDeliveryStatus.Pending, snapAfterCrash.Status);
        Assert.Equal(0, snapAfterCrash.AttemptCount);
        Assert.Null(snapAfterCrash.LeaseToken);

        var reclaimed = Assert.Single(await store.Claim(5, TimeSpan.FromMinutes(1), ["mem"]));
        Assert.Equal(seed.DeliveryId, reclaimed.DeliveryId);
        Assert.Equal(1, reclaimed.AttemptCount);
    }

    [Fact]
    public async Task Inbox_CheckFirst()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        var state = new CheckFirstState();

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<PgOrdersDbContext>(o => o.UseNpgsql(db.ConnectionString));
                services.AddSingleton(state);
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddConsumer<CheckFirstInboxConsumer>();
                    m.ConfigureEndpoint<CheckFirstInboxConsumer>(e => e.Name = "pg-checkfirst");
                });
                services.AddAsterConsumeMiddleware<CheckFirstOuterMiddleware>(ConsumeMiddlewarePosition.Outer);
                services.AddAsterPostgreSqlOutboxStore(db.ConnectionString);
                services.AddAsterInbox<PgOrdersDbContext>(o =>
                {
                    o.Consumers.Add(typeof(CheckFirstInboxConsumer));
                    o.DuplicateCheck = InboxDuplicateCheck.CheckFirst;
                });
            })
            .Build();

        await host.StartAsync();
        try
        {
            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
            var msgId = $"cf-{Guid.NewGuid():N}";
            await publisher.Publish(new PgOrderCreatedEvent(Guid.NewGuid(), "ORD-CF-1", 10m), new PublishOptions { MessageId = msgId });
            await state.FirstDone.Task.WaitAsync(TimeSpan.FromSeconds(10));

            await publisher.Publish(new PgOrderCreatedEvent(Guid.NewGuid(), "ORD-CF-1", 10m), new PublishOptions { MessageId = msgId });
            await state.SecondDone.Task.WaitAsync(TimeSpan.FromSeconds(10));

            Assert.Equal(1, state.Runs);
            Assert.Equal(1, await db.QueryScalarAsync<int>($"""
                SELECT COUNT(*) FROM "messaging"."InboxMessages" WHERE "MessageId" = '{msgId}';
                """));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task SagaWithInboxAndOutbox()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await db.EnsureBusinessTablesAsync();

        var coord = new TxSagaCoordinatorState { ShouldThrowInHandler = true };

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddDbContext<PgOrdersDbContext>(o => o.UseNpgsql(db.ConnectionString));
                services.AddSingleton(coord);
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddMessageContract<PgOrderConfirmedEvent>();
                    m.AddConsumer<TxSagaBridgeConsumer>();
                    m.ConfigureEndpoint<TxSagaBridgeConsumer>(e => e.Name = "pg-tx-saga");
                    m.AddDeadLetterObserver<TxSagaDeadLetterObserver>();
                });
                services.AddAsterOutbox<PgOrdersDbContext>(o => o.DefaultTransport = "mem");
                services.AddAsterInbox<PgOrdersDbContext>(o => o.Consumers.Add(typeof(TxSagaBridgeConsumer)));
                services.AddAsterSagaStore<PgOrdersDbContext>(o => o.Sagas.Add(typeof(TxSagaBridgeConsumer)));
                services.AddAsterPostgreSqlOutboxStore(db.ConnectionString);
            })
            .Build();

        await host.StartAsync();
        try
        {
            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
            var dlqAdmin = host.Services.GetRequiredService<IDeadLetterAdmin>();
            await publisher.Publish(new PgOrderCreatedEvent(Guid.NewGuid(), "ORD-PG-TX-1", 55m));
            await coord.DeadLettered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            while ((await dlqAdmin.Inspect("mem", "pg-tx-saga", 10)).Count == 0)
            {
                await Task.Delay(25);
            }

            Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"orders\".\"OrderRecords\";"));
            Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"InboxMessages\";"));
            Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxMessages\";"));
            Assert.Equal(0, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"SagaStates\";"));

            coord.ShouldThrowInHandler = false;
            await publisher.Publish(new PgOrderCreatedEvent(Guid.NewGuid(), "ORD-PG-TX-2", 77m));

            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(10);
            while (await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"SagaStates\";") == 0)
            {
                if (DateTime.UtcNow >= deadline)
                {
                    throw new TimeoutException("Timed out waiting for Saga+Inbox+Outbox transaction commit.");
                }

                await Task.Delay(25);
            }

            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"orders\".\"OrderRecords\";"));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"InboxMessages\";"));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxMessages\";"));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"OutboxDeliveries\";"));
            Assert.Equal(1, await db.QueryScalarAsync<int>("SELECT COUNT(*) FROM \"messaging\".\"SagaStates\";"));
        }
        finally
        {
            await host.StopAsync();
        }
    }

    [Fact]
    public async Task Store_EnlistFalse_AmbientTransactionScopeRollback()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);

        var seed = new OutboxSeed
        {
            MessageId = $"enlist-{Guid.NewGuid():N}",
            TransportName = "mem",
            NextAttemptAtUtc = DateTime.UtcNow.AddSeconds(-5),
        };
        await PostgreSqlConformanceDataHelper.SeedAsync(db.ConnectionString, [seed], CancellationToken.None);

        await using var sp = PostgreSqlConformanceDataHelper.BuildStoreProvider(db.ConnectionString);
        var store = sp.GetRequiredService<IOutboxStore>();

        using (var scope = new TransactionScope(TransactionScopeAsyncFlowOption.Enabled))
        {
            var claimed = Assert.Single(await store.Claim(1, TimeSpan.FromMinutes(2), ["mem"]));
            Assert.True(await store.MarkPublished(claimed.DeliveryId, claimed.LeaseToken));
            // Dispose without scope.Complete() -> ambient TransactionScope rolls back!
        }

        var snap = await PostgreSqlConformanceDataHelper.ReadDeliveryAsync(db.ConnectionString, seed.DeliveryId, CancellationToken.None);
        Assert.NotNull(snap);
        Assert.Equal(OutboxDeliveryStatus.Published, snap.Status);
    }

    [Fact]
    public async Task SagaStore_PostgreSql_VersionRotatesEachSave()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        var t0 = new DateTimeOffset(2028, 7, 1, 10, 0, 0, TimeSpan.Zero);
        var fakeTime = new FakeTimeProvider(t0);

        var services = new ServiceCollection();
        services.AddSingleton<TimeProvider>(fakeTime);
        services.AddDbContext<PgOrdersDbContext>(o => o.UseNpgsql(db.ConnectionString));
        services.AddAsterPostgreSqlOutboxStore(db.ConnectionString);
        services.AddAsterSagaStore<PgOrdersDbContext>(o => o.Sagas.Add(typeof(TxSagaBridgeConsumer)));

        await using var sp = services.BuildServiceProvider();

        byte[] v1;
        await using (var s1 = sp.CreateAsyncScope())
        {
            var sagaStore = s1.ServiceProvider.GetServices<ISagaStore>().Single();
            await sagaStore.Insert(
                new SagaInstance<TxSagaState>(
                    "pg-rotate-saga",
                    "corr-rot-1",
                    SagaStates.Initial,
                    new TxSagaState { OrderNumber = "ORD-R1", Created = false },
                    completedAtUtc: null,
                    concurrencyToken: null),
                CancellationToken.None);

            var loaded = await sagaStore.Load<TxSagaState>("pg-rotate-saga", "corr-rot-1", CancellationToken.None);
            Assert.NotNull(loaded);
            v1 = Assert.IsType<byte[]>(loaded.ConcurrencyToken);
            Assert.Equal(16, v1.Length);
        }

        byte[] v2;
        fakeTime.Advance(TimeSpan.FromSeconds(30));
        await using (var s2 = sp.CreateAsyncScope())
        {
            var sagaStore = s2.ServiceProvider.GetServices<ISagaStore>().Single();
            var loaded = await sagaStore.Load<TxSagaState>("pg-rotate-saga", "corr-rot-1", CancellationToken.None);
            Assert.NotNull(loaded);
            loaded.State = "step-2";
            loaded.Data.Created = true;
            await sagaStore.Update(loaded, CancellationToken.None);

            var reloaded = await sagaStore.Load<TxSagaState>("pg-rotate-saga", "corr-rot-1", CancellationToken.None);
            Assert.NotNull(reloaded);
            v2 = Assert.IsType<byte[]>(reloaded.ConcurrencyToken);
            Assert.Equal(16, v2.Length);
            Assert.False(v1.AsSpan().SequenceEqual(v2));
        }

        // Updating again with stale v1 must throw SagaConcurrencyException.
        await using (var s3 = sp.CreateAsyncScope())
        {
            var sagaStore = s3.ServiceProvider.GetServices<ISagaStore>().Single();
            var stale = new SagaInstance<TxSagaState>(
                "pg-rotate-saga",
                "corr-rot-1",
                SagaStates.Completed,
                new TxSagaState { OrderNumber = "ORD-R1", Created = true },
                completedAtUtc: fakeTime.GetUtcNow(),
                concurrencyToken: v1);

            await Assert.ThrowsAsync<SagaConcurrencyException>(() => sagaStore.Update(stale, CancellationToken.None));
        }

        // Updating with current v2 rotates to v3.
        fakeTime.Advance(TimeSpan.FromSeconds(30));
        await using (var s4 = sp.CreateAsyncScope())
        {
            var sagaStore = s4.ServiceProvider.GetServices<ISagaStore>().Single();
            var loaded = await sagaStore.Load<TxSagaState>("pg-rotate-saga", "corr-rot-1", CancellationToken.None);
            Assert.NotNull(loaded);
            loaded.State = SagaStates.Completed;
            loaded.CompletedAtUtc = fakeTime.GetUtcNow();
            await sagaStore.Update(loaded, CancellationToken.None);

            var finalLoaded = await sagaStore.Load<TxSagaState>("pg-rotate-saga", "corr-rot-1", CancellationToken.None);
            Assert.NotNull(finalLoaded);
            var v3 = Assert.IsType<byte[]>(finalLoaded.ConcurrencyToken);
            Assert.False(v2.AsSpan().SequenceEqual(v3));
            Assert.False(v1.AsSpan().SequenceEqual(v3));
        }
    }

    [Fact]
    public async Task CancelScheduled_MessageIdOver128Chars_WithMatchingPrefix_ReturnsFalseAndPreservesOriginal()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        var prefix128 = new string('p', 96) + Guid.NewGuid().ToString("N");
        Assert.Equal(128, prefix128.Length);

        var seed = new OutboxSeed
        {
            MessageId = prefix128,
            TransportName = "mem",
            Status = OutboxDeliveryStatus.Pending,
            NextAttemptAtUtc = DateTime.UtcNow.AddHours(1),
        };
        await PostgreSqlConformanceDataHelper.SeedAsync(db.ConnectionString, [seed], CancellationToken.None);

        await using var sp = PostgreSqlConformanceDataHelper.BuildStoreProvider(db.ConnectionString);
        var admin = sp.GetRequiredService<IOutboxAdmin>();

        var over128 = prefix128 + "x";
        Assert.Equal(129, over128.Length);
        Assert.False(await admin.CancelScheduled(over128));

        var preserved = await PostgreSqlConformanceDataHelper.ReadDeliveryAsync(db.ConnectionString, seed.DeliveryId, CancellationToken.None);
        Assert.NotNull(preserved);
        Assert.Equal(OutboxDeliveryStatus.Pending, preserved.Status);

        Assert.True(await admin.CancelScheduled(prefix128));
        Assert.Null(await PostgreSqlConformanceDataHelper.ReadDeliveryAsync(db.ConnectionString, seed.DeliveryId, CancellationToken.None));
    }

    [Fact]
    public async Task CancelScheduled_MessageWithoutDeliveries_ReturnsTrueAndDeletesMessage()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        var msgGuid = Guid.NewGuid();
        var messageKey = $"no-del-{Guid.NewGuid():N}";

        await using (var conn = new NpgsqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = """
                INSERT INTO "messaging"."OutboxMessages"
                    ("Id", "MessageId", "MessageType", "SchemaVersion", "ContentType", "Payload", "Headers", "CreatedAtUtc")
                VALUES
                    (@id, @msgId, 'evt.orphan', 1, 'application/json', '{}', '{}', now());
                """;
            cmd.Parameters.Add("@id", NpgsqlDbType.Uuid).Value = msgGuid;
            cmd.Parameters.Add("@msgId", NpgsqlDbType.Varchar, 128).Value = messageKey;
            await cmd.ExecuteNonQueryAsync();
        }

        await using var sp = PostgreSqlConformanceDataHelper.BuildStoreProvider(db.ConnectionString);
        var admin = sp.GetRequiredService<IOutboxAdmin>();

        Assert.True(await admin.CancelScheduled(messageKey));
        Assert.Equal(0, await db.QueryScalarAsync<int>($"""
            SELECT COUNT(*) FROM "messaging"."OutboxMessages" WHERE "MessageId" = '{messageKey}';
            """));
        Assert.False(await admin.CancelScheduled(messageKey));
    }

    [Fact]
    public async Task Reschedule_NegativeDelay_ClampsToZeroLikeSqlServer()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        var seed = new OutboxSeed
        {
            MessageId = $"neg-delay-{Guid.NewGuid():N}",
            TransportName = "mem",
            NextAttemptAtUtc = DateTime.UtcNow.AddSeconds(-5),
        };
        await PostgreSqlConformanceDataHelper.SeedAsync(db.ConnectionString, [seed], CancellationToken.None);

        await using var sp = PostgreSqlConformanceDataHelper.BuildStoreProvider(db.ConnectionString);
        var store = sp.GetRequiredService<IOutboxStore>();

        var first = Assert.Single(await store.Claim(1, TimeSpan.FromMinutes(1), ["mem"]));
        Assert.True(await store.Reschedule(first.DeliveryId, first.LeaseToken, TimeSpan.FromSeconds(-30), "neg-delay-err"));

        var snap = await PostgreSqlConformanceDataHelper.ReadDeliveryAsync(db.ConnectionString, seed.DeliveryId, CancellationToken.None);
        Assert.NotNull(snap);
        Assert.Equal(OutboxDeliveryStatus.Pending, snap.Status);
        Assert.Equal("neg-delay-err", snap.LastError);

        var second = Assert.Single(await store.Claim(1, TimeSpan.FromMinutes(1), ["mem"]));
        Assert.Equal(seed.DeliveryId, second.DeliveryId);
        Assert.Equal(2, second.AttemptCount);
    }

    [Fact]
    public async Task Claim_TransportNameOver128Chars_WithMatchingPrefix_ReturnsEmpty()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        var prefix128 = new string('t', 96) + Guid.NewGuid().ToString("N");
        Assert.Equal(128, prefix128.Length);

        var seed = new OutboxSeed
        {
            MessageId = $"tr-128-{Guid.NewGuid():N}",
            TransportName = prefix128,
            NextAttemptAtUtc = DateTime.UtcNow.AddSeconds(-5),
        };
        await PostgreSqlConformanceDataHelper.SeedAsync(db.ConnectionString, [seed], CancellationToken.None);

        await using var sp = PostgreSqlConformanceDataHelper.BuildStoreProvider(db.ConnectionString);
        var store = sp.GetRequiredService<IOutboxStore>();

        Assert.Empty(await store.Claim(10, TimeSpan.FromMinutes(1), [prefix128 + "x"]));
        var claimed = Assert.Single(await store.Claim(10, TimeSpan.FromMinutes(1), [prefix128]));
        Assert.Equal(seed.DeliveryId, claimed.DeliveryId);
    }

    [Fact]
    public async Task Claim_OrdinalTransport_UsesClaimIndex_After20kAnalyze()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        await Seed20kDeliveriesAndVacuumAsync(db);

        await using var conn = new NpgsqlConnection(db.ConnectionString);
        await conn.OpenAsync();
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            EXPLAIN (FORMAT JSON)
            SELECT d."Id", d."NextAttemptAtUtc" AS "SortNextAttemptAtUtc", d."CreatedAtUtc" AS "SortCreatedAtUtc", d."Sequence" AS "SortSequence"
            FROM "messaging"."OutboxDeliveries" d
            WHERE d."Status" < 2
              AND d."NextAttemptAtUtc" <= now()
              AND d."TransportName" = ANY(@transports)
            ORDER BY d."NextAttemptAtUtc" ASC, d."CreatedAtUtc" ASC, d."Sequence" ASC
            LIMIT @batchSize
            FOR UPDATE OF d SKIP LOCKED;
            """;
        cmd.Parameters.Add("@batchSize", NpgsqlDbType.Integer).Value = 50;
        cmd.Parameters.Add("@transports", NpgsqlDbType.Array | NpgsqlDbType.Varchar).Value = new[] { "mem" };

        var jsonPlan = (string)(await cmd.ExecuteScalarAsync())!;
        AssertNoSeqScanOnTable(jsonPlan, "OutboxDeliveries");
        Assert.Contains("IX_OutboxDeliveries_Claim", jsonPlan, StringComparison.Ordinal);
        Assert.DoesNotContain("\"Node Type\": \"Sort\"", jsonPlan, StringComparison.Ordinal);
    }

    [Fact]
    public async Task Claim_SkipsRowLockedByAnotherTransaction_WithoutBlocking()
    {
        await using var db = await fixture.CreateDatabaseAsync(migrateMessagingSchema: true);
        var now = DateTime.UtcNow;
        var d1 = new OutboxSeed
        {
            MessageId = $"skip-1-{Guid.NewGuid():N}",
            TransportName = "mem",
            NextAttemptAtUtc = now.AddSeconds(-30),
            CreatedAtUtc = now.AddSeconds(-60),
        };
        var d2 = new OutboxSeed
        {
            MessageId = $"skip-2-{Guid.NewGuid():N}",
            TransportName = "mem",
            NextAttemptAtUtc = now.AddSeconds(-20),
            CreatedAtUtc = now.AddSeconds(-60),
        };
        var d3 = new OutboxSeed
        {
            MessageId = $"skip-3-{Guid.NewGuid():N}",
            TransportName = "mem",
            NextAttemptAtUtc = now.AddSeconds(-10),
            CreatedAtUtc = now.AddSeconds(-60),
        };
        await PostgreSqlConformanceDataHelper.SeedAsync(db.ConnectionString, [d1, d2, d3], CancellationToken.None);

        await using var sp = PostgreSqlConformanceDataHelper.BuildStoreProvider(db.ConnectionString);
        var store = sp.GetRequiredService<IOutboxStore>();

        await using var holderConn = new NpgsqlConnection(db.ConnectionString);
        await holderConn.OpenAsync();
        await using var holderTx = await holderConn.BeginTransactionAsync();

        await using (var lockCmd = holderConn.CreateCommand())
        {
            lockCmd.Transaction = holderTx;
            lockCmd.CommandText = """
                SELECT "Id"
                FROM "messaging"."OutboxDeliveries"
                WHERE "Id" = @id
                FOR UPDATE;
                """;
            lockCmd.Parameters.Add("@id", NpgsqlDbType.Uuid).Value = d1.DeliveryId;
            var lockedId = await lockCmd.ExecuteScalarAsync();
            Assert.Equal(d1.DeliveryId, lockedId);
        }

        // Must skip locked d1 and return d2, d3 immediately (without SKIP LOCKED, FOR UPDATE blocks and times out).
        using var claimCts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
        var claimed = await store.Claim(10, TimeSpan.FromMinutes(1), ["mem"], claimCts.Token)
            .WaitAsync(TimeSpan.FromSeconds(2));

        Assert.Equal([d2.DeliveryId, d3.DeliveryId], claimed.Select(c => c.DeliveryId).ToArray());

        await holderTx.RollbackAsync();

        var remaining = Assert.Single(await store.Claim(10, TimeSpan.FromMinutes(1), ["mem"]));
        Assert.Equal(d1.DeliveryId, remaining.DeliveryId);
    }

    private static async Task Seed20kDeliveriesAndVacuumAsync(PostgreSqlTestDatabase db)
    {
        var parentId = Guid.NewGuid();
        await using (var conn = new NpgsqlConnection(db.ConnectionString))
        {
            await conn.OpenAsync();
            await using (var msgCmd = conn.CreateCommand())
            {
                msgCmd.CommandText = """
                    INSERT INTO "messaging"."OutboxMessages"
                        ("Id", "MessageId", "MessageType", "SchemaVersion", "ContentType", "Payload", "Headers", "CreatedAtUtc")
                    VALUES
                        (@id, @mid, 'stat.evt', 1, 'application/json', '{}', '{}', now());
                    """;
                msgCmd.Parameters.Add("@id", NpgsqlDbType.Uuid).Value = parentId;
                msgCmd.Parameters.Add("@mid", NpgsqlDbType.Varchar, 128).Value = $"stat-parent-{parentId:N}";
                await msgCmd.ExecuteNonQueryAsync();
            }

            var baseUtc = DateTime.UtcNow;
            await using var writer = await conn.BeginBinaryImportAsync("""
                COPY "messaging"."OutboxDeliveries"
                    ("Id", "OutboxMessageId", "TransportName", "Destination", "Status", "AttemptCount",
                     "NextAttemptAtUtc", "LeaseToken", "LeaseUntilUtc", "CreatedAtUtc", "PublishedAtUtc", "DeadLetteredAtUtc")
                FROM STDIN (FORMAT BINARY)
                """);

            for (var i = 0; i < 20_000; i++)
            {
                // Realistic operational distribution:
                // 17,000 Published (2), 1,000 Pending (0), 1,000 Leased (1), 1,000 DeadLettered (3)
                short status;
                DateTime nextAttempt;
                Guid? leaseToken = null;
                DateTime? leaseUntil = null;
                DateTime? publishedAt = null;
                DateTime? dlqAt = null;

                if (i < 17_000)
                {
                    status = 2;
                    nextAttempt = baseUtc.AddMinutes(-30);
                    publishedAt = baseUtc.AddMinutes(-30);
                }
                else if (i < 18_000)
                {
                    status = 0;
                    nextAttempt = i < 17_500 ? baseUtc.AddSeconds(-120) : baseUtc.AddHours(2);
                }
                else if (i < 19_000)
                {
                    status = 1;
                    nextAttempt = baseUtc.AddMinutes(5);
                    leaseToken = Guid.NewGuid();
                    leaseUntil = baseUtc.AddMinutes(5);
                }
                else
                {
                    status = 3;
                    nextAttempt = baseUtc.AddMinutes(-10);
                    dlqAt = baseUtc.AddMinutes(-10);
                }

                await writer.StartRowAsync();
                await writer.WriteAsync(Guid.NewGuid(), NpgsqlDbType.Uuid);
                await writer.WriteAsync(parentId, NpgsqlDbType.Uuid);
                await writer.WriteAsync("mem", NpgsqlDbType.Varchar);
                await writer.WriteAsync($"publish:stat.evt.{i}/v1", NpgsqlDbType.Varchar);
                await writer.WriteAsync(status, NpgsqlDbType.Smallint);
                await writer.WriteAsync(status == 2 ? 1 : 0, NpgsqlDbType.Integer);
                await writer.WriteAsync(nextAttempt, NpgsqlDbType.TimestampTz);
                if (leaseToken.HasValue)
                {
                    await writer.WriteAsync(leaseToken.Value, NpgsqlDbType.Uuid);
                }
                else
                {
                    await writer.WriteNullAsync();
                }

                if (leaseUntil.HasValue)
                {
                    await writer.WriteAsync(leaseUntil.Value, NpgsqlDbType.TimestampTz);
                }
                else
                {
                    await writer.WriteNullAsync();
                }

                await writer.WriteAsync(baseUtc.AddMinutes(-60), NpgsqlDbType.TimestampTz);
                if (publishedAt.HasValue)
                {
                    await writer.WriteAsync(publishedAt.Value, NpgsqlDbType.TimestampTz);
                }
                else
                {
                    await writer.WriteNullAsync();
                }

                if (dlqAt.HasValue)
                {
                    await writer.WriteAsync(dlqAt.Value, NpgsqlDbType.TimestampTz);
                }
                else
                {
                    await writer.WriteNullAsync();
                }
            }

            await writer.CompleteAsync();
        }

        await db.ExecuteSqlAsync("VACUUM ANALYZE \"messaging\".\"OutboxDeliveries\";");
    }

    private static async Task<PostgresException> ProvokeDeadlock40P01Async(string connectionString, CancellationToken ct)
    {
        using var holderBarrier = new Barrier(2);
        using var lockWaitBarrier = new Barrier(2);

        async Task<PostgresException?> RunSessionAsync(int firstId, int secondId)
        {
            await using var conn = new NpgsqlConnection(connectionString);
            await conn.OpenAsync(ct);
            await using var tx = await conn.BeginTransactionAsync(ct);

            await using (var cfg = conn.CreateCommand())
            {
                cfg.Transaction = tx;
                cfg.CommandText = "SET LOCAL deadlock_timeout = '50ms';";
                await cfg.ExecuteNonQueryAsync(ct);
            }

            await using (var lock1 = conn.CreateCommand())
            {
                lock1.Transaction = tx;
                lock1.CommandText = $"UPDATE \"DeadlockProbe\" SET \"V\" = \"V\" + 1 WHERE \"Id\" = {firstId};";
                await lock1.ExecuteNonQueryAsync(ct);
            }

            holderBarrier.SignalAndWait(ct);
            lockWaitBarrier.SignalAndWait(ct);

            try
            {
                await using var lock2 = conn.CreateCommand();
                lock2.Transaction = tx;
                lock2.CommandText = $"UPDATE \"DeadlockProbe\" SET \"V\" = \"V\" + 1 WHERE \"Id\" = {secondId};";
                await lock2.ExecuteNonQueryAsync(ct);
                await tx.CommitAsync(ct);
                return null;
            }
            catch (PostgresException ex) when (ex.SqlState == PostgresErrorCodes.DeadlockDetected)
            {
                return ex;
            }
        }

        var t1 = Task.Run(() => RunSessionAsync(1, 2), ct);
        var t2 = Task.Run(() => RunSessionAsync(2, 1), ct);
        var results = await Task.WhenAll(t1, t2);
        return results.First(r => r is not null)!;
    }

    private static async Task<PostgresException> ProvokeLockTimeout55P03Async(string connectionString, CancellationToken ct)
    {
        await using var holder = new NpgsqlConnection(connectionString);
        await holder.OpenAsync(ct);
        await using var holderTx = await holder.BeginTransactionAsync(ct);

        await using (var holdCmd = holder.CreateCommand())
        {
            holdCmd.Transaction = holderTx;
            holdCmd.CommandText = "SELECT \"V\" FROM \"DeadlockProbe\" WHERE \"Id\" = 1 FOR UPDATE;";
            await holdCmd.ExecuteScalarAsync(ct);
        }

        await using var waiter = new NpgsqlConnection(connectionString);
        await waiter.OpenAsync(ct);
        await using var waiterTx = await waiter.BeginTransactionAsync(ct);
        await using (var cfg = waiter.CreateCommand())
        {
            cfg.Transaction = waiterTx;
            cfg.CommandText = "SET LOCAL lock_timeout = '50ms';";
            await cfg.ExecuteNonQueryAsync(ct);
        }

        await using var waitCmd = waiter.CreateCommand();
        waitCmd.Transaction = waiterTx;
        waitCmd.CommandText = "SELECT \"V\" FROM \"DeadlockProbe\" WHERE \"Id\" = 1 FOR UPDATE;";
        return await Assert.ThrowsAsync<PostgresException>(() => waitCmd.ExecuteScalarAsync(ct));
    }

    private static void AssertNoSeqScanOnTable(string jsonPlan, string relationName)
    {
        using var doc = JsonDocument.Parse(jsonPlan);
        VisitPlan(doc.RootElement, relationName);

        static void VisitPlan(JsonElement element, string table)
        {
            if (element.ValueKind == JsonValueKind.Array)
            {
                foreach (var item in element.EnumerateArray())
                {
                    VisitPlan(item, table);
                }

                return;
            }

            if (element.ValueKind != JsonValueKind.Object)
            {
                return;
            }

            if (element.TryGetProperty("Plan", out var rootPlan))
            {
                VisitPlan(rootPlan, table);
            }

            if (element.TryGetProperty("Node Type", out var nodeTypeProp)
                && element.TryGetProperty("Relation Name", out var relProp)
                && string.Equals(nodeTypeProp.GetString(), "Seq Scan", StringComparison.Ordinal)
                && string.Equals(relProp.GetString(), table, StringComparison.Ordinal))
            {
                Assert.Fail($"Unexpected Seq Scan on table '{table}' in plan: {element}");
            }

            if (element.TryGetProperty("Plans", out var subPlans) && subPlans.ValueKind == JsonValueKind.Array)
            {
                foreach (var child in subPlans.EnumerateArray())
                {
                    VisitPlan(child, table);
                }
            }
        }
    }

    private static async Task<List<string>> QueryStringsAsync(NpgsqlConnection conn, string sql)
    {
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        await using var reader = await cmd.ExecuteReaderAsync();
        var list = new List<string>();
        while (await reader.ReadAsync())
        {
            list.Add(reader.GetString(0));
        }

        return list;
    }

    private static async Task<Dictionary<(string Table, string Column), (string Type, int? MaxLen, string Nullable)>> QueryColumnsAsync(
        NpgsqlConnection conn,
        string schema)
    {
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = """
            SELECT table_name, column_name, data_type, character_maximum_length, is_nullable
            FROM information_schema.columns
            WHERE table_schema = @schema;
            """;
        cmd.Parameters.Add("@schema", NpgsqlDbType.Varchar, 63).Value = schema;

        await using var reader = await cmd.ExecuteReaderAsync();
        var result = new Dictionary<(string Table, string Column), (string Type, int? MaxLen, string Nullable)>();
        while (await reader.ReadAsync())
        {
            result[(reader.GetString(0), reader.GetString(1))] = (
                reader.GetString(2),
                reader.IsDBNull(3) ? null : reader.GetInt32(3),
                reader.GetString(4));
        }

        return result;
    }

    private static void AssertCol(
        Dictionary<(string Table, string Column), (string Type, int? MaxLen, string Nullable)> columns,
        string table,
        string column,
        string expectedType,
        int? expectedMaxLen,
        string expectedNullable)
    {
        Assert.True(columns.TryGetValue((table, column), out var info), $"Missing column {table}.{column}");
        Assert.Equal(expectedType, info.Type);
        Assert.Equal(expectedMaxLen, info.MaxLen);
        Assert.Equal(expectedNullable, info.Nullable);
    }
}
