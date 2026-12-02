using System.Diagnostics;
using System.Globalization;
using Aster.LoadHarness.Reporting;
using Aster.Messaging;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.PostgreSql;
using DotNet.Testcontainers.Containers;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;
using NpgsqlTypes;
using Testcontainers.PostgreSql;

namespace Aster.LoadHarness.Scenarios.PostgreSql;

/// <summary>
/// Ephemeral PostgreSQL database lifecycle, EF Core context, container builder, and SQL verification helpers
/// for PostgreSQL load scenarios.
/// </summary>
public sealed class PostgreSqlLoadDatabase : IAsyncDisposable
{
    public const string PostgreSqlImage = "postgres:17-alpine";
    private const string PostgreSqlPassword = "AsterLoad!Pg2026";

    private readonly string _adminConnectionString;

    private PostgreSqlLoadDatabase(string databaseName, string connectionString, string adminConnectionString)
    {
        DatabaseName = databaseName;
        ConnectionString = connectionString;
        _adminConnectionString = adminConnectionString;
    }

    public string DatabaseName { get; }

    public string ConnectionString { get; }

    public static PostgreSqlContainer BuildPostgreSqlContainer()
    {
        var builder = new PostgreSqlBuilder(PostgreSqlImage)
            .WithUsername("postgres")
            .WithPassword(PostgreSqlPassword)
            .WithDatabase("postgres");
        return LoadRunContext.ApplyContainerLimits<PostgreSqlBuilder, PostgreSqlContainer, PostgreSqlConfiguration>(builder)
            .Build();
    }

    public static async Task<PostgreSqlLoadDatabase> CreateAsync(
        string adminConnectionString,
        int minPoolSize,
        CancellationToken cancellationToken)
    {
        var adminCsb = new NpgsqlConnectionStringBuilder(adminConnectionString)
        {
            IncludeErrorDetail = false,
            Timeout = 30,
        };
        await WaitForReadyAsync(adminCsb.ConnectionString, cancellationToken).ConfigureAwait(false);

        var dbName = $"aster_load_{Guid.NewGuid():N}";
        await using (var adminConn = new NpgsqlConnection(adminCsb.ConnectionString))
        {
            await adminConn.OpenAsync(cancellationToken).ConfigureAwait(false);
            await using var cmd = adminConn.CreateCommand();
            cmd.CommandText = $"CREATE DATABASE \"{dbName}\";";
            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        var dbCsb = new NpgsqlConnectionStringBuilder(adminConnectionString)
        {
            Database = dbName,
            MaxPoolSize = Math.Max(128, minPoolSize),
            IncludeErrorDetail = false,
            Timeout = 30,
        };
        var dbConnStr = dbCsb.ConnectionString;

        var schemaServices = new ServiceCollection();
        schemaServices.AddAsterPostgreSqlMessagingSchema(dbConnStr);
        await using (var sp = schemaServices.BuildServiceProvider())
        {
            await AsterPostgreSqlMessagingSchemaMigrator.MigrateAsync(sp, cancellationToken).ConfigureAwait(false);
        }

        await using (var conn = new NpgsqlConnection(dbConnStr))
        {
            await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = """
                CREATE SCHEMA IF NOT EXISTS "orders";
                CREATE TABLE IF NOT EXISTS "orders"."LoadOrders" (
                    "Id" uuid NOT NULL CONSTRAINT "PK_LoadOrders" PRIMARY KEY,
                    "OrderNumber" varchar(128) NOT NULL,
                    "Amount" numeric(18,2) NOT NULL
                );
                """;
            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        return new PostgreSqlLoadDatabase(dbName, dbConnStr, adminCsb.ConnectionString);
    }

    public async Task<long> QueryCountAsync(string sql, CancellationToken cancellationToken)
    {
        await using var conn = new NpgsqlConnection(ConnectionString);
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = sql;
        cmd.CommandTimeout = 60;
        var scalar = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return scalar is null or DBNull
            ? 0L
            : Convert.ToInt64(scalar, CultureInfo.InvariantCulture);
    }

    public async Task<long> QueryCountByPrefixAsync(string sqlWithPrefixParam, string prefix, CancellationToken cancellationToken)
    {
        await using var conn = new NpgsqlConnection(ConnectionString);
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = sqlWithPrefixParam;
        cmd.CommandTimeout = 60;
        cmd.Parameters.Add("@prefix", NpgsqlDbType.Varchar, 128).Value = prefix;
        var scalar = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return scalar is null or DBNull
            ? 0L
            : Convert.ToInt64(scalar, CultureInfo.InvariantCulture);
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            NpgsqlConnection.ClearAllPools();
            await using var conn = new NpgsqlConnection(_adminConnectionString);
            await conn.OpenAsync(CancellationToken.None).ConfigureAwait(false);

            await using var termCmd = conn.CreateCommand();
            termCmd.CommandText = """
                SELECT pg_terminate_backend(pid)
                FROM pg_stat_activity
                WHERE datname = @db AND pid <> pg_backend_pid();
                """;
            termCmd.Parameters.Add("@db", NpgsqlDbType.Varchar, 63).Value = DatabaseName;
            await termCmd.ExecuteNonQueryAsync(CancellationToken.None).ConfigureAwait(false);

            await using var dropCmd = conn.CreateCommand();
            dropCmd.CommandText = $"DROP DATABASE IF EXISTS \"{DatabaseName}\";";
            await dropCmd.ExecuteNonQueryAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch
        {
            // Best-effort cleanup during container teardown.
        }
    }

    private static async Task WaitForReadyAsync(string connectionString, CancellationToken cancellationToken)
    {
        using var timeoutCts = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCts.Token);

        while (true)
        {
            linkedCts.Token.ThrowIfCancellationRequested();
            try
            {
                await using var conn = new NpgsqlConnection(connectionString);
                await conn.OpenAsync(linkedCts.Token).ConfigureAwait(false);
                await using var cmd = conn.CreateCommand();
                cmd.CommandText = "SELECT 1;";
                _ = await cmd.ExecuteScalarAsync(linkedCts.Token).ConfigureAwait(false);
                return;
            }
            catch (PostgresException) when (!linkedCts.Token.IsCancellationRequested)
            {
                await Task.Delay(200, linkedCts.Token).ConfigureAwait(false);
            }
            catch (NpgsqlException) when (!linkedCts.Token.IsCancellationRequested)
            {
                await Task.Delay(200, linkedCts.Token).ConfigureAwait(false);
            }
        }
    }
}

public sealed class PgLoadOrderEntity
{
    public Guid Id { get; set; }
    public string OrderNumber { get; set; } = string.Empty;
    public decimal Amount { get; set; }
}

public sealed class PgLoadOrdersDbContext(DbContextOptions<PgLoadOrdersDbContext> options) : DbContext(options)
{
    public DbSet<PgLoadOrderEntity> Orders => Set<PgLoadOrderEntity>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<PgLoadOrderEntity>(e =>
        {
            e.ToTable("LoadOrders", "orders");
            e.HasKey(x => x.Id);
            e.Property(x => x.OrderNumber).HasColumnType("varchar(128)").HasMaxLength(128).IsRequired();
            e.Property(x => x.Amount).HasColumnType("numeric(18,2)");
        });

        modelBuilder.ConfigureAsterOutboxEntities(AsterStoreDialect.PostgreSql, excludeFromMigrations: true);
    }
}

internal static class PostgreSqlOutboxDrainHelper
{
    private const int SeedRowsPerTransaction = 1_000;

    public static async Task SeedOutboxAsync(
        IServiceProvider services,
        long messageCount,
        string runId,
        string padding,
        Func<long, string?>? partitionKeySelector,
        CancellationToken cancellationToken)
    {
        long nextSeq = 0;
        while (nextSeq < messageCount)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var txBatch = (int)Math.Min(SeedRowsPerTransaction, messageCount - nextSeq);

            await using var scope = services.CreateAsyncScope();
            var db = scope.ServiceProvider.GetRequiredService<PgLoadOrdersDbContext>();
            var outbox = scope.ServiceProvider.GetRequiredService<IOutboxPublisher<PgLoadOrdersDbContext>>();

            for (var i = 0; i < txBatch; i++)
            {
                var seq = nextSeq + i;
                var msg = LoadPayloadHelper.CreateMessage(runId, seq, padding);
                var key = string.Create(CultureInfo.InvariantCulture, $"{runId}:{seq}");

                db.Orders.Add(new PgLoadOrderEntity
                {
                    Id = Guid.NewGuid(),
                    OrderNumber = key,
                    Amount = 100.00m + (seq % 100),
                });

                await outbox.EnqueueAsync(
                    db,
                    msg,
                    new OutboxPublishOptions
                    {
                        MessageId = key,
                        PartitionKey = partitionKeySelector?.Invoke(seq),
                    },
                    cancellationToken).ConfigureAwait(false);
            }

            await db.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
            nextSeq += txBatch;
        }
    }

    public static async Task<LoadRunResult> RunDrainAsync(
        string scenarioId,
        LoadOptions options,
        LoadRunContext context,
        IContainer brokerContainer,
        string brokerImageTag,
        string transportName,
        Action<AsterMessagingBuilder> configureTransport,
        Func<long, string?>? partitionKeySelector,
        CancellationToken cancellationToken)
    {
        var pgContainer = PostgreSqlLoadDatabase.BuildPostgreSqlContainer();
        context.RegisterForDisposal(pgContainer);
        context.RegisterForDisposal(brokerContainer);

        PostgreSqlLoadDatabase? db = null;
        ServiceProvider? warmupProvider = null;
        ServiceProvider? drainProvider = null;

        try
        {
            await Task.WhenAll(
                pgContainer.StartAsync(cancellationToken),
                brokerContainer.StartAsync(cancellationToken)).ConfigureAwait(false);

            var poolTarget = Math.Max(128, options.OutboxConcurrency + options.ConsumerConcurrency + 32);
            db = await PostgreSqlLoadDatabase.CreateAsync(pgContainer.GetConnectionString(), poolTarget, cancellationToken)
                .ConfigureAwait(false);

            var pgImage = await LoadContainerHelpers.ResolveImageWithDigestAsync(
                PostgreSqlLoadDatabase.PostgreSqlImage,
                cancellationToken).ConfigureAwait(false);
            var brokerImage = await LoadContainerHelpers.ResolveImageWithDigestAsync(
                brokerImageTag,
                cancellationToken).ConfigureAwait(false);
            var combinedImage = $"{pgImage}; {brokerImage}";

            var padding = LoadPayloadHelper.CreatePadding(options.PayloadBytes);

            if (options.Warmup > 0)
            {
                var warmupRouter = new LoadTrackerRouter();
                var warmupRunId = $"w-{Guid.NewGuid():N}";
                var warmupTracker = new LoadCorrectnessTracker(options.Warmup);
                warmupRouter.Register(warmupRunId, warmupTracker);

                warmupProvider = BuildDrainProvider(
                    db.ConnectionString,
                    transportName,
                    $"load-pg-warmup-{Guid.NewGuid():N}",
                    options,
                    warmupRouter,
                    configureTransport);

                await LoadScenarioExecution.StartHostedServicesAsync(warmupProvider, includeOutboxDispatcher: true, cancellationToken)
                    .ConfigureAwait(false);

                await SeedOutboxAsync(warmupProvider, options.Warmup, warmupRunId, padding, partitionKeySelector, cancellationToken)
                    .ConfigureAwait(false);
                await warmupTracker.AllUniqueReceivedTask.WaitAsync(cancellationToken).ConfigureAwait(false);
                await WaitForAllDeliveriesPublishedAsync(db, options.Warmup, cancellationToken).ConfigureAwait(false);

                await LoadScenarioExecution.StopHostedServicesQuietlyAsync(warmupProvider).ConfigureAwait(false);
                await LoadContainerHelpers.DisposeQuietlyAsync(warmupProvider).ConfigureAwait(false);
                warmupProvider = null;
            }

            var drainRouter = new LoadTrackerRouter();
            var measuredRunId = $"m-{Guid.NewGuid():N}";
            var tracker = new LoadCorrectnessTracker(options.Messages);
            drainRouter.Register(measuredRunId, tracker);

            drainProvider = BuildDrainProvider(
                db.ConnectionString,
                transportName,
                $"load-pg-drain-{Guid.NewGuid():N}",
                options,
                drainRouter,
                configureTransport);

            await LoadScenarioExecution.StartHostedServicesAsync(drainProvider, includeOutboxDispatcher: false, cancellationToken)
                .ConfigureAwait(false);

            var seedSw = Stopwatch.StartNew();
            Console.WriteLine($"[outbox] seeding {options.Messages} messages for {scenarioId}...");
            await SeedOutboxAsync(drainProvider, options.Messages, measuredRunId, padding, partitionKeySelector, cancellationToken)
                .ConfigureAwait(false);
            seedSw.Stop();
            Console.WriteLine($"[outbox] seed done ({options.Messages} messages in {seedSw.Elapsed.TotalSeconds:F2}s); drain start");

            var totalExpectedPublished = options.Warmup + options.Messages;
            context.SetActiveTracker(tracker, options.Messages, combinedImage);
            var (delta, drainMessagesPerSecond) = await LoadRunContext.MeasureDrainPhaseAsync(
                options.Messages,
                async () =>
                {
                    await LoadScenarioExecution.StartOutboxDispatcherAsync(drainProvider, cancellationToken).ConfigureAwait(false);
                    await tracker.AllUniqueReceivedTask.WaitAsync(cancellationToken).ConfigureAwait(false);
                    await WaitForAllDeliveriesPublishedAsync(db, totalExpectedPublished, cancellationToken).ConfigureAwait(false);
                }).ConfigureAwait(false);
            context.ClearActiveTracker();
            Console.WriteLine($"[outbox] drain done ({options.Messages} messages in {delta.ElapsedSeconds:F2}s, {drainMessagesPerSecond:F1} msg/s)");
            var latency = tracker.GetLatencySummaryMs();

            var publishedRows = await db.QueryCountByPrefixAsync(
                """
                SELECT COUNT(*)
                FROM "messaging"."OutboxDeliveries" d
                INNER JOIN "messaging"."OutboxMessages" m ON m."Id" = d."OutboxMessageId"
                WHERE d."Status" = 2 AND m."MessageId" LIKE @prefix;
                """,
                $"{measuredRunId}:%",
                cancellationToken).ConfigureAwait(false);

            var extraOk = publishedRows == options.Messages;
            var extraReason = extraOk
                ? null
                : $"Expected {options.Messages} published OutboxDeliveries for run, found {publishedRows}.";

            var result = LoadCorrectnessTracker.EvaluateResult(
                scenarioId,
                1,
                options.Messages,
                tracker.UniqueReceived,
                tracker.DuplicateDeliveries,
                delta,
                latency,
                combinedImage,
                extraOk,
                extraReason);
            return result with { DrainMessagesPerSecond = result.Passed ? drainMessagesPerSecond : null };
        }
        finally
        {
            await LoadScenarioExecution.StopHostedServicesQuietlyAsync(warmupProvider).ConfigureAwait(false);
            await LoadContainerHelpers.DisposeQuietlyAsync(warmupProvider).ConfigureAwait(false);

            await LoadScenarioExecution.StopHostedServicesQuietlyAsync(drainProvider).ConfigureAwait(false);
            await LoadContainerHelpers.DisposeQuietlyAsync(drainProvider).ConfigureAwait(false);

            await LoadContainerHelpers.DisposeQuietlyAsync(db).ConfigureAwait(false);
            await LoadContainerHelpers.DisposeQuietlyAsync(brokerContainer).ConfigureAwait(false);
            await LoadContainerHelpers.DisposeQuietlyAsync(pgContainer).ConfigureAwait(false);
        }
    }

    private static ServiceProvider BuildDrainProvider(
        string dbConnectionString,
        string transportName,
        string endpointName,
        LoadOptions options,
        LoadTrackerRouter router,
        Action<AsterMessagingBuilder> configureTransport)
    {
        var services = new ServiceCollection();
        services.AddSingleton(router);
        services.AddDbContext<PgLoadOrdersDbContext>(o => o.UseNpgsql(dbConnectionString));
        services.AddAsterMessaging(m =>
        {
            configureTransport(m);
            m.AddConsumer<LoadTestConsumer>();
            m.ConfigureEndpoint<LoadTestConsumer>(e =>
            {
                e.Name = endpointName;
                e.Transport = transportName;
                e.ConcurrentMessageLimit = options.ConsumerConcurrency;
                if (!string.Equals(transportName, "kafka", StringComparison.OrdinalIgnoreCase))
                {
                    e.PrefetchCount = options.Prefetch;
                }
            });
        });
        services.AddAsterOutbox<PgLoadOrdersDbContext>(o => o.DefaultTransport = transportName);
        services.AddAsterPostgreSqlOutboxStore(dbConnectionString);
        services.AddAsterOutboxDispatcher(o =>
        {
            o.BatchSize = options.OutboxBatch;
            o.MaxPublishConcurrency = options.OutboxConcurrency;
            o.PollInterval = TimeSpan.FromMilliseconds(20);
            o.LeaseDuration = TimeSpan.FromSeconds(60);
            o.PublishTimeout = TimeSpan.FromSeconds(10);
            o.StatisticsInterval = TimeSpan.Zero;
        });

        return services.BuildServiceProvider();
    }

    private static Task WaitForAllDeliveriesPublishedAsync(
        PostgreSqlLoadDatabase db,
        long expectedPublishedCount,
        CancellationToken cancellationToken) =>
        LoadContainerHelpers.WaitUntilAsync(
            async () =>
            {
                var count = await db.QueryCountAsync(
                    "SELECT COUNT(*) FROM \"messaging\".\"OutboxDeliveries\" WHERE \"Status\" = 2;",
                    cancellationToken).ConfigureAwait(false);
                return count >= expectedPublishedCount;
            },
            TimeSpan.FromMinutes(2),
            $"Timed out waiting for {expectedPublishedCount} OutboxDeliveries to reach Status = 2.",
            cancellationToken);
}
