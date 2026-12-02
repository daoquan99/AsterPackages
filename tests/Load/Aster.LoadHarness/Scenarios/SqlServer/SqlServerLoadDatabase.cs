using System.Data;
using System.Diagnostics;
using System.Globalization;
using Aster.LoadHarness.Reporting;
using Aster.Messaging;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using DotNet.Testcontainers.Containers;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.LoadHarness.Scenarios.SqlServer;

/// <summary>
/// Ephemeral database lifecycle, EF Core contexts, and SQL verification helpers for SQL Server load scenarios.
/// </summary>
public sealed class SqlServerLoadDatabase : IAsyncDisposable
{
    private readonly string _masterConnectionString;

    private SqlServerLoadDatabase(string databaseName, string connectionString, string masterConnectionString)
    {
        DatabaseName = databaseName;
        ConnectionString = connectionString;
        _masterConnectionString = masterConnectionString;
    }

    public string DatabaseName { get; }

    public string ConnectionString { get; }

    public static async Task<SqlServerLoadDatabase> CreateAsync(
        string masterConnectionString,
        int minPoolSize,
        CancellationToken cancellationToken)
    {
        var masterCsb = new SqlConnectionStringBuilder(masterConnectionString)
        {
            ConnectTimeout = 30,
        };
        await WaitForSqlReadyAsync(masterCsb.ConnectionString, cancellationToken).ConfigureAwait(false);

        var dbName = $"aster_load_{Guid.NewGuid():N}";
        await using (var masterConn = new SqlConnection(masterCsb.ConnectionString))
        {
            await masterConn.OpenAsync(cancellationToken).ConfigureAwait(false);
            await using var cmd = masterConn.CreateCommand();
            cmd.CommandText = $"CREATE DATABASE [{dbName}];";
            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        var dbCsb = new SqlConnectionStringBuilder(masterConnectionString)
        {
            InitialCatalog = dbName,
            MaxPoolSize = Math.Max(128, minPoolSize),
            ConnectTimeout = 30,
        };
        var dbConnStr = dbCsb.ConnectionString;

        var schemaServices = new ServiceCollection();
        schemaServices.AddAsterMessagingSchema(dbConnStr);
        await using (var sp = schemaServices.BuildServiceProvider())
        {
            await AsterMessagingSchemaMigrator.MigrateAsync(sp, cancellationToken).ConfigureAwait(false);
        }

        await using (var conn = new SqlConnection(dbConnStr))
        {
            await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = """
                IF SCHEMA_ID(N'orders') IS NULL EXEC(N'CREATE SCHEMA [orders]');
                IF OBJECT_ID(N'[orders].[LoadOrders]', N'U') IS NULL
                CREATE TABLE [orders].[LoadOrders] (
                    [Id] uniqueidentifier NOT NULL CONSTRAINT [PK_LoadOrders] PRIMARY KEY,
                    [OrderNumber] nvarchar(128) NOT NULL,
                    [Amount] decimal(18,2) NOT NULL
                );

                IF OBJECT_ID(N'[orders].[LoadInboxEntries]', N'U') IS NULL
                CREATE TABLE [orders].[LoadInboxEntries] (
                    [Id] uniqueidentifier NOT NULL CONSTRAINT [PK_LoadInboxEntries] PRIMARY KEY,
                    [OrderNumber] nvarchar(128) NOT NULL,
                    [CreatedAtUtc] datetime2(7) NOT NULL
                );
                """;
            await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
        }

        return new SqlServerLoadDatabase(dbName, dbConnStr, masterCsb.ConnectionString);
    }

    public async Task<long> QueryCountAsync(string sql, CancellationToken cancellationToken)
    {
        await using var conn = new SqlConnection(ConnectionString);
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
        await using var conn = new SqlConnection(ConnectionString);
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = sqlWithPrefixParam;
        cmd.CommandTimeout = 60;
        cmd.Parameters.Add("@prefix", SqlDbType.NVarChar, 128).Value = prefix;
        var scalar = await cmd.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
        return scalar is null or DBNull
            ? 0L
            : Convert.ToInt64(scalar, CultureInfo.InvariantCulture);
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            SqlConnection.ClearAllPools();
            await using var conn = new SqlConnection(_masterConnectionString);
            await conn.OpenAsync(CancellationToken.None).ConfigureAwait(false);
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = $"""
                IF DB_ID(N'{DatabaseName}') IS NOT NULL
                BEGIN
                    ALTER DATABASE [{DatabaseName}] SET SINGLE_USER WITH ROLLBACK IMMEDIATE;
                    DROP DATABASE [{DatabaseName}];
                END
                """;
            await cmd.ExecuteNonQueryAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch
        {
            // Best-effort cleanup during container teardown.
        }
    }

    private static async Task WaitForSqlReadyAsync(string connectionString, CancellationToken cancellationToken)
    {
        using var timeoutCts = new CancellationTokenSource(TimeSpan.FromMinutes(3));
        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCts.Token);

        while (true)
        {
            linkedCts.Token.ThrowIfCancellationRequested();
            try
            {
                await using var conn = new SqlConnection(connectionString);
                await conn.OpenAsync(linkedCts.Token).ConfigureAwait(false);
                await using var cmd = conn.CreateCommand();
                cmd.CommandText = "SELECT 1;";
                _ = await cmd.ExecuteScalarAsync(linkedCts.Token).ConfigureAwait(false);
                return;
            }
            catch (SqlException) when (!linkedCts.Token.IsCancellationRequested)
            {
                await Task.Delay(250, linkedCts.Token).ConfigureAwait(false);
            }
        }
    }
}

public sealed class LoadOrderEntity
{
    public Guid Id { get; set; }
    public string OrderNumber { get; set; } = string.Empty;
    public decimal Amount { get; set; }
}

public sealed class LoadOrdersDbContext(DbContextOptions<LoadOrdersDbContext> options) : DbContext(options)
{
    public DbSet<LoadOrderEntity> Orders => Set<LoadOrderEntity>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<LoadOrderEntity>(e =>
        {
            e.ToTable("LoadOrders", "orders");
            e.HasKey(x => x.Id);
            e.Property(x => x.OrderNumber).HasMaxLength(128).IsRequired();
            e.Property(x => x.Amount).HasColumnType("decimal(18,2)");
        });

        modelBuilder.ConfigureAsterOutboxEntities(excludeFromMigrations: true);
    }
}

public sealed class LoadInboxEntry
{
    public Guid Id { get; set; }
    public string OrderNumber { get; set; } = string.Empty;
    public DateTime CreatedAtUtc { get; set; }
}

public sealed class LoadInboxDbContext(DbContextOptions<LoadInboxDbContext> options) : DbContext(options)
{
    public DbSet<LoadInboxEntry> Entries => Set<LoadInboxEntry>();

    protected override void OnModelCreating(ModelBuilder modelBuilder)
    {
        modelBuilder.Entity<LoadInboxEntry>(e =>
        {
            e.ToTable("LoadInboxEntries", "orders");
            e.HasKey(x => x.Id);
            e.Property(x => x.OrderNumber).HasMaxLength(128).IsRequired();
        });

        modelBuilder.ConfigureAsterInboxEntities(excludeFromMigrations: true);
    }
}

internal static class SqlServerOutboxDrainHelper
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
            var db = scope.ServiceProvider.GetRequiredService<LoadOrdersDbContext>();
            var outbox = scope.ServiceProvider.GetRequiredService<IOutboxPublisher<LoadOrdersDbContext>>();

            for (var i = 0; i < txBatch; i++)
            {
                var seq = nextSeq + i;
                var msg = LoadPayloadHelper.CreateMessage(runId, seq, padding);
                db.Orders.Add(new LoadOrderEntity
                {
                    Id = Guid.NewGuid(),
                    OrderNumber = string.Create(CultureInfo.InvariantCulture, $"{runId}:{seq}"),
                    Amount = 100.00m + (seq % 100),
                });

                await outbox.EnqueueAsync(
                    db,
                    msg,
                    new OutboxPublishOptions
                    {
                        MessageId = string.Create(CultureInfo.InvariantCulture, $"{runId}:{seq}"),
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
        var sqlContainer = LoadContainerHelpers.BuildSqlServerContainer();
        context.RegisterForDisposal(sqlContainer);
        context.RegisterForDisposal(brokerContainer);

        SqlServerLoadDatabase? db = null;
        ServiceProvider? warmupProvider = null;
        ServiceProvider? drainProvider = null;

        try
        {
            await Task.WhenAll(
                sqlContainer.StartAsync(cancellationToken),
                brokerContainer.StartAsync(cancellationToken)).ConfigureAwait(false);

            var poolTarget = Math.Max(128, options.OutboxConcurrency + options.ConsumerConcurrency + 32);
            db = await SqlServerLoadDatabase.CreateAsync(sqlContainer.GetConnectionString(), poolTarget, cancellationToken)
                .ConfigureAwait(false);

            var sqlImage = await LoadContainerHelpers.ResolveImageWithDigestAsync(
                LoadContainerHelpers.SqlServerImage,
                cancellationToken).ConfigureAwait(false);
            var brokerImage = await LoadContainerHelpers.ResolveImageWithDigestAsync(
                brokerImageTag,
                cancellationToken).ConfigureAwait(false);
            var combinedImage = $"{sqlImage}; {brokerImage}";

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
                    $"load-warmup-{Guid.NewGuid():N}",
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
                $"load-drain-{Guid.NewGuid():N}",
                options,
                drainRouter,
                configureTransport);

            // Start broker transport, consumer, and schema validator first; keep OutboxDispatcher paused until seed finishes.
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
                "SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] d INNER JOIN [messaging].[OutboxMessages] m ON m.Id = d.OutboxMessageId WHERE d.Status = 2 AND m.MessageId LIKE @prefix;",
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
            await LoadContainerHelpers.DisposeQuietlyAsync(sqlContainer).ConfigureAwait(false);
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
        services.AddDbContext<LoadOrdersDbContext>(o => o.UseSqlServer(dbConnectionString));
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
        services.AddAsterOutbox<LoadOrdersDbContext>(o => o.DefaultTransport = transportName);
        services.AddAsterSqlServerOutboxStore(dbConnectionString);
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
        SqlServerLoadDatabase db,
        long expectedPublishedCount,
        CancellationToken cancellationToken) =>
        LoadContainerHelpers.WaitUntilAsync(
            async () =>
            {
                var count = await db.QueryCountAsync(
                    "SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] WHERE Status = 2;",
                    cancellationToken).ConfigureAwait(false);
                return count >= expectedPublishedCount;
            },
            TimeSpan.FromMinutes(2),
            $"Timed out waiting for {expectedPublishedCount} OutboxDeliveries to reach Status = 2.",
            cancellationToken);
}
