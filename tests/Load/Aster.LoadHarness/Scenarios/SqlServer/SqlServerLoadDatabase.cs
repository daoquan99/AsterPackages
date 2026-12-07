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
using Microsoft.Extensions.Logging;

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
        schemaServices.AddAsterSqlServerMessagingSchema(dbConnStr);
        await using (var sp = schemaServices.BuildServiceProvider())
        {
            await AsterSqlServerMessagingSchemaMigrator.MigrateAsync(sp, cancellationToken).ConfigureAwait(false);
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
        CancellationToken cancellationToken,
        Action<long, double>? onBatchSaved = null)
    {
        var sw = Stopwatch.StartNew();
        long nextSeq = 0;
        while (nextSeq < messageCount)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var txBatch = (int)Math.Min(SeedRowsPerTransaction, messageCount - nextSeq);
            var batchSw = Stopwatch.StartNew();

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
            if (onBatchSaved is not null && (nextSeq % 10_000 == 0 || nextSeq == messageCount))
            {
                onBatchSaved(nextSeq, batchSw.Elapsed.TotalMilliseconds);
            }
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
        var sqlContainer = LoadContainerHelpers.BuildSqlServerContainer(
            sqlMemoryMb: options.ResolveSqlMemoryMb(),
            containerMemoryMb: options.ResolveContainerMemoryMb());
        context.RegisterForDisposal(sqlContainer);
        context.RegisterForDisposal(brokerContainer);

        SqlServerLoadDatabase? db = null;
        ServiceProvider? warmupProvider = null;
        ServiceProvider? drainProvider = null;
        DiagnosticFileLoggerProvider? diagLoggerProvider = null;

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
            var diagLogPath = Environment.GetEnvironmentVariable("ASTER_LOAD_DIAG_LOG");
            var noConsumer = string.Equals(Environment.GetEnvironmentVariable("ASTER_LOAD_NO_CONSUMER"), "1", StringComparison.Ordinal);
            diagLoggerProvider = !string.IsNullOrWhiteSpace(diagLogPath)
                ? new DiagnosticFileLoggerProvider(diagLogPath)
                : null;

            diagLoggerProvider?.WriteCustomLine($"[diag-config] scenario={scenarioId} messages={options.Messages} warmup={options.Warmup} outboxConcurrency={options.OutboxConcurrency} outboxBatch={options.OutboxBatch} consumerConcurrency={options.ConsumerConcurrency} noConsumer={noConsumer} sqlContainer={sqlContainer.Name} ({sqlContainer.Id}) brokerContainer={brokerContainer.Name} ({brokerContainer.Id})");

            if (options.Warmup > 0)
            {
                var warmupSw = Stopwatch.StartNew();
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
                    configureTransport,
                    noConsumer,
                    diagLoggerProvider: null);

                await LoadScenarioExecution.StartHostedServicesAsync(warmupProvider, includeOutboxDispatcher: true, cancellationToken)
                    .ConfigureAwait(false);

                await SeedOutboxAsync(warmupProvider, options.Warmup, warmupRunId, padding, partitionKeySelector, cancellationToken)
                    .ConfigureAwait(false);
                if (!noConsumer)
                {
                    await warmupTracker.AllUniqueReceivedTask.WaitAsync(cancellationToken).ConfigureAwait(false);
                }

                await WaitForAllDeliveriesPublishedAsync(
                    db,
                    options.Warmup,
                    GetWarmupPublishedTimeout(diagLoggerProvider is not null),
                    cancellationToken).ConfigureAwait(false);

                await LoadScenarioExecution.StopHostedServicesQuietlyAsync(warmupProvider).ConfigureAwait(false);
                await LoadContainerHelpers.DisposeQuietlyAsync(warmupProvider).ConfigureAwait(false);
                warmupProvider = null;
                diagLoggerProvider?.WriteCustomLine($"[diag-phase] warmup_done elapsedSec={warmupSw.Elapsed.TotalSeconds:F2}");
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
                configureTransport,
                noConsumer,
                diagLoggerProvider);

            // Start broker transport, consumer, and schema validator first; keep OutboxDispatcher paused until seed finishes.
            await LoadScenarioExecution.StartHostedServicesAsync(drainProvider, includeOutboxDispatcher: false, cancellationToken)
                .ConfigureAwait(false);

            var seedSw = Stopwatch.StartNew();
            Console.WriteLine($"[outbox] seeding {options.Messages} messages for {scenarioId}{(noConsumer ? " (no-consumer)" : "")}...");
            diagLoggerProvider?.WriteCustomLine($"[diag-phase] seed_start messages={options.Messages}");
            await SeedOutboxAsync(
                drainProvider,
                options.Messages,
                measuredRunId,
                padding,
                partitionKeySelector,
                cancellationToken,
                onBatchSaved: diagLoggerProvider is not null
                    ? (done, ms) => diagLoggerProvider.WriteCustomLine($"[diag-seed] rows={done}/{options.Messages} lastBatchMs={ms:F1} elapsedSec={seedSw.Elapsed.TotalSeconds:F1}")
                    : null)
                .ConfigureAwait(false);
            seedSw.Stop();
            Console.WriteLine($"[outbox] seed done ({options.Messages} messages in {seedSw.Elapsed.TotalSeconds:F2}s); drain start");
            diagLoggerProvider?.WriteCustomLine($"[diag-phase] seed_done elapsedSec={seedSw.Elapsed.TotalSeconds:F2}");
            if (diagLoggerProvider is not null)
            {
                await LogSqlEngineDiagnosticsAsync(db, sqlContainer, diagLoggerProvider, "after-seed").ConfigureAwait(false);
            }

            var totalExpectedPublished = options.Warmup + options.Messages;
            context.SetActiveTracker(tracker, options.Messages, combinedImage);
            using var diagMonitorCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            var diagMonitorTask = diagLoggerProvider is not null
                ? MonitorSqlAndTrackerAsync(db, options.Warmup, tracker, diagLoggerProvider, diagMonitorCts.Token)
                : Task.CompletedTask;

            MeasurementDeltaResult drainMeasurement;
            try
            {
                var (delta, drainMessagesPerSecond) = await LoadRunContext.MeasureDrainPhaseAsync(
                    options.Messages,
                    async () =>
                    {
                        await LoadScenarioExecution.StartOutboxDispatcherAsync(drainProvider, cancellationToken).ConfigureAwait(false);
                        if (!noConsumer)
                        {
                            await tracker.AllUniqueReceivedTask.WaitAsync(cancellationToken).ConfigureAwait(false);
                            await WaitForAllDeliveriesPublishedAsync(db, totalExpectedPublished, TimeSpan.FromMinutes(2), cancellationToken).ConfigureAwait(false);
                        }
                        else
                        {
                            await WaitForAllDeliveriesPublishedAsync(db, totalExpectedPublished, TimeSpan.FromMinutes(30), cancellationToken).ConfigureAwait(false);
                        }
                    }).ConfigureAwait(false);
                drainMeasurement = new MeasurementDeltaResult(delta, drainMessagesPerSecond);
            }
            finally
            {
                diagMonitorCts.Cancel();
                try
                {
                    await diagMonitorTask.ConfigureAwait(false);
                }
                catch
                {
                }

                if (diagLoggerProvider is not null)
                {
                    await LogSqlSnapshotOnceAsync(db, options.Warmup, tracker, diagLoggerProvider, "final").ConfigureAwait(false);
                    await LogSqlEngineDiagnosticsAsync(db, sqlContainer, diagLoggerProvider, "final").ConfigureAwait(false);
                }
            }

            var (measuredDelta, measuredDrainRate) = drainMeasurement;
            context.ClearActiveTracker();
            Console.WriteLine($"[outbox] drain done ({options.Messages} messages in {measuredDelta.ElapsedSeconds:F2}s, {measuredDrainRate:F1} msg/s)");
            diagLoggerProvider?.WriteCustomLine($"[diag-phase] drain_done elapsedSec={measuredDelta.ElapsedSeconds:F2} rate={measuredDrainRate:F1}");
            var latency = noConsumer
                ? (0.0, 0.0, 0.0, 0.0)
                : tracker.GetLatencySummaryMs();

            var publishedRows = await db.QueryCountByPrefixAsync(
                "SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] d INNER JOIN [messaging].[OutboxMessages] m ON m.Id = d.OutboxMessageId WHERE d.Status = 2 AND m.MessageId LIKE @prefix;",
                $"{measuredRunId}:%",
                cancellationToken).ConfigureAwait(false);

            var uniqueReceived = noConsumer ? publishedRows : tracker.UniqueReceived;
            var dupDeliveries = noConsumer ? 0L : tracker.DuplicateDeliveries;

            return BuildOutboxDrainResult(
                scenarioId,
                1,
                options.Messages,
                publishedRows,
                uniqueReceived,
                dupDeliveries,
                measuredDelta,
                measuredDrainRate,
                latency,
                combinedImage,
                noConsumer);
        }
        finally
        {
            await DisposeProvidersAndDiagLoggerAsync(warmupProvider, drainProvider, diagLoggerProvider).ConfigureAwait(false);

            await LoadContainerHelpers.DisposeQuietlyAsync(db).ConfigureAwait(false);
            await LoadContainerHelpers.DisposeQuietlyAsync(brokerContainer).ConfigureAwait(false);
            await LoadContainerHelpers.DisposeQuietlyAsync(sqlContainer).ConfigureAwait(false);
        }
    }

    internal static TimeSpan GetWarmupPublishedTimeout(bool diagEnabled) =>
        diagEnabled ? TimeSpan.FromMinutes(5) : TimeSpan.FromMinutes(2);

    internal static async Task DisposeProvidersAndDiagLoggerAsync(
        ServiceProvider? warmupProvider,
        ServiceProvider? drainProvider,
        DiagnosticFileLoggerProvider? diagLoggerProvider)
    {
        await LoadScenarioExecution.StopHostedServicesQuietlyAsync(warmupProvider).ConfigureAwait(false);
        await LoadContainerHelpers.DisposeQuietlyAsync(warmupProvider).ConfigureAwait(false);

        await LoadScenarioExecution.StopHostedServicesQuietlyAsync(drainProvider).ConfigureAwait(false);
        await LoadContainerHelpers.DisposeQuietlyAsync(drainProvider).ConfigureAwait(false);

        diagLoggerProvider?.Dispose();
    }

    internal static LoadRunResult BuildOutboxDrainResult(
        string scenarioId,
        int runIndex,
        long expectedMessages,
        long publishedRows,
        long uniqueReceived,
        long duplicateDeliveries,
        LoadRunContext.MeasurementDelta measuredDelta,
        double measuredDrainRate,
        (double P50Ms, double P90Ms, double P99Ms, double MaxMs) latency,
        string? combinedImage,
        bool noConsumer)
    {
        var effectiveScenarioId = noConsumer ? $"{scenarioId}-noconsumer" : scenarioId;
        var extraOk = publishedRows == expectedMessages;
        var extraReason = extraOk
            ? null
            : $"Expected {expectedMessages} published OutboxDeliveries for run, found {publishedRows}.";

        var result = LoadCorrectnessTracker.EvaluateResult(
            effectiveScenarioId,
            runIndex,
            expectedMessages,
            uniqueReceived,
            duplicateDeliveries,
            measuredDelta,
            latency,
            combinedImage,
            extraOk,
            extraReason,
            noConsumer);
        return result with { DrainMessagesPerSecond = result.Passed ? measuredDrainRate : null };
    }

    private static ServiceProvider BuildDrainProvider(
        string dbConnectionString,
        string transportName,
        string endpointName,
        LoadOptions options,
        LoadTrackerRouter router,
        Action<AsterMessagingBuilder> configureTransport,
        bool noConsumer,
        DiagnosticFileLoggerProvider? diagLoggerProvider)
    {
        var services = new ServiceCollection();
        if (diagLoggerProvider is not null)
        {
            services.AddLogging(b =>
            {
                b.ClearProviders();
                b.SetMinimumLevel(LogLevel.Debug);
                b.AddFilter("Microsoft", LogLevel.Warning);
                b.AddFilter("System", LogLevel.Warning);
                b.AddProvider(diagLoggerProvider);
            });
        }

        services.AddSingleton(router);
        services.AddDbContext<LoadOrdersDbContext>(o => o.UseSqlServer(dbConnectionString));
        services.AddAsterMessaging(m =>
        {
            configureTransport(m);
            if (!noConsumer)
            {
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
            }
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
        TimeSpan timeout,
        CancellationToken cancellationToken) =>
        LoadContainerHelpers.WaitUntilAsync(
            async () =>
            {
                var count = await db.QueryCountAsync(
                    "SELECT COUNT(*) FROM [messaging].[OutboxDeliveries] WHERE Status = 2;",
                    cancellationToken).ConfigureAwait(false);
                return count >= expectedPublishedCount;
            },
            timeout,
            $"Timed out waiting for {expectedPublishedCount} OutboxDeliveries to reach Status = 2.",
            cancellationToken);

    private static async Task LogSqlSnapshotOnceAsync(
        SqlServerLoadDatabase db,
        long warmupCount,
        LoadCorrectnessTracker tracker,
        DiagnosticFileLoggerProvider diagLogger,
        string tag)
    {
        try
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            await using var conn = new SqlConnection(db.ConnectionString);
            await conn.OpenAsync(cts.Token).ConfigureAwait(false);
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = "SELECT Status, COUNT_BIG(*) FROM [messaging].[OutboxDeliveries] WITH (NOLOCK) GROUP BY Status;";
            cmd.CommandTimeout = 5;

            long s0 = 0, s1 = 0, s2 = 0, s3 = 0;
            await using var reader = await cmd.ExecuteReaderAsync(cts.Token).ConfigureAwait(false);
            while (await reader.ReadAsync(cts.Token).ConfigureAwait(false))
            {
                var st = reader.GetByte(0);
                var cnt = reader.GetInt64(1);
                switch (st)
                {
                    case 0: s0 = cnt; break;
                    case 1: s1 = cnt; break;
                    case 2: s2 = cnt; break;
                    case 3: s3 = cnt; break;
                }
            }

            var measuredStatus2 = Math.Max(0L, s2 - warmupCount);
            diagLogger.WriteCustomLine(
                $"[diag-{tag}] status0={s0} status1={s1} status2Total={s2} status2Measured={measuredStatus2} status3={s3} trackerUnique={tracker.UniqueReceived} trackerDup={tracker.DuplicateDeliveries}");
        }
        catch (SqlException ex)
        {
            diagLogger.WriteCustomLine($"[diag-{tag}] sql_error number={ex.Number} state={ex.State} msg={ex.Message}");
        }
        catch (Exception ex)
        {
            diagLogger.WriteCustomLine($"[diag-{tag}] sql_query_error={ex.GetType().Name} msg={ex.Message}");
        }
    }

    private static async Task MonitorSqlAndTrackerAsync(
        SqlServerLoadDatabase db,
        long warmupCount,
        LoadCorrectnessTracker tracker,
        DiagnosticFileLoggerProvider diagLogger,
        CancellationToken cancellationToken)
    {
        var sw = Stopwatch.StartNew();
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                await using var conn = new SqlConnection(db.ConnectionString);
                await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
                await using var cmd = conn.CreateCommand();
                cmd.CommandText = "SELECT Status, COUNT_BIG(*) FROM [messaging].[OutboxDeliveries] WITH (NOLOCK) GROUP BY Status;";
                cmd.CommandTimeout = 10;

                long s0 = 0, s1 = 0, s2 = 0, s3 = 0;
                await using var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    var st = reader.GetByte(0);
                    var cnt = reader.GetInt64(1);
                    switch (st)
                    {
                        case 0: s0 = cnt; break;
                        case 1: s1 = cnt; break;
                        case 2: s2 = cnt; break;
                        case 3: s3 = cnt; break;
                    }
                }

                var measuredStatus2 = Math.Max(0L, s2 - warmupCount);
                ThreadPool.GetAvailableThreads(out var availWorker, out var availIo);
                var procCpuSec = Process.GetCurrentProcess().TotalProcessorTime.TotalSeconds;
                diagLogger.WriteCustomLine(
                    $"[diag-10s] elapsed={sw.Elapsed.TotalSeconds:F1}s status0={s0} status1={s1} status2Total={s2} status2Measured={measuredStatus2} status3={s3} trackerUnique={tracker.UniqueReceived} trackerDup={tracker.DuplicateDeliveries} tpThreads={ThreadPool.ThreadCount} tpPending={ThreadPool.PendingWorkItemCount} availW={availWorker} availIO={availIo} procCpuSec={procCpuSec:F1}");
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                break;
            }
            catch (SqlException ex)
            {
                diagLogger.WriteCustomLine($"[diag-10s] elapsed={sw.Elapsed.TotalSeconds:F1}s sql_error number={ex.Number} state={ex.State} msg={ex.Message}");
                await LogSqlEngineDiagnosticsAsync(db, container: null, diagLogger, $"sqlerr-{sw.Elapsed.TotalSeconds:F0}s").ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                diagLogger.WriteCustomLine($"[diag-10s] elapsed={sw.Elapsed.TotalSeconds:F1}s sql_query_error={ex.GetType().Name} msg={ex.Message}");
            }

            try
            {
                await Task.Delay(TimeSpan.FromSeconds(10), cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }
    }

    private static async Task LogSqlEngineDiagnosticsAsync(
        SqlServerLoadDatabase db,
        Testcontainers.MsSql.MsSqlContainer? container,
        DiagnosticFileLoggerProvider diagLogger,
        string tag)
    {
        try
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(8));
            await using var conn = new SqlConnection(db.ConnectionString);
            await conn.OpenAsync(cts.Token).ConfigureAwait(false);

            await using (var cmd = conn.CreateCommand())
            {
                cmd.CommandTimeout = 5;
                cmd.CommandText = """
                    SELECT TOP 10 wait_type, waiting_tasks_count, wait_time_ms, signal_wait_time_ms
                    FROM sys.dm_os_wait_stats
                    WHERE wait_time_ms > 0
                    ORDER BY wait_time_ms DESC;
                    """;
                await using var r = await cmd.ExecuteReaderAsync(cts.Token).ConfigureAwait(false);
                var waits = new List<string>();
                while (await r.ReadAsync(cts.Token).ConfigureAwait(false))
                {
                    waits.Add($"{r.GetString(0)}(n={r.GetInt64(1)},ms={r.GetInt64(2)},sig={r.GetInt64(3)})");
                }

                diagLogger.WriteCustomLine($"[diag-{tag}-waits] {string.Join("; ", waits)}");
            }

            await using (var cmd = conn.CreateCommand())
            {
                cmd.CommandTimeout = 5;
                cmd.CommandText = """
                    SELECT session_id, status, command, wait_type, wait_time, blocking_session_id, cpu_time, total_elapsed_time
                    FROM sys.dm_exec_requests
                    WHERE session_id > 50 AND session_id <> @@SPID;
                    """;
                await using var r = await cmd.ExecuteReaderAsync(cts.Token).ConfigureAwait(false);
                var reqs = new List<string>();
                while (await r.ReadAsync(cts.Token).ConfigureAwait(false))
                {
                    var wt = r.IsDBNull(3) ? "-" : r.GetString(3);
                    reqs.Add($"spid={r.GetInt16(0)}/{r.GetString(1)}/{r.GetString(2)} wt={wt}({r.GetInt32(4)}ms) blk={r.GetInt16(5)} cpu={r.GetInt32(6)} tot={r.GetInt32(7)}");
                }

                diagLogger.WriteCustomLine($"[diag-{tag}-reqs] count={reqs.Count} {string.Join("; ", reqs)}");
            }

            await using (var cmd = conn.CreateCommand())
            {
                cmd.CommandTimeout = 5;
                cmd.CommandText = """
                    SELECT name, type_desc, size * 8 / 1024 AS size_mb
                    FROM sys.database_files;
                    """;
                await using var r = await cmd.ExecuteReaderAsync(cts.Token).ConfigureAwait(false);
                var files = new List<string>();
                while (await r.ReadAsync(cts.Token).ConfigureAwait(false))
                {
                    files.Add($"{r.GetString(0)}({r.GetString(1)})={r.GetInt32(2)}MB");
                }

                diagLogger.WriteCustomLine($"[diag-{tag}-files] {string.Join("; ", files)}");
            }
        }
        catch (Exception ex)
        {
            diagLogger.WriteCustomLine($"[diag-{tag}-sqlmeta_err] {ex.GetType().Name}: {ex.Message}");
        }

        if (container is not null)
        {
            try
            {
                using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
                var (stdout, stderr) = await container.GetLogsAsync(timestampsEnabled: true, ct: cts.Token).ConfigureAwait(false);
                var tailOut = string.Join(" | ", stdout.Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries).TakeLast(25));
                var tailErr = string.Join(" | ", stderr.Split('\n', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries).TakeLast(25));
                diagLogger.WriteCustomLine($"[diag-{tag}-sqllogs-out] {tailOut}");
                if (!string.IsNullOrWhiteSpace(tailErr))
                {
                    diagLogger.WriteCustomLine($"[diag-{tag}-sqllogs-err] {tailErr}");
                }
            }
            catch (Exception ex)
            {
                diagLogger.WriteCustomLine($"[diag-{tag}-sqllogs_err] {ex.GetType().Name}: {ex.Message}");
            }
        }
    }

    private readonly record struct MeasurementDeltaResult(LoadRunContext.MeasurementDelta Delta, double DrainMessagesPerSecond);

    internal sealed class DiagnosticFileLoggerProvider : ILoggerProvider
    {
        private readonly object _gate = new();
        private readonly StreamWriter _writer;
        private bool _disposed;

        public DiagnosticFileLoggerProvider(string path)
        {
            var dir = Path.GetDirectoryName(path);
            if (!string.IsNullOrEmpty(dir))
            {
                Directory.CreateDirectory(dir);
            }

            _writer = new StreamWriter(path, append: true) { AutoFlush = true };
        }

        public ILogger CreateLogger(string categoryName) => new FileLogger(this, categoryName);

        public void WriteCustomLine(string line)
        {
            var stamp = DateTimeOffset.UtcNow.ToString("HH:mm:ss.fff", CultureInfo.InvariantCulture);
            lock (_gate)
            {
                if (_disposed)
                {
                    return;
                }

                _writer.WriteLine($"[{stamp}] {line}");
            }
        }

        public void Dispose()
        {
            lock (_gate)
            {
                if (_disposed)
                {
                    return;
                }

                _disposed = true;
                _writer.Dispose();
            }
        }

        private sealed class FileLogger(DiagnosticFileLoggerProvider owner, string category) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Debug;

            public void Log<TState>(
                LogLevel logLevel,
                EventId eventId,
                TState state,
                Exception? exception,
                Func<TState, Exception?, string> formatter)
            {
                if (!IsEnabled(logLevel))
                {
                    return;
                }

                var msg = formatter(state, exception);
                owner.WriteCustomLine($"[{logLevel}] [{category}] ({eventId.Id}) {msg}");
            }
        }
    }
}
