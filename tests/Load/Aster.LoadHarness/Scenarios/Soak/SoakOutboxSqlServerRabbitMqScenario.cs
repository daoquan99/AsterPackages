using System.Data;
using System.Globalization;
using Aster.LoadHarness.Reporting;
using Aster.LoadHarness.Scenarios.SqlServer;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using Aster.Messaging.Transport.RabbitMQ;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;

namespace Aster.LoadHarness.Scenarios.Soak;

/// <summary>
/// <c>soak.outbox.sqlserver.rabbitmq</c>: long-duration (~50% max throughput) SQL Server outbox seed + drain + RabbitMQ consume soak test.
/// </summary>
[LoadScenario("soak.outbox.sqlserver.rabbitmq")]
public sealed class SoakOutboxSqlServerRabbitMqScenario : ILoadScenario
{
    private const double DefaultTargetRateMsgPerSec = 1_200.0;
    private static readonly TimeSpan SoakCleanupInterval = TimeSpan.FromSeconds(20);
    private static readonly TimeSpan SoakOutboxRetention = TimeSpan.FromMinutes(3);
    private static readonly TimeSpan SoakOrdersPruneInterval = TimeSpan.FromSeconds(15);
    private static readonly TimeSpan SoakOrdersRetention = TimeSpan.FromMinutes(3);

    public async Task<LoadRunResult> RunAsync(LoadOptions options, LoadRunContext context, CancellationToken cancellationToken)
    {
        LoadCapabilities.EnsureOutboxConcurrencySupported(options.OutboxConcurrency);
        LoadCapabilities.EnsurePublishModeSupported(
            options.PublishMode,
            requireNativeRabbitMqBatch: options.PublishMode == PublishMode.Batch);

        var idModeRaw = Environment.GetEnvironmentVariable("ASTER_LOAD_OUTBOX_ID_MODE");
        var useLegacyUuidV7 = string.Equals(idModeRaw, "legacy-uuidv7", StringComparison.OrdinalIgnoreCase);
        var outboxIdMode = useLegacyUuidV7 ? "legacy-uuidv7" : "sqlserver-monotonic";
        Console.WriteLine($"[soak-id-mode] mode={outboxIdMode}");

        var sqlContainer = LoadContainerHelpers.BuildSqlServerContainer(
            sqlMemoryMb: options.ResolveSqlMemoryMb(),
            containerMemoryMb: options.ResolveContainerMemoryMb());
        var rabbitContainer = LoadContainerHelpers.BuildRabbitMqContainer(exposeManagement: true);
        context.RegisterForDisposal(sqlContainer);
        context.RegisterForDisposal(rabbitContainer);

        SqlServerLoadDatabase? db = null;
        ServiceProvider? provider = null;
        CancellationTokenSource? maintenanceCts = null;
        Task? orderPruneTask = null;
        using var warningLoggerProvider = new SoakWarningLoggerProvider();

        try
        {
            await Task.WhenAll(
                sqlContainer.StartAsync(cancellationToken),
                rabbitContainer.StartAsync(cancellationToken)).ConfigureAwait(false);

            var outboxConcurrency = options.ResolveOutboxConcurrency();
            var outboxBatch = options.ResolveOutboxBatch();
            var prefetch = options.ResolveRabbitPrefetch(1024);
            var poolTarget = Math.Max(128, outboxConcurrency + options.ConsumerConcurrency + options.Producers + 32);

            db = await SqlServerLoadDatabase.CreateAsync(sqlContainer.GetConnectionString(), poolTarget, cancellationToken)
                .ConfigureAwait(false);
            await SetSimpleRecoveryAsync(db, cancellationToken).ConfigureAwait(false);

            var sqlImage = await LoadContainerHelpers.ResolveImageWithDigestAsync(
                LoadContainerHelpers.SqlServerImage,
                cancellationToken).ConfigureAwait(false);
            var brokerImage = await LoadContainerHelpers.ResolveImageWithDigestAsync(
                LoadContainerHelpers.RabbitMqImage,
                cancellationToken).ConfigureAwait(false);
            var combinedImage = $"{sqlImage}; {brokerImage}";

            var sqlPort = sqlContainer.GetMappedPublicPort(1433);
            var amqpPort = rabbitContainer.GetMappedPublicPort(5672);
            var mgmtPort = rabbitContainer.GetMappedPublicPort(15672);

            var router = new LoadTrackerRouter();
            var epName = $"soak-sql-rmq-{Guid.NewGuid():N}";

            var services = new ServiceCollection();
            services.AddLogging(b =>
            {
                b.ClearProviders();
                b.SetMinimumLevel(LogLevel.Warning);
                b.AddProvider(warningLoggerProvider);
            });
            services.AddSingleton(router);
            services.AddDbContext<LoadOrdersDbContext>(o =>
                o.UseSqlServer(
                    db.ConnectionString,
                    sql => sql.EnableRetryOnFailure(
                        maxRetryCount: 5,
                        maxRetryDelay: TimeSpan.FromSeconds(5),
                        errorNumbersToAdd: [-2])));
            services.AddAsterMessaging(m =>
            {
                m.AddTransport<RabbitMqTransport>("rabbit", t =>
                {
                    t.ConnectionString(rabbitContainer.GetConnectionString());
                    t.PublisherConfirms = true;
                    LoadCapabilities.ApplyRabbitMqOptions(t, options);
                });
                m.AddConsumer<LoadTestConsumer>();
                m.ConfigureEndpoint<LoadTestConsumer>(e =>
                {
                    e.Name = epName;
                    e.Transport = "rabbit";
                    e.PrefetchCount = prefetch;
                    e.ConcurrentMessageLimit = options.ConsumerConcurrency;
                });
            });
            services.AddAsterOutbox<LoadOrdersDbContext>(o =>
            {
                o.DefaultTransport = "rabbit";
                if (useLegacyUuidV7)
                {
                    o.IdGeneratorOverride = UuidV7EfOutboxIdGenerator.Instance;
                }
            });
            services.AddAsterSqlServerOutboxStore(db.ConnectionString);
            services.AddAsterOutboxDispatcher(o =>
            {
                o.BatchSize = outboxBatch;
                o.MaxPublishConcurrency = outboxConcurrency;
                o.PollInterval = TimeSpan.FromMilliseconds(20);
                o.LeaseDuration = TimeSpan.FromSeconds(60);
                o.PublishTimeout = TimeSpan.FromSeconds(10);
                o.StatisticsInterval = TimeSpan.Zero;
            });
            services.AddSingleton(new MessagingCleanupShortRetentionOverride { AllowShortRetention = true });
            services.AddAsterMessagingCleanup(o =>
            {
                o.Enabled = true;
                o.Interval = SoakCleanupInterval;
                o.PublishedOutboxRetention = SoakOutboxRetention;
                o.ProcessedInboxRetention = SoakOutboxRetention;
                o.ReplayHorizon = TimeSpan.Zero;
                o.BatchSize = 5_000;
                o.MaxBatchesPerRun = 100;
            });

            provider = services.BuildServiceProvider();
            await LoadScenarioExecution.StartHostedServicesAsync(provider, includeOutboxDispatcher: true, cancellationToken)
                .ConfigureAwait(false);

            maintenanceCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            orderPruneTask = PruneOldOrdersLoopAsync(db, maintenanceCts.Token);

            var (totalDuration, warmupDuration, measuredDuration) = SoakSharedRunner.ResolveDurations(options);
            var targetRate = options.TargetRate ?? DefaultTargetRateMsgPerSec;
            var padding = LoadPayloadHelper.CreatePadding(options.PayloadBytes);

            var samplesFileName = "soak.outbox.sqlserver.rabbitmq.soak-samples.jsonl";
            var samplesPath = string.IsNullOrWhiteSpace(context.OutputDirectory)
                ? null
                : Path.Combine(context.OutputDirectory, samplesFileName);

            var warmupRunId = $"sw-{Guid.NewGuid():N}";
            var measuredRunId = $"sm-{Guid.NewGuid():N}";
            var warmupTracker = new SoakSequenceTracker();
            var measuredTracker = new SoakSequenceTracker();
            router.Register(warmupRunId, warmupTracker);
            router.Register(measuredRunId, measuredTracker);

            long warmupPublished = 0;
            long measuredPublished = 0;
            var currentPhase = warmupDuration > TimeSpan.Zero ? "warmup" : "measured";

            await using var monitor = new SoakMetricsMonitor(
                options.SampleInterval,
                samplesPath,
                [sqlPort, amqpPort],
                rabbitContainer.Hostname,
                mgmtPort,
                () => Volatile.Read(ref currentPhase) == "warmup"
                    ? (Volatile.Read(ref warmupPublished), warmupTracker.UniqueReceived, warmupTracker.DuplicateDeliveries)
                    : (Volatile.Read(ref measuredPublished), measuredTracker.UniqueReceived, measuredTracker.DuplicateDeliveries),
                () => Volatile.Read(ref currentPhase),
                () => Volatile.Read(ref currentPhase) == "warmup"
                    ? warmupTracker.ConsumeIntervalLatencySummaryMs()
                    : measuredTracker.ConsumeIntervalLatencySummaryMs());

            context.SetActiveProgressProvider(
                () => (Volatile.Read(ref measuredPublished), measuredTracker.UniqueReceived, measuredTracker.DuplicateDeliveries),
                combinedImage);

            try
            {
                await monitor.StartAsync(cancellationToken).ConfigureAwait(false);

                var workerCount = Math.Clamp(options.Producers, 1, 8);
                const int maxRowsPerTx = 50;

                if (warmupDuration > TimeSpan.Zero)
                {
                    Volatile.Write(ref currentPhase, "warmup");
                    Console.WriteLine($"[soak] outbox.sqlserver.rabbitmq: warmup {warmupDuration} at {targetRate:F0} msg/s...");
                    var wCount = await SoakRatePacer.RunAsync(
                        targetRate,
                        workerCount,
                        maxRowsPerTx,
                        (startSeq, count, ct) => SeedSliceAsync(provider, warmupRunId, startSeq, count, padding, ct),
                        warmupDuration,
                        cancellationToken,
                        shouldBackpressure: () => (Volatile.Read(ref warmupPublished) - warmupTracker.UniqueReceived) > 50_000,
                        onPublishedBatch: added => Interlocked.Add(ref warmupPublished, added)).ConfigureAwait(false);
                    Volatile.Write(ref warmupPublished, wCount);
                    await warmupTracker.WaitForAllPublishedReceivedAsync(wCount, TimeSpan.FromMinutes(3), cancellationToken).ConfigureAwait(false);
                }

                Volatile.Write(ref currentPhase, "measured");
                measuredTracker.BeginLatencyWindows();
                await monitor.CaptureSampleNowAsync(cancellationToken).ConfigureAwait(false);
                Console.WriteLine($"[soak] outbox.sqlserver.rabbitmq: measured {measuredDuration} at {targetRate:F0} msg/s...");

                var snapshot = LoadRunContext.BeginMeasurement();
                var mCount = await SoakRatePacer.RunAsync(
                    targetRate,
                    workerCount,
                    maxRowsPerTx,
                    (startSeq, count, ct) => SeedSliceAsync(provider, measuredRunId, startSeq, count, padding, ct),
                    measuredDuration,
                    cancellationToken,
                    shouldBackpressure: () => (Volatile.Read(ref measuredPublished) - measuredTracker.UniqueReceived) > 50_000,
                    onPublishedBatch: added => Interlocked.Add(ref measuredPublished, added)).ConfigureAwait(false);
                Volatile.Write(ref measuredPublished, mCount);

                await measuredTracker.WaitForAllPublishedReceivedAsync(mCount, TimeSpan.FromMinutes(5), cancellationToken).ConfigureAwait(false);
                await WaitForNoPendingDeliveriesAsync(db, TimeSpan.FromMinutes(3), cancellationToken).ConfigureAwait(false);
                var indexStats = await CollectAndLogEndOfRunDiagnosticsAsync(db, warningLoggerProvider, cancellationToken).ConfigureAwait(false);

                var delta = LoadRunContext.EndMeasurement(snapshot, mCount);
                await monitor.StopAsync().ConfigureAwait(false);

                var verdict = SoakLeakEvaluator.Evaluate(
                    monitor.GetSamplesSnapshot(),
                    options.MaxRssGrowthPercentPerHour,
                    samplesPath is null ? null : samplesFileName,
                    totalDuration.TotalSeconds,
                    warmupDuration.TotalSeconds,
                    targetRate,
                    measuredTracker.GetLatencyWindowsMs());

                var latency = measuredTracker.GetLatencySummaryMs();
                var result = LoadCorrectnessTracker.EvaluateResult(
                    "soak.outbox.sqlserver.rabbitmq",
                    1,
                    mCount,
                    measuredTracker.UniqueReceived,
                    measuredTracker.DuplicateDeliveries,
                    delta,
                    latency,
                    combinedImage,
                    extraConditionPassed: verdict.Passed,
                    extraFailureReason: verdict.FailureReason);

                return result with
                {
                    Soak = verdict.Summary with
                    {
                        OutboxIdMode = outboxIdMode,
                        CleanupDeadlockCount = warningLoggerProvider.CleanupDeadlockCount,
                        BatchMarkFailedCount = warningLoggerProvider.BatchMarkFailedCount,
                        MarkPublishedFailedCount = warningLoggerProvider.MarkPublishedFailedCount,
                        LeaseLostCount = warningLoggerProvider.LeaseLostCount,
                        TotalWarningCount = warningLoggerProvider.TotalWarningCount,
                        OutboxIndexStats = indexStats,
                    },
                };
            }
            finally
            {
                context.ClearActiveTracker();
                router.Unregister(warmupRunId);
                router.Unregister(measuredRunId);
            }
        }
        finally
        {
            if (maintenanceCts is not null)
            {
                await maintenanceCts.CancelAsync().ConfigureAwait(false);
                maintenanceCts.Dispose();
            }

            if (orderPruneTask is not null)
            {
                try
                {
                    await orderPruneTask.ConfigureAwait(false);
                }
                catch
                {
                }
            }

            await LoadScenarioExecution.StopHostedServicesQuietlyAsync(provider).ConfigureAwait(false);
            if (provider is not null)
            {
                await LoadContainerHelpers.DisposeQuietlyAsync(provider).ConfigureAwait(false);
            }

            await LoadContainerHelpers.DisposeQuietlyAsync(db).ConfigureAwait(false);
            await LoadContainerHelpers.DisposeQuietlyAsync(rabbitContainer).ConfigureAwait(false);
            await LoadContainerHelpers.DisposeQuietlyAsync(sqlContainer).ConfigureAwait(false);
        }
    }

    private static async Task SeedSliceAsync(
        IServiceProvider services,
        string runId,
        long startSeq,
        int count,
        string padding,
        CancellationToken cancellationToken)
    {
        const int maxAttempts = 5;

        for (var attempt = 1; ; attempt++)
        {
            try
            {
                await using var scope = services.CreateAsyncScope();
                var db = scope.ServiceProvider.GetRequiredService<LoadOrdersDbContext>();
                var outbox = scope.ServiceProvider.GetRequiredService<IOutboxPublisher<LoadOrdersDbContext>>();

                for (var i = 0; i < count; i++)
                {
                    var seq = startSeq + i;
                    var msg = LoadPayloadHelper.CreateMessage(runId, seq, padding);
                    var key = string.Create(CultureInfo.InvariantCulture, $"{runId}:{seq}");
                    db.Orders.Add(new LoadOrderEntity
                    {
                        Id = SqlServerOutboxIdGenerator.Shared.NewId(DateTimeOffset.UtcNow),
                        OrderNumber = key,
                        Amount = 100.00m + (seq % 100),
                    });

                    await outbox.EnqueueAsync(
                        db,
                        msg,
                        new OutboxPublishOptions { MessageId = key },
                        cancellationToken).ConfigureAwait(false);
                }

                await db.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
                return;
            }
            catch (Exception ex) when (attempt < maxAttempts && !cancellationToken.IsCancellationRequested && IsTransientSqlException(ex))
            {
                var delayMs = Math.Min(2_000, 100 * (1 << (attempt - 1))) + Random.Shared.Next(0, 75);
                Console.Error.WriteLine($"[soak-producer-retry] attempt={attempt}/{maxAttempts} error={ex.GetType().Name} delayMs={delayMs}");
                await Task.Delay(delayMs, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (IsUniqueViolation(ex))
            {
                // A prior timed-out attempt (including EF execution strategy internal retries) may have committed on SQL Server.
                await using var verifyScope = services.CreateAsyncScope();
                var verifyDb = verifyScope.ServiceProvider.GetRequiredService<LoadOrdersDbContext>();
                var firstKey = string.Create(CultureInfo.InvariantCulture, $"{runId}:{startSeq}");
                var lastKey = string.Create(CultureInfo.InvariantCulture, $"{runId}:{startSeq + count - 1}");
                var committedCount = await verifyDb.Set<OutboxMessage>()
                    .AsNoTracking()
                    .CountAsync(m => m.MessageId == firstKey || m.MessageId == lastKey, cancellationToken)
                    .ConfigureAwait(false);
                var expectedBoundaryRows = count == 1 ? 1 : 2;
                if (committedCount == expectedBoundaryRows)
                {
                    return;
                }

                throw;
            }
        }
    }

    private static bool IsTransientSqlException(Exception ex)
    {
        for (var curr = ex; curr is not null; curr = curr.InnerException)
        {
            if (curr is TimeoutException)
            {
                return true;
            }

            if (curr is SqlException sqlEx && (sqlEx.Number is -2 or 1205 or -1 or 233 or 10053 or 10054 or 10060 or 40197 or 40501 or 40613))
            {
                return true;
            }
        }

        return false;
    }

    private static bool IsUniqueViolation(Exception ex)
    {
        for (var curr = ex; curr is not null; curr = curr.InnerException)
        {
            if (curr is SqlException sqlEx && sqlEx.Number is 2601 or 2627)
            {
                return true;
            }
        }

        return false;
    }

    private static async Task SetSimpleRecoveryAsync(SqlServerLoadDatabase db, CancellationToken cancellationToken)
    {
        await using var conn = new SqlConnection(db.ConnectionString);
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = $"ALTER DATABASE [{db.DatabaseName}] SET RECOVERY SIMPLE;";
        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private static async Task PruneOldOrdersLoopAsync(SqlServerLoadDatabase db, CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(SoakOrdersPruneInterval, cancellationToken).ConfigureAwait(false);
                var cutoffId = CreateSqlSequentialLowerBound(DateTimeOffset.UtcNow - SoakOrdersRetention);
                await using var conn = new SqlConnection(db.ConnectionString);
                await conn.OpenAsync(cancellationToken).ConfigureAwait(false);

                for (var batch = 0; batch < 100 && !cancellationToken.IsCancellationRequested; batch++)
                {
                    await using var cmd = conn.CreateCommand();
                    cmd.CommandText = "DELETE TOP (5000) FROM [orders].[LoadOrders] WHERE [Id] < @cutoffId;";
                    cmd.Parameters.Add("@cutoffId", SqlDbType.UniqueIdentifier).Value = cutoffId;
                    cmd.CommandTimeout = 30;
                    var deleted = await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                    if (deleted < 5_000)
                    {
                        break;
                    }
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                break;
            }
            catch (Exception ex)
            {
                Console.Error.WriteLine($"[soak-orders-prune-warn] {ex.GetType().Name}: {ex.Message}");
            }
        }
    }

    /// <summary>
    /// Creates the minimum <see cref="Guid"/> boundary for <paramref name="cutoffUtc"/> under SQL Server
    /// <c>uniqueidentifier</c> sorting, matching <see cref="SqlServerOutboxIdGenerator"/> layout for range pruning
    /// (<c>WHERE [Id] &lt; @cutoffId</c>).
    /// </summary>
    internal static Guid CreateSqlSequentialLowerBound(DateTimeOffset cutoffUtc)
    {
        const long maxTimestampMs = (1L << 48) - 1;
        var ms = Math.Clamp(cutoffUtc.ToUnixTimeMilliseconds(), 0L, maxTimestampMs);
        Span<byte> bytes = stackalloc byte[16];
        bytes.Clear();
        bytes[8] = 0x80;
        bytes[10] = (byte)(ms >> 40);
        bytes[11] = (byte)(ms >> 32);
        bytes[12] = (byte)(ms >> 24);
        bytes[13] = (byte)(ms >> 16);
        bytes[14] = (byte)(ms >> 8);
        bytes[15] = (byte)ms;
        return new Guid(bytes, bigEndian: true);
    }

    private static async Task<IReadOnlyList<SoakOutboxIndexStats>> CollectAndLogEndOfRunDiagnosticsAsync(
        SqlServerLoadDatabase db,
        SoakWarningLoggerProvider warningLoggerProvider,
        CancellationToken cancellationToken)
    {
        var indexStats = new List<SoakOutboxIndexStats>();
        try
        {
            await using var conn = new SqlConnection(db.ConnectionString);
            await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
            await using var cmd = conn.CreateCommand();
            cmd.CommandText = """
                SELECT
                    OBJECT_NAME(i.object_id) AS TableName,
                    i.name AS IndexName,
                    CAST(ips.avg_fragmentation_in_percent AS float) AS AvgFragPct,
                    CAST(ips.avg_page_space_used_in_percent AS float) AS AvgPageSpaceUsedPct,
                    CAST(ips.page_count AS bigint) AS PageCnt,
                    CAST(ISNULL(ios.leaf_allocation_count, 0) AS bigint) AS LeafAllocations,
                    CAST(ISNULL(ios.leaf_insert_count, 0) AS bigint) AS LeafInserts
                FROM sys.indexes AS i
                CROSS APPLY sys.dm_db_index_physical_stats(DB_ID(), i.object_id, i.index_id, NULL, 'SAMPLED') AS ips
                OUTER APPLY sys.dm_db_index_operational_stats(DB_ID(), i.object_id, i.index_id, NULL) AS ios
                WHERE i.object_id IN (OBJECT_ID('[messaging].[OutboxMessages]'), OBJECT_ID('[messaging].[OutboxDeliveries]'))
                  AND i.name IN ('PK_OutboxMessages', 'PK_OutboxDeliveries')
                  AND ips.index_level = 0
                ORDER BY TableName, IndexName;
                """;
            cmd.CommandTimeout = 30;
            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                var stat = new SoakOutboxIndexStats(
                    TableName: reader.GetString(0),
                    IndexName: reader.GetString(1),
                    AvgFragmentationPercent: reader.GetDouble(2),
                    AvgPageSpaceUsedPercent: reader.GetDouble(3),
                    PageCount: reader.GetInt64(4),
                    LeafAllocationCount: reader.GetInt64(5),
                    LeafInsertCount: reader.GetInt64(6));
                indexStats.Add(stat);
                Console.WriteLine(string.Create(
                    CultureInfo.InvariantCulture,
                    $"[soak-dmv] {stat.TableName}.{stat.IndexName} frag={stat.AvgFragmentationPercent:F2}% spaceUsed={stat.AvgPageSpaceUsedPercent:F2}% pages={stat.PageCount} leafAllocations={stat.LeafAllocationCount} leafInserts={stat.LeafInsertCount}"));
            }
        }
        catch (Exception ex)
        {
            Console.Error.WriteLine($"[soak-dmv-warn] {ex.GetType().Name}: {ex.Message}");
        }

        Console.WriteLine(string.Create(
            CultureInfo.InvariantCulture,
            $"[soak-logs] CleanupDeadlocks={warningLoggerProvider.CleanupDeadlockCount} BatchMarkFailed={warningLoggerProvider.BatchMarkFailedCount} MarkPublishedFailed={warningLoggerProvider.MarkPublishedFailedCount} LeaseLost={warningLoggerProvider.LeaseLostCount} TotalWarnings={warningLoggerProvider.TotalWarningCount}"));
        return indexStats;
    }

    private static Task WaitForNoPendingDeliveriesAsync(
        SqlServerLoadDatabase db,
        TimeSpan timeout,
        CancellationToken cancellationToken) =>
        LoadContainerHelpers.WaitUntilAsync(
            async () =>
            {
                var remaining = await db.QueryCountAsync(
                    "SELECT COUNT_BIG(*) FROM [messaging].[OutboxDeliveries] WHERE Status <> 2;",
                    cancellationToken).ConfigureAwait(false);
                return remaining == 0;
            },
            timeout,
            "Timed out waiting for all SQL Server OutboxDeliveries to reach Status = 2.",
            cancellationToken);

    private sealed class SoakWarningLoggerProvider : ILoggerProvider
    {
        private int _cleanupDeadlockCount;
        private int _batchMarkFailedCount;
        private int _markPublishedFailedCount;
        private int _leaseLostCount;
        private int _totalWarningCount;

        public int CleanupDeadlockCount => Volatile.Read(ref _cleanupDeadlockCount);
        public int BatchMarkFailedCount => Volatile.Read(ref _batchMarkFailedCount);
        public int MarkPublishedFailedCount => Volatile.Read(ref _markPublishedFailedCount);
        public int LeaseLostCount => Volatile.Read(ref _leaseLostCount);
        public int TotalWarningCount => Volatile.Read(ref _totalWarningCount);

        public ILogger CreateLogger(string categoryName) => new WarningLogger(this, categoryName);

        public void Dispose()
        {
        }

        private void Record(LogLevel level, EventId eventId, string category, string message)
        {
            if (level >= LogLevel.Warning)
            {
                Interlocked.Increment(ref _totalWarningCount);
            }

            if (eventId.Id == 3202)
            {
                Interlocked.Increment(ref _cleanupDeadlockCount);
            }
            else if (eventId.Id == 3061)
            {
                Interlocked.Increment(ref _batchMarkFailedCount);
            }
            else if (eventId.Id == 2002)
            {
                Interlocked.Increment(ref _markPublishedFailedCount);
            }
            else if (eventId.Id is 2001 or 3062)
            {
                Interlocked.Increment(ref _leaseLostCount);
            }

            Console.Error.WriteLine($"[{DateTimeOffset.UtcNow:HH:mm:ss.fff}] [{level}] [{category}] ({eventId.Id}) {message}");
        }

        private sealed class WarningLogger(SoakWarningLoggerProvider owner, string category) : ILogger
        {
            public IDisposable? BeginScope<TState>(TState state) where TState : notnull => null;

            public bool IsEnabled(LogLevel logLevel) => logLevel >= LogLevel.Warning;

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

                owner.Record(logLevel, eventId, category, formatter(state, exception));
            }
        }
    }
}
