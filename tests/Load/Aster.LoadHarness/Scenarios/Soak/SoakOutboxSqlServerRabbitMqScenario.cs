using System.Data;
using System.Globalization;
using System.Security.Cryptography;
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
    private static long s_orderStamp;

    public async Task<LoadRunResult> RunAsync(LoadOptions options, LoadRunContext context, CancellationToken cancellationToken)
    {
        LoadCapabilities.EnsureOutboxConcurrencySupported(options.OutboxConcurrency);
        LoadCapabilities.EnsurePublishModeSupported(
            options.PublishMode,
            requireNativeRabbitMqBatch: options.PublishMode == PublishMode.Batch);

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
        Task? outboxCleanupTask = null;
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
            services.AddAsterOutbox<LoadOrdersDbContext>(o => o.DefaultTransport = "rabbit");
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

            provider = services.BuildServiceProvider();
            await LoadScenarioExecution.StartHostedServicesAsync(provider, includeOutboxDispatcher: true, cancellationToken)
                .ConfigureAwait(false);

            var cleanupStore = provider.GetRequiredService<IMessagingCleanupStore>();
            maintenanceCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            orderPruneTask = PruneOldOrdersLoopAsync(db, maintenanceCts.Token);
            outboxCleanupTask = SoakOutboxCleanupLoopAsync(cleanupStore, maintenanceCts.Token);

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
                () => currentPhase == "warmup"
                    ? (Volatile.Read(ref warmupPublished), warmupTracker.UniqueReceived, warmupTracker.DuplicateDeliveries)
                    : (Volatile.Read(ref measuredPublished), measuredTracker.UniqueReceived, measuredTracker.DuplicateDeliveries),
                () => currentPhase);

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
                    currentPhase = "warmup";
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

                currentPhase = "measured";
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
                await LogEndOfRunDiagnosticsAsync(db, warningLoggerProvider, cancellationToken).ConfigureAwait(false);

                var delta = LoadRunContext.EndMeasurement(snapshot, mCount);
                await monitor.StopAsync().ConfigureAwait(false);

                var verdict = SoakLeakEvaluator.Evaluate(
                    monitor.GetSamplesSnapshot(),
                    options.MaxRssGrowthPercentPerHour,
                    samplesPath is null ? null : samplesFileName,
                    totalDuration.TotalSeconds,
                    warmupDuration.TotalSeconds,
                    targetRate);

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

                return result with { Soak = verdict.Summary };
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

            foreach (var task in new[] { orderPruneTask, outboxCleanupTask })
            {
                if (task is not null)
                {
                    try
                    {
                        await task.ConfigureAwait(false);
                    }
                    catch
                    {
                    }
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
                        Id = CreateSqlSequentialGuid(DateTimeOffset.UtcNow),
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

    private static Guid CreateSqlSequentialGuid(DateTimeOffset utcNow)
    {
        var baseStamp = Math.Clamp(utcNow.ToUnixTimeMilliseconds(), 0L, (1L << 48) - 1) << 14;
        var spinner = default(SpinWait);
        long stamp;
        while (true)
        {
            var prev = Volatile.Read(ref s_orderStamp);
            var next = baseStamp > prev ? baseStamp : prev + 1;
            if (Interlocked.CompareExchange(ref s_orderStamp, next, prev) == prev)
            {
                stamp = next;
                break;
            }

            spinner.SpinOnce();
        }

        var ms = stamp >> 14;
        var seq = (int)(stamp & 0x3FFF);
        Span<byte> bytes = stackalloc byte[16];
        RandomNumberGenerator.Fill(bytes[..8]);
        bytes[6] = (byte)(0x80 | (bytes[6] & 0x0F));
        bytes[8] = (byte)(0x80 | ((seq >> 8) & 0x3F));
        bytes[9] = (byte)(seq & 0xFF);
        bytes[10] = (byte)(ms >> 40);
        bytes[11] = (byte)(ms >> 32);
        bytes[12] = (byte)(ms >> 24);
        bytes[13] = (byte)(ms >> 16);
        bytes[14] = (byte)(ms >> 8);
        bytes[15] = (byte)ms;
        return new Guid(bytes, bigEndian: true);
    }

    private static Guid CreateSqlSequentialLowerBound(DateTimeOffset cutoffUtc)
    {
        var ms = Math.Clamp(cutoffUtc.ToUnixTimeMilliseconds(), 0L, (1L << 48) - 1);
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

    private static async Task SetSimpleRecoveryAsync(SqlServerLoadDatabase db, CancellationToken cancellationToken)
    {
        await using var conn = new SqlConnection(db.ConnectionString);
        await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
        await using var cmd = conn.CreateCommand();
        cmd.CommandText = $"ALTER DATABASE [{db.DatabaseName}] SET RECOVERY SIMPLE;";
        await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
    }

    private static async Task SoakOutboxCleanupLoopAsync(IMessagingCleanupStore cleanupStore, CancellationToken cancellationToken)
    {
        while (!cancellationToken.IsCancellationRequested)
        {
            try
            {
                await Task.Delay(SoakCleanupInterval, cancellationToken).ConfigureAwait(false);
                for (var batch = 0; batch < 100 && !cancellationToken.IsCancellationRequested; batch++)
                {
                    var deleted = await cleanupStore.DeletePublishedOlderThan(
                        SoakOutboxRetention,
                        batchSize: 5_000,
                        cancellationToken).ConfigureAwait(false);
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
                Console.Error.WriteLine($"[soak-outbox-cleanup-warn] {ex.GetType().Name}: {ex.Message}");
            }
        }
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

    private static async Task LogEndOfRunDiagnosticsAsync(
        SqlServerLoadDatabase db,
        SoakWarningLoggerProvider warningLoggerProvider,
        CancellationToken cancellationToken)
    {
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
                    CAST(ips.page_count AS bigint) AS PageCnt
                FROM sys.indexes AS i
                CROSS APPLY sys.dm_db_index_physical_stats(DB_ID(), i.object_id, i.index_id, NULL, 'LIMITED') AS ips
                WHERE i.object_id IN (OBJECT_ID('[messaging].[OutboxMessages]'), OBJECT_ID('[messaging].[OutboxDeliveries]'))
                  AND i.name IN ('PK_OutboxMessages', 'PK_OutboxDeliveries')
                  AND ips.index_level = 0
                ORDER BY TableName, IndexName;
                """;
            cmd.CommandTimeout = 30;
            await using var reader = await cmd.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                Console.WriteLine(string.Create(
                    CultureInfo.InvariantCulture,
                    $"[soak-dmv] {reader.GetString(0)}.{reader.GetString(1)} frag={reader.GetDouble(2):F2}% pages={reader.GetInt64(3)}"));
            }
        }
        catch (Exception ex)
        {
            Console.Error.WriteLine($"[soak-dmv-warn] {ex.GetType().Name}: {ex.Message}");
        }

        Console.WriteLine(string.Create(
            CultureInfo.InvariantCulture,
            $"[soak-logs] BatchMarkFailed={warningLoggerProvider.BatchMarkFailedCount} MarkPublishedFailed={warningLoggerProvider.MarkPublishedFailedCount} LeaseLost={warningLoggerProvider.LeaseLostCount} TotalWarnings={warningLoggerProvider.TotalWarningCount}"));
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
        private int _batchMarkFailedCount;
        private int _markPublishedFailedCount;
        private int _leaseLostCount;
        private int _totalWarningCount;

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

            if (eventId.Id == 3061)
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
