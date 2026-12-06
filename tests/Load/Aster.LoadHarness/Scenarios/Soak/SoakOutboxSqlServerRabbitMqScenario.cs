using System.Globalization;
using Aster.LoadHarness.Reporting;
using Aster.LoadHarness.Scenarios.SqlServer;
using Aster.Messaging;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using Aster.Messaging.Transport.RabbitMQ;
using Microsoft.Data.SqlClient;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.LoadHarness.Scenarios.Soak;

/// <summary>
/// <c>soak.outbox.sqlserver.rabbitmq</c>: long-duration (~50% max throughput) SQL Server outbox seed + drain + RabbitMQ consume soak test.
/// </summary>
[LoadScenario("soak.outbox.sqlserver.rabbitmq")]
public sealed class SoakOutboxSqlServerRabbitMqScenario : ILoadScenario
{
    private const double DefaultTargetRateMsgPerSec = 1_200.0;

    public async Task<LoadRunResult> RunAsync(LoadOptions options, LoadRunContext context, CancellationToken cancellationToken)
    {
        LoadCapabilities.EnsureOutboxConcurrencySupported(options.OutboxConcurrency);
        LoadCapabilities.EnsurePublishModeSupported(
            options.PublishMode,
            requireNativeRabbitMqBatch: options.PublishMode == PublishMode.Batch);

        var sqlContainer = LoadContainerHelpers.BuildSqlServerContainer();
        var rabbitContainer = LoadContainerHelpers.BuildRabbitMqContainer(exposeManagement: true);
        context.RegisterForDisposal(sqlContainer);
        context.RegisterForDisposal(rabbitContainer);

        SqlServerLoadDatabase? db = null;
        ServiceProvider? provider = null;
        CancellationTokenSource? orderPruneCts = null;
        Task? orderPruneTask = null;

        try
        {
            await Task.WhenAll(
                sqlContainer.StartAsync(cancellationToken),
                rabbitContainer.StartAsync(cancellationToken)).ConfigureAwait(false);

            var outboxConcurrency = options.OutboxConcurrencySpecified ? options.OutboxConcurrency : 4;
            var outboxBatch = options.OutboxBatchSpecified ? options.OutboxBatch : 100;
            var prefetch = options.PrefetchSpecified ? options.Prefetch : 1024;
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
            services.AddSingleton(router);
            services.AddDbContext<LoadOrdersDbContext>(o => o.UseSqlServer(db.ConnectionString, sql => sql.EnableRetryOnFailure()));
            services.AddAsterMessaging(m =>
            {
                m.AddTransport<RabbitMqTransport>("rabbit", t =>
                {
                    t.ConnectionString(rabbitContainer.GetConnectionString());
                    t.PublisherConfirms = true;
                    if (options.RabbitSeparateConnections is { } separate)
                    {
                        t.SeparateConsumerConnection = separate;
                    }
                    if (options.RabbitPublisherChannels is { } pubChannels)
                    {
                        t.PublisherChannelCount = pubChannels;
                    }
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
            services.AddAsterMessagingCleanup(c =>
            {
                c.Enabled = true;
                c.Interval = TimeSpan.FromMinutes(1);
                c.PublishedOutboxRetention = TimeSpan.FromHours(1);
                c.BatchSize = 5_000;
                c.MaxBatchesPerRun = 100;
            });

            provider = services.BuildServiceProvider();
            await LoadScenarioExecution.StartHostedServicesAsync(provider, includeOutboxDispatcher: true, cancellationToken)
                .ConfigureAwait(false);

            orderPruneCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            orderPruneTask = PruneOldOrdersLoopAsync(db, orderPruneCts.Token);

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
            if (orderPruneCts is not null)
            {
                await orderPruneCts.CancelAsync().ConfigureAwait(false);
                orderPruneCts.Dispose();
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
                Id = Guid.NewGuid(),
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
                await Task.Delay(TimeSpan.FromMinutes(1), cancellationToken).ConfigureAwait(false);
                await using var conn = new SqlConnection(db.ConnectionString);
                await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
                await using var cmd = conn.CreateCommand();
                cmd.CommandText = """
                    ;WITH excess AS (
                        SELECT TOP (10000) Id
                        FROM [orders].[LoadOrders]
                        WHERE (SELECT COUNT_BIG(*) FROM [orders].[LoadOrders]) > 50000
                    )
                    DELETE FROM excess;
                    """;
                cmd.CommandTimeout = 30;
                await cmd.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                break;
            }
            catch
            {
                // Best-effort pruning during long soak.
            }
        }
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
}
