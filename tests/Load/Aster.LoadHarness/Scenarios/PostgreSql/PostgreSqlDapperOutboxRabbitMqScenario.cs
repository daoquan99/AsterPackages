using System.Globalization;
using Aster.LoadHarness.Reporting;
using Aster.Messaging;
using Aster.Messaging.Persistence.Dapper;
using Aster.Messaging.Transport.RabbitMQ;
using Dapper;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Aster.LoadHarness.Scenarios.PostgreSql;

/// <summary>
/// <c>outbox.postgresql.dapper.rabbitmq</c>: seed N rows via explicit <see cref="IDapperOutboxPublisher"/> transactions
/// alongside Dapper order writes, drain via <c>OutboxDispatcher</c> to RabbitMQ, and verify end-to-end receipt.
/// </summary>
[LoadScenario("outbox.postgresql.dapper.rabbitmq")]
public sealed class PostgreSqlDapperOutboxRabbitMqScenario : ILoadScenario
{
    private const int SeedRowsPerTransaction = 1_000;

    public async Task<LoadRunResult> RunAsync(LoadOptions options, LoadRunContext context, CancellationToken cancellationToken)
    {
        LoadCapabilities.EnsureOutboxConcurrencySupported(options.OutboxConcurrency);
        LoadCapabilities.EnsurePublishModeSupported(
            options.PublishMode,
            requireNativeRabbitMqBatch: options.PublishMode == PublishMode.Batch);

        var pgContainer = PostgreSqlLoadDatabase.BuildPostgreSqlContainer();
        var rabbitContainer = LoadContainerHelpers.BuildRabbitMqContainer();
        context.RegisterForDisposal(pgContainer);
        context.RegisterForDisposal(rabbitContainer);

        PostgreSqlLoadDatabase? db = null;
        ServiceProvider? warmupProvider = null;
        ServiceProvider? drainProvider = null;

        try
        {
            await Task.WhenAll(
                pgContainer.StartAsync(cancellationToken),
                rabbitContainer.StartAsync(cancellationToken)).ConfigureAwait(false);

            var poolTarget = Math.Max(128, options.OutboxConcurrency + options.ConsumerConcurrency + 32);
            db = await PostgreSqlLoadDatabase.CreateAsync(pgContainer.GetConnectionString(), poolTarget, cancellationToken)
                .ConfigureAwait(false);

            var pgImage = await LoadContainerHelpers.ResolveImageWithDigestAsync(
                PostgreSqlLoadDatabase.PostgreSqlImage,
                cancellationToken).ConfigureAwait(false);
            var brokerImage = await LoadContainerHelpers.ResolveImageWithDigestAsync(
                LoadContainerHelpers.RabbitMqImage,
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
                    rabbitContainer.GetConnectionString(),
                    $"load-pg-dapper-warmup-{Guid.NewGuid():N}",
                    options,
                    warmupRouter);

                await LoadScenarioExecution.StartHostedServicesAsync(warmupProvider, includeOutboxDispatcher: true, cancellationToken)
                    .ConfigureAwait(false);

                await SeedOutboxAsync(warmupProvider, db.ConnectionString, options.Warmup, warmupRunId, padding, cancellationToken)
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
                rabbitContainer.GetConnectionString(),
                $"load-pg-dapper-drain-{Guid.NewGuid():N}",
                options,
                drainRouter);

            await LoadScenarioExecution.StartHostedServicesAsync(drainProvider, includeOutboxDispatcher: false, cancellationToken)
                .ConfigureAwait(false);

            await SeedOutboxAsync(drainProvider, db.ConnectionString, options.Messages, measuredRunId, padding, cancellationToken)
                .ConfigureAwait(false);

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
                "outbox.postgresql.dapper.rabbitmq",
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
            await LoadContainerHelpers.DisposeQuietlyAsync(rabbitContainer).ConfigureAwait(false);
            await LoadContainerHelpers.DisposeQuietlyAsync(pgContainer).ConfigureAwait(false);
        }
    }

    private static async Task SeedOutboxAsync(
        IServiceProvider services,
        string connectionString,
        long messageCount,
        string runId,
        string padding,
        CancellationToken cancellationToken)
    {
        var outbox = services.GetRequiredService<IDapperOutboxPublisher>();
        long nextSeq = 0;

        while (nextSeq < messageCount)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var txBatch = (int)Math.Min(SeedRowsPerTransaction, messageCount - nextSeq);

            await using var conn = new NpgsqlConnection(connectionString);
            await conn.OpenAsync(cancellationToken).ConfigureAwait(false);
            await using var tx = await conn.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);

            for (var i = 0; i < txBatch; i++)
            {
                var seq = nextSeq + i;
                var key = string.Create(CultureInfo.InvariantCulture, $"{runId}:{seq}");
                await conn.ExecuteAsync(
                    "INSERT INTO \"orders\".\"LoadOrders\" (\"Id\", \"OrderNumber\", \"Amount\") VALUES (@Id, @OrderNumber, @Amount);",
                    new { Id = Guid.NewGuid(), OrderNumber = key, Amount = 100.00m + (seq % 100) },
                    tx).ConfigureAwait(false);

                var msg = LoadPayloadHelper.CreateMessage(runId, seq, padding);
                await outbox.EnqueueAsync(
                    conn,
                    tx,
                    msg,
                    new DapperOutboxPublishOptions { MessageId = key },
                    cancellationToken).ConfigureAwait(false);
            }

            await tx.CommitAsync(cancellationToken).ConfigureAwait(false);
            nextSeq += txBatch;
        }
    }

    private static ServiceProvider BuildDrainProvider(
        string dbConnectionString,
        string rabbitConnectionString,
        string endpointName,
        LoadOptions options,
        LoadTrackerRouter router)
    {
        var services = new ServiceCollection();
        services.AddSingleton(router);
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<RabbitMqTransport>("rabbit", t =>
            {
                t.ConnectionString(rabbitConnectionString);
                t.PublisherConfirms = true;
                LoadCapabilities.ApplyRabbitMqOptions(t, options);
            });
            m.AddConsumer<LoadTestConsumer>();
            m.ConfigureEndpoint<LoadTestConsumer>(e =>
            {
                e.Name = endpointName;
                e.Transport = "rabbit";
                e.ConcurrentMessageLimit = options.ConsumerConcurrency;
                e.PrefetchCount = options.ResolveRabbitPrefetch(options.Prefetch);
            });
        });
        services.AddAsterDapperPostgreSql(dbConnectionString, o => o.DefaultTransport = "rabbit");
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
