using System.Diagnostics;
using System.Globalization;
using Aster.LoadHarness.Reporting;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.MongoDb;
using DotNet.Testcontainers.Containers;
using Microsoft.Extensions.DependencyInjection;
using MongoDB.Bson;
using MongoDB.Driver;
using Testcontainers.MongoDb;

namespace Aster.LoadHarness.Scenarios.MongoDb;

/// <summary>
/// Ephemeral MongoDB replica-set database lifecycle and outbox drain helpers for MongoDB load scenarios.
/// </summary>
public sealed class MongoLoadDatabase : IAsyncDisposable
{
    public const string MongoImage = "mongo:8.0";

    private MongoLoadDatabase(IMongoClient client, string databaseName, string connectionString)
    {
        Client = client;
        DatabaseName = databaseName;
        ConnectionString = connectionString;
    }

    public IMongoClient Client { get; }
    public string DatabaseName { get; }
    public string ConnectionString { get; }

    public static MongoDbContainer BuildMongoContainer()
        => LoadRunContext.ApplyContainerLimits<MongoDbBuilder, MongoDbContainer, MongoDbConfiguration>(
                new MongoDbBuilder(MongoImage)
                    .WithReplicaSet("rs0"))
            .Build();

    public static async Task<MongoLoadDatabase> CreateAsync(
        string connectionString,
        int minPoolSize,
        CancellationToken cancellationToken)
    {
        var settings = MongoClientSettings.FromConnectionString(connectionString);
        settings.MaxConnectionPoolSize = Math.Max(128, minPoolSize);
        settings.ConnectTimeout = TimeSpan.FromSeconds(30);
        var client = new MongoClient(settings);

        var dbName = $"aster_load_{Guid.NewGuid():N}";
        await WaitForReplicaSetPrimaryAsync(client, cancellationToken).ConfigureAwait(false);
        await client.GetDatabase(dbName).CreateCollectionAsync("orders", cancellationToken: cancellationToken)
            .ConfigureAwait(false);
        return new MongoLoadDatabase(client, dbName, connectionString);
    }

    public async Task<long> CountOutboxByPrefixAndStatusAsync(string prefix, int? status, CancellationToken cancellationToken)
    {
        var coll = Client.GetDatabase(DatabaseName).GetCollection<BsonDocument>("aster_outbox");
        var filter = Builders<BsonDocument>.Filter.Regex("env.id", new BsonRegularExpression($"^{System.Text.RegularExpressions.Regex.Escape(prefix)}"));
        if (status.HasValue)
        {
            filter = Builders<BsonDocument>.Filter.And(filter, Builders<BsonDocument>.Filter.Eq("status", status.Value));
        }

        return await coll.CountDocumentsAsync(filter, cancellationToken: cancellationToken).ConfigureAwait(false);
    }

    public async Task<long> CountOutboxByStatusAsync(int status, CancellationToken cancellationToken)
    {
        var coll = Client.GetDatabase(DatabaseName).GetCollection<BsonDocument>("aster_outbox");
        return await coll.CountDocumentsAsync(
            Builders<BsonDocument>.Filter.Eq("status", status),
            cancellationToken: cancellationToken).ConfigureAwait(false);
    }

    public async Task<long> CountOrdersByPrefixAsync(string prefix, CancellationToken cancellationToken)
    {
        var coll = Client.GetDatabase(DatabaseName).GetCollection<BsonDocument>("orders");
        var filter = Builders<BsonDocument>.Filter.Regex("_id", new BsonRegularExpression($"^{System.Text.RegularExpressions.Regex.Escape(prefix)}"));
        return await coll.CountDocumentsAsync(filter, cancellationToken: cancellationToken).ConfigureAwait(false);
    }

    public ValueTask DisposeAsync()
    {
        Client.Dispose();
        return ValueTask.CompletedTask;
    }

    private static async Task WaitForReplicaSetPrimaryAsync(MongoClient client, CancellationToken cancellationToken)
    {
        var admin = client.GetDatabase("admin");
        var cmd = new BsonDocument("hello", 1);
        for (var i = 0; i < 60; i++)
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                var doc = await admin.RunCommandAsync<BsonDocument>(cmd, cancellationToken: cancellationToken).ConfigureAwait(false);
                if (doc.TryGetValue("isWritablePrimary", out var primary) && primary.IsBoolean && primary.AsBoolean)
                {
                    return;
                }
            }
            catch (Exception) when (i < 59)
            {
            }

            await Task.Delay(500, cancellationToken).ConfigureAwait(false);
        }

        throw new TimeoutException("MongoDB replica set did not become writable primary in time.");
    }
}

internal static class MongoOutboxDrainHelper
{
    public static async Task SeedOutboxAsync(
        IServiceProvider provider,
        IMongoClient client,
        long messageCount,
        string runId,
        string padding,
        CancellationToken cancellationToken)
    {
        const int batchLimit = 1000;
        long nextSeq = 0;

        while (nextSeq < messageCount)
        {
            var txBatch = (int)Math.Min(batchLimit, messageCount - nextSeq);
            await using var scope = provider.CreateAsyncScope();
            var publisher = scope.ServiceProvider.GetRequiredService<IMongoOutboxPublisher>();
            using var session = await client.StartSessionAsync(cancellationToken: cancellationToken).ConfigureAwait(false);
            session.StartTransaction();

            for (var i = 0; i < txBatch; i++)
            {
                var seq = nextSeq + i;
                var msg = LoadPayloadHelper.CreateMessage(runId, seq, padding);
                var messageId = string.Create(CultureInfo.InvariantCulture, $"{runId}:{seq}");

                await publisher.EnqueueAsync(
                    session,
                    msg,
                    new MongoOutboxPublishOptions { MessageId = messageId },
                    cancellationToken).ConfigureAwait(false);
            }

            await session.CommitTransactionAsync(cancellationToken).ConfigureAwait(false);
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
        CancellationToken cancellationToken)
    {
        var mongoContainer = MongoLoadDatabase.BuildMongoContainer();
        context.RegisterForDisposal(mongoContainer);
        context.RegisterForDisposal(brokerContainer);

        MongoLoadDatabase? db = null;
        ServiceProvider? warmupProvider = null;
        ServiceProvider? drainProvider = null;

        try
        {
            await Task.WhenAll(
                mongoContainer.StartAsync(cancellationToken),
                brokerContainer.StartAsync(cancellationToken)).ConfigureAwait(false);

            var poolTarget = Math.Max(128, options.OutboxConcurrency + options.ConsumerConcurrency + 32);
            db = await MongoLoadDatabase.CreateAsync(mongoContainer.GetConnectionString(), poolTarget, cancellationToken)
                .ConfigureAwait(false);

            var mongoImage = await LoadContainerHelpers.ResolveImageWithDigestAsync(
                MongoLoadDatabase.MongoImage,
                cancellationToken).ConfigureAwait(false);
            var brokerImage = await LoadContainerHelpers.ResolveImageWithDigestAsync(
                brokerImageTag,
                cancellationToken).ConfigureAwait(false);
            var combinedImage = $"{mongoImage}; {brokerImage}";

            var padding = LoadPayloadHelper.CreatePadding(options.PayloadBytes);

            if (options.Warmup > 0)
            {
                var warmupRouter = new LoadTrackerRouter();
                var warmupRunId = $"w-{Guid.NewGuid():N}";
                var warmupTracker = new LoadCorrectnessTracker(options.Warmup);
                warmupRouter.Register(warmupRunId, warmupTracker);

                warmupProvider = BuildDrainProvider(
                    db.Client,
                    db.DatabaseName,
                    transportName,
                    $"load-warmup-{Guid.NewGuid():N}",
                    options,
                    warmupRouter,
                    configureTransport);

                await LoadScenarioExecution.StartHostedServicesAsync(warmupProvider, includeOutboxDispatcher: true, cancellationToken)
                    .ConfigureAwait(false);

                await SeedOutboxAsync(warmupProvider, db.Client, options.Warmup, warmupRunId, padding, cancellationToken)
                    .ConfigureAwait(false);
                await warmupTracker.AllUniqueReceivedTask.WaitAsync(cancellationToken).ConfigureAwait(false);
                await LoadContainerHelpers.WaitUntilAsync(
                    async () => await db.CountOutboxByStatusAsync(2, cancellationToken).ConfigureAwait(false) >= options.Warmup,
                    TimeSpan.FromSeconds(60),
                    "mongo warmup outbox drain",
                    cancellationToken).ConfigureAwait(false);

                await LoadScenarioExecution.StopHostedServicesQuietlyAsync(warmupProvider).ConfigureAwait(false);
                await LoadContainerHelpers.DisposeQuietlyAsync(warmupProvider).ConfigureAwait(false);
                warmupProvider = null;
            }

            var drainRouter = new LoadTrackerRouter();
            var measuredRunId = $"m-{Guid.NewGuid():N}";
            var tracker = new LoadCorrectnessTracker(options.Messages);
            drainRouter.Register(measuredRunId, tracker);

            drainProvider = BuildDrainProvider(
                db.Client,
                db.DatabaseName,
                transportName,
                $"load-drain-{Guid.NewGuid():N}",
                options,
                drainRouter,
                configureTransport);

            await LoadScenarioExecution.StartHostedServicesAsync(drainProvider, includeOutboxDispatcher: false, cancellationToken)
                .ConfigureAwait(false);

            var seedSw = Stopwatch.StartNew();
            Console.WriteLine($"[outbox] seeding {options.Messages} messages for {scenarioId}...");
            await SeedOutboxAsync(drainProvider, db.Client, options.Messages, measuredRunId, padding, cancellationToken)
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
                    await LoadContainerHelpers.WaitUntilAsync(
                        async () => await db.CountOutboxByStatusAsync(2, cancellationToken).ConfigureAwait(false) >= totalExpectedPublished,
                        TimeSpan.FromSeconds(120),
                        "mongo measured outbox drain",
                        cancellationToken).ConfigureAwait(false);
                }).ConfigureAwait(false);
            context.ClearActiveTracker();
            Console.WriteLine($"[outbox] drain done ({options.Messages} messages in {delta.ElapsedSeconds:F2}s, {drainMessagesPerSecond:F1} msg/s)");
            var latency = tracker.GetLatencySummaryMs();

            var publishedForRun = await db.CountOutboxByPrefixAndStatusAsync($"{measuredRunId}:", status: 2, cancellationToken)
                .ConfigureAwait(false);

            var extraOk = publishedForRun == options.Messages;
            var extraReason = extraOk
                ? null
                : $"Expected {options.Messages} published Mongo outbox deliveries for run, found {publishedForRun}.";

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
            await LoadContainerHelpers.DisposeQuietlyAsync(mongoContainer).ConfigureAwait(false);
        }
    }

    private static ServiceProvider BuildDrainProvider(
        IMongoClient client,
        string databaseName,
        string transportName,
        string endpointName,
        LoadOptions options,
        LoadTrackerRouter router,
        Action<AsterMessagingBuilder> configureTransport)
    {
        var services = new ServiceCollection();
        services.AddLogging();
        services.AddSingleton(router);
        services.AddSingleton(client);
        services.AddAsterMessaging(m =>
        {
            configureTransport(m);
            m.AddConsumer<LoadTestConsumer>();
            m.ConfigureEndpoint<LoadTestConsumer>(e =>
            {
                e.Name = endpointName;
                e.Transport = transportName;
                e.ConcurrentMessageLimit = options.ConsumerConcurrency;
                e.PrefetchCount = options.Prefetch;
            });
        });
        services.AddAsterMongoMessaging(o =>
        {
            o.DatabaseName = databaseName;
            o.DefaultTransport = transportName;
        });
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
}
