using System.Globalization;
using Aster.LoadHarness.Reporting;
using Aster.Messaging;
using Aster.Messaging.Persistence.MongoDb;
using Microsoft.Extensions.DependencyInjection;
using MongoDB.Bson;
using MongoDB.Driver;

namespace Aster.LoadHarness.Scenarios.MongoDb;

/// <summary>
/// <c>outbox.mongodb.enqueue</c>: T concurrent writers each committing 1 business document + 1 outbox enqueue per MongoDB transaction (§3.2).
/// </summary>
[LoadScenario("outbox.mongodb.enqueue")]
public sealed class MongoOutboxEnqueueScenario : ILoadScenario
{
    public async Task<LoadRunResult> RunAsync(LoadOptions options, LoadRunContext context, CancellationToken cancellationToken)
    {
        var container = MongoLoadDatabase.BuildMongoContainer();
        context.RegisterForDisposal(container);

        MongoLoadDatabase? db = null;
        ServiceProvider? provider = null;

        try
        {
            await container.StartAsync(cancellationToken).ConfigureAwait(false);
            var minPoolSize = Math.Max(128, options.Producers + 32);
            db = await MongoLoadDatabase.CreateAsync(container.GetConnectionString(), minPoolSize, cancellationToken)
                .ConfigureAwait(false);
            var imageInfo = await LoadContainerHelpers.ResolveImageWithDigestAsync(
                MongoLoadDatabase.MongoImage,
                cancellationToken).ConfigureAwait(false);

            var services = new ServiceCollection();
            services.AddLogging();
            services.AddSingleton(db.Client);
            services.AddAsterMessaging(m =>
            {
                m.AddTransport<HarnessLocalTransport>("local");
                m.AddMessageContract<LoadTestMessage>();
            });
            services.AddAsterMongoMessaging(o =>
            {
                o.DatabaseName = db.DatabaseName;
                o.DefaultTransport = "local";
            });

            provider = services.BuildServiceProvider();
            await LoadScenarioExecution.StartHostedServicesAsync(provider, includeOutboxDispatcher: false, cancellationToken)
                .ConfigureAwait(false);

            var padding = LoadPayloadHelper.CreatePadding(options.PayloadBytes);

            if (options.Warmup > 0)
            {
                var warmupRunId = $"w-{Guid.NewGuid():N}";
                await RunWritersAsync(
                    provider,
                    db,
                    options.Producers,
                    options.Warmup,
                    warmupRunId,
                    padding,
                    latencyTracker: null,
                    cancellationToken).ConfigureAwait(false);
            }

            var measuredRunId = $"m-{Guid.NewGuid():N}";
            var tracker = new LoadCorrectnessTracker(options.Messages);
            var snapshot = LoadRunContext.BeginMeasurement();

            await RunWritersAsync(
                provider,
                db,
                options.Producers,
                options.Messages,
                measuredRunId,
                padding,
                tracker,
                cancellationToken).ConfigureAwait(false);

            var delta = LoadRunContext.EndMeasurement(snapshot, options.Messages);
            var latency = tracker.GetLatencySummaryMs();

            var prefix = $"{measuredRunId}:";
            var outboxDocs = await db.CountOutboxByPrefixAndStatusAsync(prefix, status: null, cancellationToken)
                .ConfigureAwait(false);
            var domainDocs = await db.CountOrdersByPrefixAsync(prefix, cancellationToken)
                .ConfigureAwait(false);

            var atomicMatch = outboxDocs == options.Messages && domainDocs == options.Messages;
            var failureReason = atomicMatch
                ? null
                : $"Expected {options.Messages} domain and outbox documents, found domain={domainDocs}, outbox={outboxDocs}.";

            return LoadCorrectnessTracker.EvaluateResult(
                "outbox.mongodb.enqueue",
                1,
                options.Messages,
                Math.Min(outboxDocs, domainDocs),
                duplicateMessages: 0,
                delta,
                latency,
                imageInfo,
                atomicMatch,
                failureReason);
        }
        finally
        {
            await LoadScenarioExecution.StopHostedServicesQuietlyAsync(provider).ConfigureAwait(false);
            await LoadContainerHelpers.DisposeQuietlyAsync(provider).ConfigureAwait(false);
            await LoadContainerHelpers.DisposeQuietlyAsync(db).ConfigureAwait(false);
            await LoadContainerHelpers.DisposeQuietlyAsync(container).ConfigureAwait(false);
        }
    }

    private static async Task RunWritersAsync(
        IServiceProvider provider,
        MongoLoadDatabase db,
        int writers,
        long transactionCount,
        string runId,
        string padding,
        LoadCorrectnessTracker? latencyTracker,
        CancellationToken cancellationToken)
    {
        if (transactionCount <= 0)
        {
            return;
        }

        var ordersColl = db.Client.GetDatabase(db.DatabaseName).GetCollection<BsonDocument>("orders");
        var workerCount = (int)Math.Min(writers, transactionCount);
        long nextSeq = -1;
        var tasks = new Task[workerCount];

        for (var w = 0; w < workerCount; w++)
        {
            tasks[w] = Task.Run(async () =>
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    var seq = Interlocked.Increment(ref nextSeq);
                    if (seq >= transactionCount)
                    {
                        break;
                    }

                    var msg = LoadPayloadHelper.CreateMessage(runId, seq, padding);
                    var key = string.Create(CultureInfo.InvariantCulture, $"{runId}:{seq}");

                    await using var scope = provider.CreateAsyncScope();
                    var publisher = scope.ServiceProvider.GetRequiredService<IMongoOutboxPublisher>();
                    using var session = await db.Client.StartSessionAsync(cancellationToken: cancellationToken).ConfigureAwait(false);
                    session.StartTransaction();

                    await ordersColl.InsertOneAsync(
                        session,
                        new BsonDocument
                        {
                            ["_id"] = key,
                            ["orderNumber"] = key,
                            ["amount"] = (double)(100.00m + (seq % 100))
                        },
                        cancellationToken: cancellationToken).ConfigureAwait(false);

                    await publisher.EnqueueAsync(
                        session,
                        msg,
                        new MongoOutboxPublishOptions { MessageId = key },
                        cancellationToken).ConfigureAwait(false);

                    await session.CommitTransactionAsync(cancellationToken).ConfigureAwait(false);
                    latencyTracker?.RecordLatencySample(msg.SentTimestamp);
                }
            }, cancellationToken);
        }

        await Task.WhenAll(tasks).ConfigureAwait(false);
    }
}
