using System.Globalization;
using Aster.LoadHarness.Reporting;
using Aster.Messaging;
using Aster.Messaging.Persistence.MongoDb;
using Microsoft.Extensions.DependencyInjection;
using MongoDB.Bson;
using MongoDB.Driver;

namespace Aster.LoadHarness.Scenarios.MongoDb;

/// <summary>
/// <c>outbox.mongodb.enqueue-batch</c>: T concurrent writers each committing 1 business document + <c>--batch-size</c> outbox messages per MongoDB transaction.
/// </summary>
[LoadScenario("outbox.mongodb.enqueue-batch")]
public sealed class MongoOutboxEnqueueBatchScenario : ILoadScenario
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
                    options.BatchSize,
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
                options.BatchSize,
                measuredRunId,
                padding,
                tracker,
                cancellationToken).ConfigureAwait(false);

            var delta = LoadRunContext.EndMeasurement(snapshot, options.Messages);
            var latency = tracker.GetLatencySummaryMs();

            var expectedBatches = OutboxEnqueueBatchHelper.CountBatches(options.Messages, options.BatchSize);
            var prefix = $"{measuredRunId}:";
            var outboxDocs = await db.CountOutboxByPrefixAndStatusAsync(prefix, status: null, cancellationToken)
                .ConfigureAwait(false);
            var domainDocs = await db.CountOrdersByPrefixAsync(prefix, cancellationToken)
                .ConfigureAwait(false);

            var atomicMatch = outboxDocs == options.Messages && domainDocs == expectedBatches;
            var failureReason = atomicMatch
                ? null
                : $"Expected {options.Messages} outbox documents and {expectedBatches} domain documents, found domain={domainDocs}, outbox={outboxDocs}.";

            var receivedCount = atomicMatch ? options.Messages : Math.Min(outboxDocs, options.Messages);
            return LoadCorrectnessTracker.EvaluateResult(
                "outbox.mongodb.enqueue-batch",
                1,
                options.Messages,
                receivedCount,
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
        long totalMessages,
        int batchSize,
        string runId,
        string padding,
        LoadCorrectnessTracker? latencyTracker,
        CancellationToken cancellationToken)
    {
        var totalBatches = OutboxEnqueueBatchHelper.CountBatches(totalMessages, batchSize);
        if (totalBatches <= 0)
        {
            return;
        }

        var ordersColl = db.Client.GetDatabase(db.DatabaseName).GetCollection<BsonDocument>("orders");
        var workerCount = (int)Math.Min(writers, totalBatches);
        long nextBatch = -1;
        var tasks = new Task[workerCount];

        for (var w = 0; w < workerCount; w++)
        {
            tasks[w] = Task.Run(async () =>
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    var batchIndex = Interlocked.Increment(ref nextBatch);
                    if (batchIndex >= totalBatches)
                    {
                        break;
                    }

                    var (startSeq, count) = OutboxEnqueueBatchHelper.GetBatchSlice(batchIndex, totalMessages, batchSize);
                    var batchMessages = new LoadTestMessage[count];
                    var keys = new Dictionary<long, string>(count);
                    for (var i = 0; i < count; i++)
                    {
                        var seq = startSeq + i;
                        batchMessages[i] = LoadPayloadHelper.CreateMessage(runId, seq, padding);
                        keys[seq] = string.Create(CultureInfo.InvariantCulture, $"{runId}:{seq}");
                    }

                    var orderKey = string.Create(CultureInfo.InvariantCulture, $"{runId}:b:{batchIndex}");

                    await using var scope = provider.CreateAsyncScope();
                    var publisher = scope.ServiceProvider.GetRequiredService<IMongoOutboxBatchPublisher>();
                    using var session = await db.Client.StartSessionAsync(cancellationToken: cancellationToken).ConfigureAwait(false);
                    session.StartTransaction();

                    await ordersColl.InsertOneAsync(
                        session,
                        new BsonDocument
                        {
                            ["_id"] = orderKey,
                            ["orderNumber"] = orderKey,
                            ["amount"] = (double)(100.00m + (batchIndex % 100))
                        },
                        cancellationToken: cancellationToken).ConfigureAwait(false);

                    await publisher.EnqueueBatchAsync(
                        session,
                        batchMessages,
                        msg => new MongoOutboxPublishOptions { MessageId = keys[msg.Sequence] },
                        cancellationToken).ConfigureAwait(false);

                    await session.CommitTransactionAsync(cancellationToken).ConfigureAwait(false);
                    if (latencyTracker is not null)
                    {
                        for (var i = 0; i < count; i++)
                        {
                            latencyTracker.RecordLatencySample(batchMessages[i].SentTimestamp);
                        }
                    }
                }
            }, cancellationToken);
        }

        await Task.WhenAll(tasks).ConfigureAwait(false);
    }
}
