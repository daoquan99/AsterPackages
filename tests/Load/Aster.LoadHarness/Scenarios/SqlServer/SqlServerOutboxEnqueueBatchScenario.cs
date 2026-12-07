using System.Globalization;
using Aster.LoadHarness.Reporting;
using Aster.Messaging;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.LoadHarness.Scenarios.SqlServer;

/// <summary>
/// <c>outbox.sqlserver.enqueue-batch</c>: T concurrent writers each committing 1 domain row + <c>--batch-size</c> outbox messages per transaction.
/// </summary>
[LoadScenario("outbox.sqlserver.enqueue-batch")]
public sealed class SqlServerOutboxEnqueueBatchScenario : ILoadScenario
{
    public async Task<LoadRunResult> RunAsync(LoadOptions options, LoadRunContext context, CancellationToken cancellationToken)
    {
        var container = LoadContainerHelpers.BuildSqlServerContainer(
            sqlMemoryMb: options.ResolveSqlMemoryMb(),
            containerMemoryMb: options.ResolveContainerMemoryMb());
        context.RegisterForDisposal(container);

        SqlServerLoadDatabase? db = null;
        ServiceProvider? provider = null;

        try
        {
            await container.StartAsync(cancellationToken).ConfigureAwait(false);
            var minPoolSize = Math.Max(128, options.Producers + 32);
            db = await SqlServerLoadDatabase.CreateAsync(container.GetConnectionString(), minPoolSize, cancellationToken)
                .ConfigureAwait(false);
            var imageInfo = await LoadContainerHelpers.ResolveImageWithDigestAsync(
                LoadContainerHelpers.SqlServerImage,
                cancellationToken).ConfigureAwait(false);

            var services = new ServiceCollection();
            services.AddDbContext<LoadOrdersDbContext>(o => o.UseSqlServer(db.ConnectionString, sql => sql.EnableRetryOnFailure()));
            services.AddAsterMessaging(m =>
            {
                m.AddTransport<HarnessLocalTransport>("local");
                m.AddMessageContract<LoadTestMessage>();
            });
            services.AddAsterOutbox<LoadOrdersDbContext>(o => o.DefaultTransport = "local");
            services.AddAsterSqlServerOutboxStore(db.ConnectionString);

            provider = services.BuildServiceProvider();
            await LoadScenarioExecution.StartHostedServicesAsync(provider, includeOutboxDispatcher: false, cancellationToken)
                .ConfigureAwait(false);

            var padding = LoadPayloadHelper.CreatePadding(options.PayloadBytes);

            if (options.Warmup > 0)
            {
                var warmupRunId = $"w-{Guid.NewGuid():N}";
                await RunWritersAsync(
                    provider,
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
            var prefix = $"{measuredRunId}:%";
            var distinctOutboxMessages = await db.QueryCountByPrefixAsync(
                "SELECT COUNT(DISTINCT MessageId) FROM [messaging].[OutboxMessages] WHERE MessageId LIKE @prefix;",
                prefix,
                cancellationToken).ConfigureAwait(false);
            var domainRows = await db.QueryCountByPrefixAsync(
                "SELECT COUNT(*) FROM [orders].[LoadOrders] WHERE OrderNumber LIKE @prefix;",
                prefix,
                cancellationToken).ConfigureAwait(false);

            var atomicMatch = distinctOutboxMessages == options.Messages && domainRows == expectedBatches;
            var failureReason = atomicMatch
                ? null
                : $"Expected {options.Messages} outbox rows and {expectedBatches} domain rows, found domain={domainRows}, outbox={distinctOutboxMessages}.";

            var receivedCount = atomicMatch ? options.Messages : Math.Min(distinctOutboxMessages, options.Messages);
            return LoadCorrectnessTracker.EvaluateResult(
                "outbox.sqlserver.enqueue-batch",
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

                    var orderNumber = string.Create(CultureInfo.InvariantCulture, $"{runId}:b:{batchIndex}");

                    await using var scope = provider.CreateAsyncScope();
                    var db = scope.ServiceProvider.GetRequiredService<LoadOrdersDbContext>();
                    var outbox = scope.ServiceProvider.GetRequiredService<IOutboxBatchPublisher<LoadOrdersDbContext>>();

                    db.Orders.Add(new LoadOrderEntity
                    {
                        Id = Guid.NewGuid(),
                        OrderNumber = orderNumber,
                        Amount = 100.00m + (batchIndex % 100),
                    });

                    await outbox.EnqueueBatchAsync(
                        db,
                        batchMessages,
                        msg => new OutboxPublishOptions { MessageId = keys[msg.Sequence] },
                        cancellationToken).ConfigureAwait(false);

                    await db.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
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
