using System.Globalization;
using Aster.LoadHarness.Reporting;
using Aster.Messaging;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.SqlServer;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.LoadHarness.Scenarios.SqlServer;

/// <summary>
/// <c>outbox.sqlserver.enqueue</c>: T concurrent writers each committing 1 domain row + 1 outbox enqueue per transaction (§3.2).
/// </summary>
[LoadScenario("outbox.sqlserver.enqueue")]
public sealed class SqlServerOutboxEnqueueScenario : ILoadScenario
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
            services.AddDbContext<LoadOrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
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
                measuredRunId,
                padding,
                tracker,
                cancellationToken).ConfigureAwait(false);

            var delta = LoadRunContext.EndMeasurement(snapshot, options.Messages);
            var latency = tracker.GetLatencySummaryMs();

            var prefix = $"{measuredRunId}:%";
            var distinctOutboxMessages = await db.QueryCountByPrefixAsync(
                "SELECT COUNT(DISTINCT MessageId) FROM [messaging].[OutboxMessages] WHERE MessageId LIKE @prefix;",
                prefix,
                cancellationToken).ConfigureAwait(false);
            var domainRows = await db.QueryCountByPrefixAsync(
                "SELECT COUNT(*) FROM [orders].[LoadOrders] WHERE OrderNumber LIKE @prefix;",
                prefix,
                cancellationToken).ConfigureAwait(false);

            var atomicMatch = distinctOutboxMessages == options.Messages && domainRows == options.Messages;
            var failureReason = atomicMatch
                ? null
                : $"Expected {options.Messages} domain and outbox rows, found domain={domainRows}, outbox={distinctOutboxMessages}.";

            return LoadCorrectnessTracker.EvaluateResult(
                "outbox.sqlserver.enqueue",
                1,
                options.Messages,
                Math.Min(distinctOutboxMessages, domainRows),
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
                    var db = scope.ServiceProvider.GetRequiredService<LoadOrdersDbContext>();
                    var outbox = scope.ServiceProvider.GetRequiredService<IOutboxPublisher<LoadOrdersDbContext>>();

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

                    await db.SaveChangesAsync(cancellationToken).ConfigureAwait(false);
                    latencyTracker?.RecordLatencySample(msg.SentTimestamp);
                }
            }, cancellationToken);
        }

        await Task.WhenAll(tasks).ConfigureAwait(false);
    }
}
