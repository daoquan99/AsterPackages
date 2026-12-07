using System.Globalization;
using Aster.LoadHarness.Reporting;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.Dapper;
using Dapper;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.LoadHarness.Scenarios.SqlServer;

/// <summary>
/// <c>inbox.sqlserver.dapper</c>: consume with configurable duplicate ratio comparing <c>insert-first</c>
/// vs <c>check-first</c> using the SQL Server Dapper inbox middleware and <see cref="IDapperConsumeSession"/>.
/// </summary>
[LoadScenario("inbox.sqlserver.dapper")]
public sealed class SqlServerDapperInboxScenario : ILoadScenario
{
    public async Task<LoadRunResult> RunAsync(LoadOptions options, LoadRunContext context, CancellationToken cancellationToken)
    {
        LoadCapabilities.EnsureInboxCheckSupported(options.InboxCheck);
        LoadCapabilities.EnsurePublishModeSupported(options.PublishMode);

        var container = LoadContainerHelpers.BuildSqlServerContainer(
            sqlMemoryMb: options.ResolveSqlMemoryMb(),
            containerMemoryMb: options.ResolveContainerMemoryMb());
        context.RegisterForDisposal(container);

        SqlServerLoadDatabase? db = null;
        ServiceProvider? provider = null;

        try
        {
            await container.StartAsync(cancellationToken).ConfigureAwait(false);
            var minPoolSize = Math.Max(128, options.ConsumerConcurrency + options.Producers + 32);
            db = await SqlServerLoadDatabase.CreateAsync(container.GetConnectionString(), minPoolSize, cancellationToken)
                .ConfigureAwait(false);
            var imageInfo = await LoadContainerHelpers.ResolveImageWithDigestAsync(
                LoadContainerHelpers.SqlServerImage,
                cancellationToken).ConfigureAwait(false);

            var outerRouter = new LoadTrackerRouter();
            var consumerRouter = new LoadTrackerRouter();
            var epName = $"load-dapper-inbox-{Guid.NewGuid():N}";
            var duplicateMode = options.InboxCheck == InboxCheckMode.CheckFirst
                ? InboxDuplicateCheck.CheckFirst
                : InboxDuplicateCheck.InsertFirst;

            var services = new ServiceCollection();
            services.AddSingleton(new InboxRouters(outerRouter, consumerRouter));
            services.AddAsterMessaging(m =>
            {
                m.AddTransport<HarnessLocalTransport>("local");
                m.AddConsumer<DapperInboxLoadConsumer>();
                m.ConfigureEndpoint<DapperInboxLoadConsumer>(e =>
                {
                    e.Name = epName;
                    e.Transport = "local";
                    e.ConcurrentMessageLimit = options.ConsumerConcurrency;
                });
                m.UseConsumeMiddleware<InboxOuterObserverMiddleware>(ConsumeMiddlewarePosition.Outer);
            });
            services.AddAsterDapperSqlServer(db.ConnectionString, o => o.DefaultTransport = "local");
            services.AddAsterDapperInbox(o =>
            {
                o.Consumers.Add(typeof(DapperInboxLoadConsumer));
                o.DuplicateCheck = duplicateMode;
            });

            provider = services.BuildServiceProvider();
            await LoadScenarioExecution.StartHostedServicesAsync(provider, includeOutboxDispatcher: false, cancellationToken)
                .ConfigureAwait(false);

            var padding = LoadPayloadHelper.CreatePadding(options.PayloadBytes);

            if (options.Warmup > 0)
            {
                var warmupRunId = $"w-{Guid.NewGuid():N}";
                var (warmupUnique, _) = ComputeUniqueCount(options.Warmup, options.InboxDuplicates);
                var warmupOuter = new LoadCorrectnessTracker(warmupUnique, options.Warmup);
                var warmupConsumer = new LoadCorrectnessTracker(warmupUnique);
                outerRouter.Register(warmupRunId, warmupOuter);
                consumerRouter.Register(warmupRunId, warmupConsumer);

                try
                {
                    await PublishInboxWorkloadAsync(
                        provider,
                        options.Producers,
                        options.Warmup,
                        warmupUnique,
                        warmupRunId,
                        padding,
                        cancellationToken).ConfigureAwait(false);

                    await Task.WhenAll(warmupOuter.AllDeliveriesCompletedTask, warmupConsumer.AllUniqueReceivedTask)
                        .WaitAsync(cancellationToken)
                        .ConfigureAwait(false);
                }
                finally
                {
                    outerRouter.Unregister(warmupRunId);
                    consumerRouter.Unregister(warmupRunId);
                }
            }

            var measuredRunId = $"m-{Guid.NewGuid():N}";
            var (uniqueCount, duplicateCount) = ComputeUniqueCount(options.Messages, options.InboxDuplicates);
            var outerTracker = new LoadCorrectnessTracker(uniqueCount, options.Messages);
            var consumerTracker = new LoadCorrectnessTracker(uniqueCount);
            outerRouter.Register(measuredRunId, outerTracker);
            consumerRouter.Register(measuredRunId, consumerTracker);

            try
            {
                var snapshot = LoadRunContext.BeginMeasurement();

                var publishTask = PublishInboxWorkloadAsync(
                    provider,
                    options.Producers,
                    options.Messages,
                    uniqueCount,
                    measuredRunId,
                    padding,
                    cancellationToken);

                await Task.WhenAll(publishTask, outerTracker.AllDeliveriesCompletedTask, consumerTracker.AllUniqueReceivedTask)
                    .WaitAsync(cancellationToken)
                    .ConfigureAwait(false);

                var delta = LoadRunContext.EndMeasurement(snapshot, options.Messages);
                var latency = outerTracker.GetLatencySummaryMs();

                var prefix = $"{measuredRunId}:%";
                var dbInboxCount = await db.QueryCountByPrefixAsync(
                    "SELECT COUNT(*) FROM [messaging].[InboxMessages] WHERE MessageId LIKE @prefix;",
                    prefix,
                    cancellationToken).ConfigureAwait(false);
                var dbBusinessCount = await db.QueryCountByPrefixAsync(
                    "SELECT COUNT(*) FROM [orders].[LoadInboxEntries] WHERE OrderNumber LIKE @prefix;",
                    prefix,
                    cancellationToken).ConfigureAwait(false);

                var exactBusinessOnce = dbInboxCount == uniqueCount && dbBusinessCount == uniqueCount;
                var failureReason = exactBusinessOnce
                    ? null
                    : $"Inbox idempotency mismatch: expected {uniqueCount}, dbInbox={dbInboxCount}, dbBusiness={dbBusinessCount}.";

                return LoadCorrectnessTracker.EvaluateResult(
                    "inbox.sqlserver.dapper",
                    1,
                    uniqueCount,
                    dbBusinessCount,
                    duplicateCount,
                    delta,
                    latency,
                    imageInfo,
                    exactBusinessOnce,
                    failureReason);
            }
            finally
            {
                outerRouter.Unregister(measuredRunId);
                consumerRouter.Unregister(measuredRunId);
            }
        }
        finally
        {
            await LoadScenarioExecution.StopHostedServicesQuietlyAsync(provider).ConfigureAwait(false);
            await LoadContainerHelpers.DisposeQuietlyAsync(provider).ConfigureAwait(false);
            await LoadContainerHelpers.DisposeQuietlyAsync(db).ConfigureAwait(false);
            await LoadContainerHelpers.DisposeQuietlyAsync(container).ConfigureAwait(false);
        }
    }

    private static (long UniqueCount, long DuplicateCount) ComputeUniqueCount(long totalMessages, double duplicateRatio)
    {
        if (totalMessages <= 0)
        {
            return (0, 0);
        }

        var unique = Math.Clamp((long)Math.Round(totalMessages * (1.0 - duplicateRatio)), 1L, totalMessages);
        return (unique, totalMessages - unique);
    }

    private static async Task PublishInboxWorkloadAsync(
        IServiceProvider provider,
        int producers,
        long totalDeliveries,
        long uniqueCount,
        string runId,
        string padding,
        CancellationToken cancellationToken)
    {
        var publishEndpoint = provider.GetRequiredService<IPublishEndpoint>();

        await PublishRangeAsync(publishEndpoint, producers, 0, uniqueCount, uniqueCount, runId, padding, cancellationToken)
            .ConfigureAwait(false);

        if (totalDeliveries > uniqueCount)
        {
            await PublishRangeAsync(
                publishEndpoint,
                producers,
                uniqueCount,
                totalDeliveries,
                uniqueCount,
                runId,
                padding,
                cancellationToken).ConfigureAwait(false);
        }
    }

    private static async Task PublishRangeAsync(
        IPublishEndpoint publishEndpoint,
        int producers,
        long startIndex,
        long endExclusive,
        long uniqueCount,
        string runId,
        string padding,
        CancellationToken cancellationToken)
    {
        var count = endExclusive - startIndex;
        if (count <= 0)
        {
            return;
        }

        var workerCount = (int)Math.Min(producers, count);
        var next = startIndex - 1;
        var tasks = new Task[workerCount];

        for (var w = 0; w < workerCount; w++)
        {
            tasks[w] = Task.Run(async () =>
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    var idx = Interlocked.Increment(ref next);
                    if (idx >= endExclusive)
                    {
                        break;
                    }

                    var seq = idx < uniqueCount ? idx : (idx - uniqueCount) % uniqueCount;
                    var msg = LoadPayloadHelper.CreateMessage(runId, seq, padding);
                    await publishEndpoint.Publish(
                        msg,
                        new PublishOptions
                        {
                            MessageId = string.Create(CultureInfo.InvariantCulture, $"{runId}:{seq}"),
                        },
                        cancellationToken).ConfigureAwait(false);
                }
            }, cancellationToken);
        }

        await Task.WhenAll(tasks).ConfigureAwait(false);
    }

    private sealed record InboxRouters(LoadTrackerRouter OuterRouter, LoadTrackerRouter ConsumerRouter);

    private sealed class InboxOuterObserverMiddleware(IMessageSerializer serializer, InboxRouters routers) : IConsumeMiddleware
    {
        public async Task Invoke(ConsumeMiddlewareContext context, Func<Task> next)
        {
            var decoded = (LoadTestMessage)serializer.Deserialize(context.ConsumeContext.Envelope.Body, typeof(LoadTestMessage));
            await next().ConfigureAwait(false);
            routers.OuterRouter.TryRouteCompletion(decoded);
        }
    }

    private sealed class DapperInboxLoadConsumer(IDapperConsumeSession session, InboxRouters routers) : IConsumer<LoadTestMessage>
    {
        public async Task Consume(ConsumeContext<LoadTestMessage> context)
        {
            var msg = context.Message;
            await session.Connection!.ExecuteAsync(
                "INSERT INTO [orders].[LoadInboxEntries] ([Id], [OrderNumber], [CreatedAtUtc]) VALUES (@Id, @OrderNumber, @CreatedAtUtc);",
                new
                {
                    Id = Guid.NewGuid(),
                    OrderNumber = string.Create(CultureInfo.InvariantCulture, $"{msg.RunId}:{msg.Sequence}"),
                    CreatedAtUtc = DateTime.UtcNow,
                },
                session.Transaction).ConfigureAwait(false);
            routers.ConsumerRouter.TryRoute(msg, recordLatency: false);
        }
    }
}
