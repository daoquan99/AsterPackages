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

namespace Aster.LoadHarness.Scenarios.Chaos;

/// <summary>
/// <c>chaos.outbox.sqlserver.rabbitmq</c>: live SQL Server outbox + RabbitMQ drain under connection kill, 30s pause, and restart.
/// </summary>
[LoadScenario("chaos.outbox.sqlserver.rabbitmq")]
public sealed class ChaosOutboxSqlServerRabbitMqScenario : ILoadScenario
{
    private const double DefaultChaosRateMsgPerSec = 100.0;

    public async Task<LoadRunResult> RunAsync(LoadOptions options, LoadRunContext context, CancellationToken cancellationToken)
    {
        var sqlContainer = await LoadContainerHelpers.StartWithFixedPortRetryAsync(
            port => LoadContainerHelpers.BuildSqlServerContainer(
                fixedHostPort: port,
                sqlMemoryMb: options.ResolveSqlMemoryMb(),
                containerMemoryMb: options.ResolveContainerMemoryMb()),
            context,
            cancellationToken).ConfigureAwait(false);

        var rabbitContainer = await LoadContainerHelpers.StartWithFixedPortRetryAsync(
            port => LoadContainerHelpers.BuildRabbitMqContainer(exposeManagement: false, fixedAmqpPort: port),
            context,
            cancellationToken).ConfigureAwait(false);

        SqlServerLoadDatabase? db = null;
        ServiceProvider? provider = null;
        var router = new LoadTrackerRouter();
        var runId = $"chaos-sql-rmq-{Guid.NewGuid():N}";
        var tracker = new SoakSequenceTracker();
        router.Register(runId, tracker);

        try
        {
            var outboxConcurrency = options.ResolveOutboxConcurrency();
            var outboxBatch = options.ResolveOutboxBatch();
            var prefetch = options.ResolveRabbitPrefetch(256);
            var poolTarget = Math.Max(128, outboxConcurrency + options.ConsumerConcurrency + 32);

            db = await SqlServerLoadDatabase.CreateAsync(sqlContainer.GetConnectionString(), poolTarget, cancellationToken)
                .ConfigureAwait(false);

            var sqlImage = await LoadContainerHelpers.ResolveImageWithDigestAsync(
                LoadContainerHelpers.SqlServerImage,
                cancellationToken).ConfigureAwait(false);
            var brokerImage = await LoadContainerHelpers.ResolveImageWithDigestAsync(
                LoadContainerHelpers.RabbitMqImage,
                cancellationToken).ConfigureAwait(false);
            var combinedImage = $"{sqlImage}; {brokerImage}";

            var epName = $"chaos-sql-rmq-{Guid.NewGuid():N}";

            var services = new ServiceCollection();
            services.AddSingleton(router);
            services.AddDbContext<LoadOrdersDbContext>(o => o.UseSqlServer(db.ConnectionString));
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
                o.PollInterval = TimeSpan.FromMilliseconds(50);
                o.LeaseDuration = TimeSpan.FromSeconds(30);
                o.PublishTimeout = TimeSpan.FromSeconds(10);
                o.MaxAttempts = 25;
                o.StatisticsInterval = TimeSpan.Zero;
            });

            provider = services.BuildServiceProvider();
            await LoadScenarioExecution.StartHostedServicesAsync(provider, includeOutboxDispatcher: true, cancellationToken)
                .ConfigureAwait(false);

            var padding = LoadPayloadHelper.CreatePadding(options.PayloadBytes);
            var masterConnStr = sqlContainer.GetConnectionString();
            var targetLabel = options.ChaosTarget switch
            {
                ChaosTarget.Broker => "broker(rabbitmq)",
                ChaosTarget.Both => "both(sqlserver+rabbitmq)",
                _ => "db(sqlserver)",
            };

            return await ChaosLoadRunner.RunAsync(
                "chaos.outbox.sqlserver.rabbitmq",
                targetLabel,
                options,
                context,
                tracker,
                combinedImage,
                DefaultChaosRateMsgPerSec,
                publishOrEnqueueOneAsync: async (seq, ct) =>
                {
                    await using var scope = provider.CreateAsyncScope();
                    var scopedDb = scope.ServiceProvider.GetRequiredService<LoadOrdersDbContext>();
                    var outbox = scope.ServiceProvider.GetRequiredService<IOutboxPublisher<LoadOrdersDbContext>>();
                    var messageId = string.Create(CultureInfo.InvariantCulture, $"{runId}:{seq}");

                    scopedDb.Orders.Add(new LoadOrderEntity
                    {
                        Id = Guid.NewGuid(),
                        OrderNumber = messageId,
                        Amount = 100.00m + (seq % 100),
                    });

                    await outbox.EnqueueAsync(
                        scopedDb,
                        LoadPayloadHelper.CreateMessage(runId, seq, padding),
                        new OutboxPublishOptions { MessageId = messageId },
                        ct).ConfigureAwait(false);

                    try
                    {
                        await scopedDb.SaveChangesAsync(ct).ConfigureAwait(false);
                    }
                    catch (DbUpdateException ex) when (IsSqlDuplicateKey(ex))
                    {
                        // Phantom commit occurred right before connection drop; row is already durably enqueued.
                    }
                },
                injectFaultAsync: async (fault, _, ct) =>
                {
                    var hitDb = options.ChaosTarget is ChaosTarget.Auto or ChaosTarget.Db or ChaosTarget.Both;
                    var hitBroker = options.ChaosTarget is ChaosTarget.Broker or ChaosTarget.Both;
                    var notes = new List<string>();

                    switch (fault)
                    {
                        case "kill-connection":
                            if (hitDb)
                            {
                                await ChaosDockerHelpers.KillSqlServerConnectionsAsync(masterConnStr, db.DatabaseName, ct)
                                    .ConfigureAwait(false);
                                notes.Add("sqlserver KILL spids");
                            }
                            if (hitBroker)
                            {
                                await ChaosDockerHelpers.KillRabbitMqConnectionsAsync(rabbitContainer, ct)
                                    .ConfigureAwait(false);
                                notes.Add("rabbitmq close_all_connections");
                            }
                            return string.Join(" + ", notes);
                        case "pause":
                            if (hitDb && hitBroker)
                            {
                                await Task.WhenAll(
                                    ChaosDockerHelpers.PauseAndUnpauseContainerAsync(sqlContainer, TimeSpan.FromSeconds(options.ChaosPauseSeconds), ct),
                                    ChaosDockerHelpers.PauseAndUnpauseContainerAsync(rabbitContainer, TimeSpan.FromSeconds(options.ChaosPauseSeconds), ct))
                                    .ConfigureAwait(false);
                                return $"docker pause both {options.ChaosPauseSeconds}s";
                            }
                            var containerToPause = hitDb ? (DotNet.Testcontainers.Containers.IContainer)sqlContainer : rabbitContainer;
                            await ChaosDockerHelpers.PauseAndUnpauseContainerAsync(
                                containerToPause,
                                TimeSpan.FromSeconds(options.ChaosPauseSeconds),
                                ct).ConfigureAwait(false);
                            return $"docker pause {options.ChaosPauseSeconds}s";
                        case "restart":
                            if (hitDb)
                            {
                                await ChaosDockerHelpers.RestartContainerAsync(sqlContainer, ct).ConfigureAwait(false);
                                notes.Add("docker restart sqlserver");
                            }
                            if (hitBroker)
                            {
                                await ChaosDockerHelpers.RestartContainerAsync(rabbitContainer, ct).ConfigureAwait(false);
                                notes.Add("docker restart rabbitmq");
                            }
                            return string.Join(" + ", notes);
                        default:
                            throw new ArgumentOutOfRangeException(nameof(fault), fault, "Unsupported chaos fault.");
                    }
                },
                postDrainVerificationAsync: ct =>
                    LoadContainerHelpers.WaitUntilAsync(
                        async () =>
                        {
                            try
                            {
                                var remaining = await db.QueryCountAsync(
                                    "SELECT COUNT_BIG(*) FROM [messaging].[OutboxDeliveries] WHERE Status <> 2;",
                                    ct).ConfigureAwait(false);
                                return remaining == 0;
                            }
                            catch (SqlException) when (!ct.IsCancellationRequested)
                            {
                                return false;
                            }
                        },
                        options.ChaosRecoveryTimeout,
                        "Timed out waiting for SQL Server OutboxDeliveries to drain to Status = 2.",
                        ct),
                cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            router.Unregister(runId);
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

    private static bool IsSqlDuplicateKey(DbUpdateException ex)
    {
        for (Exception? cur = ex; cur is not null; cur = cur.InnerException)
        {
            if (cur is SqlException sqlEx && sqlEx.Number is 2601 or 2627)
            {
                return true;
            }
        }

        return false;
    }
}
