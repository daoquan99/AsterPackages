using System.Globalization;
using Aster.LoadHarness.Reporting;
using Aster.LoadHarness.Scenarios.PostgreSql;
using Aster.Messaging;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Persistence.PostgreSql;
using Aster.Messaging.Transport.RabbitMQ;
using Microsoft.EntityFrameworkCore;
using Microsoft.Extensions.DependencyInjection;
using Npgsql;

namespace Aster.LoadHarness.Scenarios.Chaos;

/// <summary>
/// <c>chaos.outbox.postgresql.rabbitmq</c>: live PostgreSQL outbox + RabbitMQ drain under connection kill, 30s pause, and restart.
/// </summary>
[LoadScenario("chaos.outbox.postgresql.rabbitmq")]
public sealed class ChaosOutboxPostgreSqlRabbitMqScenario : ILoadScenario
{
    private const double DefaultChaosRateMsgPerSec = 100.0;

    public async Task<LoadRunResult> RunAsync(LoadOptions options, LoadRunContext context, CancellationToken cancellationToken)
    {
        var pgContainer = await LoadContainerHelpers.StartWithFixedPortRetryAsync(
            port => LoadContainerHelpers.BuildPostgreSqlContainer(fixedHostPort: port),
            context,
            cancellationToken).ConfigureAwait(false);

        var rabbitContainer = await LoadContainerHelpers.StartWithFixedPortRetryAsync(
            port => LoadContainerHelpers.BuildRabbitMqContainer(exposeManagement: false, fixedAmqpPort: port),
            context,
            cancellationToken).ConfigureAwait(false);

        PostgreSqlLoadDatabase? db = null;
        ServiceProvider? provider = null;
        var router = new LoadTrackerRouter();
        var runId = $"chaos-pg-rmq-{Guid.NewGuid():N}";
        var tracker = new SoakSequenceTracker();
        router.Register(runId, tracker);

        try
        {
            var outboxConcurrency = options.OutboxConcurrencySpecified ? options.OutboxConcurrency : 4;
            var outboxBatch = options.OutboxBatchSpecified ? options.OutboxBatch : 50;
            var prefetch = options.ResolveRabbitPrefetch(256);
            var poolTarget = Math.Max(128, outboxConcurrency + options.ConsumerConcurrency + 32);

            db = await PostgreSqlLoadDatabase.CreateAsync(pgContainer.GetConnectionString(), poolTarget, cancellationToken)
                .ConfigureAwait(false);

            var pgImage = await LoadContainerHelpers.ResolveImageWithDigestAsync(
                LoadContainerHelpers.PostgreSqlImage,
                cancellationToken).ConfigureAwait(false);
            var brokerImage = await LoadContainerHelpers.ResolveImageWithDigestAsync(
                LoadContainerHelpers.RabbitMqImage,
                cancellationToken).ConfigureAwait(false);
            var combinedImage = $"{pgImage}; {brokerImage}";

            var epName = $"chaos-pg-rmq-{Guid.NewGuid():N}";

            var services = new ServiceCollection();
            services.AddSingleton(router);
            services.AddDbContext<PgLoadOrdersDbContext>(o => o.UseNpgsql(db.ConnectionString));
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
            services.AddAsterOutbox<PgLoadOrdersDbContext>(o => o.DefaultTransport = "rabbit");
            services.AddAsterPostgreSqlOutboxStore(db.ConnectionString);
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
            var adminConnStr = pgContainer.GetConnectionString();
            var targetLabel = options.ChaosTarget switch
            {
                ChaosTarget.Broker => "broker(rabbitmq)",
                ChaosTarget.Both => "both(postgresql+rabbitmq)",
                _ => "db(postgresql)",
            };

            return await ChaosLoadRunner.RunAsync(
                "chaos.outbox.postgresql.rabbitmq",
                targetLabel,
                options,
                context,
                tracker,
                combinedImage,
                DefaultChaosRateMsgPerSec,
                publishOrEnqueueOneAsync: async (seq, ct) =>
                {
                    await using var scope = provider.CreateAsyncScope();
                    var scopedDb = scope.ServiceProvider.GetRequiredService<PgLoadOrdersDbContext>();
                    var outbox = scope.ServiceProvider.GetRequiredService<IOutboxPublisher<PgLoadOrdersDbContext>>();
                    var messageId = string.Create(CultureInfo.InvariantCulture, $"{runId}:{seq}");

                    scopedDb.Orders.Add(new PgLoadOrderEntity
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
                    catch (DbUpdateException ex) when (IsPgUniqueViolation(ex))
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
                                await ChaosDockerHelpers.KillPostgreSqlConnectionsAsync(adminConnStr, db.DatabaseName, ct)
                                    .ConfigureAwait(false);
                                notes.Add("postgresql pg_terminate_backend");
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
                                    ChaosDockerHelpers.PauseAndUnpauseContainerAsync(pgContainer, TimeSpan.FromSeconds(options.ChaosPauseSeconds), ct),
                                    ChaosDockerHelpers.PauseAndUnpauseContainerAsync(rabbitContainer, TimeSpan.FromSeconds(options.ChaosPauseSeconds), ct))
                                    .ConfigureAwait(false);
                                return $"docker pause both {options.ChaosPauseSeconds}s";
                            }
                            var containerToPause = hitDb ? (DotNet.Testcontainers.Containers.IContainer)pgContainer : rabbitContainer;
                            await ChaosDockerHelpers.PauseAndUnpauseContainerAsync(
                                containerToPause,
                                TimeSpan.FromSeconds(options.ChaosPauseSeconds),
                                ct).ConfigureAwait(false);
                            return $"docker pause {options.ChaosPauseSeconds}s";
                        case "restart":
                            if (hitDb)
                            {
                                await ChaosDockerHelpers.RestartContainerAsync(pgContainer, ct).ConfigureAwait(false);
                                notes.Add("docker restart postgresql");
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
                                    "SELECT COUNT(*) FROM \"messaging\".\"OutboxDeliveries\" WHERE \"Status\" <> 2;",
                                    ct).ConfigureAwait(false);
                                return remaining == 0;
                            }
                            catch (NpgsqlException) when (!ct.IsCancellationRequested)
                            {
                                return false;
                            }
                        },
                        options.ChaosRecoveryTimeout,
                        "Timed out waiting for PostgreSQL OutboxDeliveries to drain to Status = 2.",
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
            await LoadContainerHelpers.DisposeQuietlyAsync(pgContainer).ConfigureAwait(false);
        }
    }

    private static bool IsPgUniqueViolation(DbUpdateException ex)
    {
        for (Exception? cur = ex; cur is not null; cur = cur.InnerException)
        {
            if (cur is PostgresException pgEx && string.Equals(pgEx.SqlState, "23505", StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }
}
