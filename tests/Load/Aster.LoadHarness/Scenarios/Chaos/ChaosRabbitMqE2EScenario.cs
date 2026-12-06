using System.Globalization;
using Aster.LoadHarness.Reporting;
using Aster.Messaging;
using Aster.Messaging.Transport.RabbitMQ;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.LoadHarness.Scenarios.Chaos;

/// <summary>
/// <c>chaos.rabbitmq.e2e</c>: live RabbitMQ E2E load with connection kill, 30s container pause, and broker restart.
/// </summary>
[LoadScenario("chaos.rabbitmq.e2e")]
public sealed class ChaosRabbitMqE2EScenario : ILoadScenario
{
    private const double DefaultChaosRateMsgPerSec = 250.0;

    public async Task<LoadRunResult> RunAsync(LoadOptions options, LoadRunContext context, CancellationToken cancellationToken)
    {
        var container = await LoadContainerHelpers.StartWithFixedPortRetryAsync(
            port => LoadContainerHelpers.BuildRabbitMqContainer(exposeManagement: false, fixedAmqpPort: port),
            context,
            cancellationToken).ConfigureAwait(false);

        ServiceProvider? provider = null;
        var router = new LoadTrackerRouter();
        var runId = $"chaos-rmq-{Guid.NewGuid():N}";
        var tracker = new SoakSequenceTracker();
        router.Register(runId, tracker);

        try
        {
            var uri = container.GetConnectionString();
            var imageInfo = await LoadContainerHelpers.ResolveImageWithDigestAsync(
                LoadContainerHelpers.RabbitMqImage,
                cancellationToken).ConfigureAwait(false);

            var epName = $"chaos-rmq-e2e-{Guid.NewGuid():N}";
            var prefetch = options.PrefetchSpecified ? options.Prefetch : 256;

            var services = new ServiceCollection();
            services.AddSingleton(router);
            services.AddAsterMessaging(m =>
            {
                m.AddTransport<RabbitMqTransport>("rmq", t =>
                {
                    t.ConnectionString(uri);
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
                    e.Transport = "rmq";
                    e.PrefetchCount = prefetch;
                    e.ConcurrentMessageLimit = options.ConsumerConcurrency;
                });
            });

            provider = services.BuildServiceProvider();
            await LoadScenarioExecution.StartHostedServicesAsync(provider, includeOutboxDispatcher: false, cancellationToken)
                .ConfigureAwait(false);

            var publishEndpoint = provider.GetRequiredService<IPublishEndpoint>();
            var padding = LoadPayloadHelper.CreatePadding(options.PayloadBytes);

            return await ChaosLoadRunner.RunAsync(
                "chaos.rabbitmq.e2e",
                "broker(rabbitmq)",
                options,
                context,
                tracker,
                imageInfo,
                DefaultChaosRateMsgPerSec,
                publishOrEnqueueOneAsync: (seq, ct) =>
                {
                    var msg = LoadPayloadHelper.CreateMessage(runId, seq, padding);
                    return publishEndpoint.Publish(
                        msg,
                        new PublishOptions
                        {
                            MessageId = string.Create(CultureInfo.InvariantCulture, $"{runId}:{seq}"),
                        },
                        ct);
                },
                injectFaultAsync: async (fault, _, ct) =>
                {
                    switch (fault)
                    {
                        case "kill-connection":
                            await ChaosDockerHelpers.KillRabbitMqConnectionsAsync(container, ct).ConfigureAwait(false);
                            return "rabbitmqctl close_all_connections";
                        case "pause":
                            await ChaosDockerHelpers.PauseAndUnpauseContainerAsync(
                                container,
                                TimeSpan.FromSeconds(options.ChaosPauseSeconds),
                                ct).ConfigureAwait(false);
                            return $"docker pause {options.ChaosPauseSeconds}s";
                        case "restart":
                            await ChaosDockerHelpers.RestartContainerAsync(container, ct).ConfigureAwait(false);
                            return "docker restart";
                        default:
                            throw new ArgumentOutOfRangeException(nameof(fault), fault, "Unsupported chaos fault.");
                    }
                },
                postDrainVerificationAsync: null,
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

            await LoadContainerHelpers.DisposeQuietlyAsync(container).ConfigureAwait(false);
        }
    }
}
