using System.Globalization;
using Aster.LoadHarness.Reporting;
using Aster.Messaging;
using Aster.Messaging.Transport.Kafka;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.LoadHarness.Scenarios.Chaos;

/// <summary>
/// <c>chaos.kafka.e2e</c>: live Kafka E2E load with network disconnect/reconnect, 30s container pause, and broker restart.
/// </summary>
[LoadScenario("chaos.kafka.e2e")]
public sealed class ChaosKafkaE2EScenario : ILoadScenario
{
    private const int PartitionCount = 6;
    private const double DefaultChaosRateMsgPerSec = 300.0;

    public async Task<LoadRunResult> RunAsync(LoadOptions options, LoadRunContext context, CancellationToken cancellationToken)
    {
        var container = await LoadContainerHelpers.StartWithFixedPortRetryAsync(
            port => LoadContainerHelpers.BuildKafkaContainer(fixedHostPort: port),
            context,
            cancellationToken).ConfigureAwait(false);

        ServiceProvider? provider = null;
        var router = new LoadTrackerRouter();
        var runId = $"chaos-kafka-{Guid.NewGuid():N}";
        var tracker = new SoakSequenceTracker();
        router.Register(runId, tracker);

        try
        {
            var bootstrapServers = new Uri(container.GetBootstrapAddress()).Authority;
            var imageInfo = await LoadContainerHelpers.ResolveImageWithDigestAsync(
                LoadContainerHelpers.KafkaImage,
                cancellationToken).ConfigureAwait(false);

            var epName = $"chaos-kafka-e2e-{Guid.NewGuid():N}";

            var services = new ServiceCollection();
            services.AddSingleton(router);
            services.AddAsterMessaging(m =>
            {
                m.AddTransport<KafkaTransport>("kafka", t =>
                {
                    t.BootstrapServers(bootstrapServers);
                    t.DefaultPartitionCount = PartitionCount;
                    t.ConsumerGroupPrefix = $"chaos.kafka.{Guid.NewGuid():N}.";
                    LoadCapabilities.ApplyKafkaOptions(t, options);
                });
                m.AddConsumer<LoadTestConsumer>();
                m.ConfigureEndpoint<LoadTestConsumer>(e =>
                {
                    e.Name = epName;
                    e.Transport = "kafka";
                    e.ConcurrentMessageLimit = options.ConsumerConcurrency;
                });
            });

            provider = services.BuildServiceProvider();
            await LoadScenarioExecution.StartHostedServicesAsync(provider, includeOutboxDispatcher: false, cancellationToken)
                .ConfigureAwait(false);

            var publishEndpoint = provider.GetRequiredService<IPublishEndpoint>();
            var padding = LoadPayloadHelper.CreatePadding(options.PayloadBytes);

            return await ChaosLoadRunner.RunAsync(
                "chaos.kafka.e2e",
                "broker(kafka)",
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
                            PartitionKey = (seq % 64).ToString(CultureInfo.InvariantCulture),
                        },
                        ct);
                },
                injectFaultAsync: async (fault, _, ct) =>
                {
                    switch (fault)
                    {
                        case "kill-connection":
                            await ChaosDockerHelpers.KillKafkaConnectionsAsync(container, ct).ConfigureAwait(false);
                            return "docker network disconnect/connect";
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
