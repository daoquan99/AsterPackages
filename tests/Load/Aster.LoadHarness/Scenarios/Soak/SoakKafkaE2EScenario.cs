using System.Globalization;
using Aster.LoadHarness.Reporting;
using Aster.Messaging;
using Aster.Messaging.Transport.Kafka;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.LoadHarness.Scenarios.Soak;

/// <summary>
/// <c>soak.kafka.e2e</c>: long-duration (~50% max throughput) Kafka E2E soak test with per-minute RSS/GC/handle/TCP leak checks.
/// </summary>
[LoadScenario("soak.kafka.e2e")]
public sealed class SoakKafkaE2EScenario : ILoadScenario
{
    private const int PartitionCount = 6;
    private const double DefaultTargetRateMsgPerSec = 20_000.0;

    public async Task<LoadRunResult> RunAsync(LoadOptions options, LoadRunContext context, CancellationToken cancellationToken)
    {
        LoadCapabilities.EnsurePublishModeSupported(
            options.PublishMode,
            requireNativeKafkaBatch: options.PublishMode == PublishMode.Batch);
        LoadCapabilities.EnsureKafkaTuningSupported(options);

        var container = LoadContainerHelpers.BuildKafkaContainer();
        context.RegisterForDisposal(container);

        ServiceProvider? provider = null;
        try
        {
            await container.StartAsync(cancellationToken).ConfigureAwait(false);
            var bootstrapUri = new Uri(container.GetBootstrapAddress());
            var bootstrapServers = bootstrapUri.Authority;
            var imageInfo = await LoadContainerHelpers.ResolveImageWithDigestAsync(
                LoadContainerHelpers.KafkaImage,
                cancellationToken).ConfigureAwait(false);

            var effectiveOptions = options;
            if (!options.KafkaLingerMs.HasValue && options.KafkaCompression == KafkaCompressionMode.None)
            {
                effectiveOptions = options with
                {
                    KafkaLingerMs = 5,
                    KafkaCompression = KafkaCompressionMode.Lz4,
                };
            }

            var router = new LoadTrackerRouter();
            var epName = $"soak-kafka-e2e-{Guid.NewGuid():N}";

            var services = new ServiceCollection();
            services.AddSingleton(router);
            services.AddAsterMessaging(m =>
            {
                m.AddTransport<KafkaTransport>("kafka", t =>
                {
                    t.BootstrapServers(bootstrapServers);
                    t.DefaultPartitionCount = PartitionCount;
                    t.ConsumerGroupPrefix = $"soak.e2e.{Guid.NewGuid():N}.";
                    LoadCapabilities.ApplyKafkaOptions(t, effectiveOptions);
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

            static string PartitionKeyFor(long seq) => (seq % 64).ToString(CultureInfo.InvariantCulture);

            return await SoakSharedRunner.RunBrokerSoakAsync(
                "soak.kafka.e2e",
                options,
                context,
                DefaultTargetRateMsgPerSec,
                provider,
                router,
                [bootstrapUri.Port],
                rabbitManagementHost: null,
                rabbitManagementPort: null,
                imageInfo,
                PartitionKeyFor,
                cancellationToken).ConfigureAwait(false);
        }
        finally
        {
            await LoadScenarioExecution.StopHostedServicesQuietlyAsync(provider).ConfigureAwait(false);
            if (provider is not null)
            {
                await LoadContainerHelpers.DisposeQuietlyAsync(provider).ConfigureAwait(false);
            }

            await LoadContainerHelpers.DisposeQuietlyAsync(container).ConfigureAwait(false);
        }
    }
}
