using System.Globalization;
using Aster.LoadHarness.Reporting;
using Aster.Messaging;
using Aster.Messaging.Transport.Kafka;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.LoadHarness.Scenarios.Kafka;

/// <summary>
/// <c>kafka.e2e</c>: end-to-end publish to consume over a 6-partition Kafka topic with <c>PartitionKey = i % 64</c> (§3.2).
/// </summary>
[LoadScenario("kafka.e2e")]
public sealed class KafkaE2EScenario : ILoadScenario
{
    private const int PartitionCount = 6;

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
            var bootstrapServers = new Uri(container.GetBootstrapAddress()).Authority;
            var imageInfo = await LoadContainerHelpers.ResolveImageWithDigestAsync(
                LoadContainerHelpers.KafkaImage,
                cancellationToken).ConfigureAwait(false);

            var router = new LoadTrackerRouter();
            var epName = $"load-kafka-e2e-{Guid.NewGuid():N}";

            var services = new ServiceCollection();
            services.AddSingleton(router);
            services.AddAsterMessaging(m =>
            {
                m.AddTransport<KafkaTransport>("kafka", t =>
                {
                    t.BootstrapServers(bootstrapServers);
                    t.DefaultPartitionCount = PartitionCount;
                    t.ConsumerGroupPrefix = $"load.e2e.{Guid.NewGuid():N}.";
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

            static string PartitionKeyFor(long seq) => (seq % 64).ToString(CultureInfo.InvariantCulture);
            var padding = LoadPayloadHelper.CreatePadding(options.PayloadBytes);

            if (options.Warmup > 0)
            {
                var warmupRunId = $"w-{Guid.NewGuid():N}";
                var warmupTracker = new LoadCorrectnessTracker(options.Warmup);
                router.Register(warmupRunId, warmupTracker);
                try
                {
                    await LoadScenarioExecution.PublishMessagesAsync(
                        provider,
                        options,
                        options.Warmup,
                        warmupRunId,
                        padding,
                        PartitionKeyFor,
                        publishLatencyTracker: null,
                        cancellationToken).ConfigureAwait(false);

                    await warmupTracker.AllUniqueReceivedTask.WaitAsync(cancellationToken).ConfigureAwait(false);
                }
                finally
                {
                    router.Unregister(warmupRunId);
                }
            }

            var measuredRunId = $"m-{Guid.NewGuid():N}";
            var tracker = new LoadCorrectnessTracker(options.Messages);
            router.Register(measuredRunId, tracker);
            try
            {
                var snapshot = LoadRunContext.BeginMeasurement();

                var publishTask = LoadScenarioExecution.PublishMessagesAsync(
                    provider,
                    options,
                    options.Messages,
                    measuredRunId,
                    padding,
                    PartitionKeyFor,
                    publishLatencyTracker: null,
                    cancellationToken);

                await Task.WhenAll(publishTask, tracker.AllUniqueReceivedTask).ConfigureAwait(false);
                var delta = LoadRunContext.EndMeasurement(snapshot, options.Messages);
                var latency = tracker.GetLatencySummaryMs();

                return LoadCorrectnessTracker.EvaluateResult(
                    "kafka.e2e",
                    1,
                    options.Messages,
                    tracker.UniqueReceived,
                    tracker.DuplicateDeliveries,
                    delta,
                    latency,
                    imageInfo);
            }
            finally
            {
                router.Unregister(measuredRunId);
            }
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
