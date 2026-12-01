using System.Globalization;
using Aster.LoadHarness.Reporting;
using Aster.Messaging;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.Kafka;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.LoadHarness.Scenarios.Kafka;

/// <summary>
/// <c>kafka.publish</c>: P producers calling Publish (or PublishBatch) to a 6-partition topic with <c>PartitionKey = i % 64</c> (§3.2).
/// </summary>
[LoadScenario("kafka.publish")]
public sealed class KafkaPublishScenario : ILoadScenario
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

        ServiceProvider? publisherProvider = null;
        KafkaTransport? verifyTransport = null;

        try
        {
            await container.StartAsync(cancellationToken).ConfigureAwait(false);
            var bootstrapServers = new Uri(container.GetBootstrapAddress()).Authority;
            var imageInfo = await LoadContainerHelpers.ResolveImageWithDigestAsync(
                LoadContainerHelpers.KafkaImage,
                cancellationToken).ConfigureAwait(false);

            var verifyEpName = $"load-kafka-pub-verify-{Guid.NewGuid():N}";
            var contractId = new MessageContractId("aster.load.message", 1);
            var verifyEndpoint = new EndpointDefinition(
                verifyEpName,
                "kafka",
                [contractId],
                PrefetchCount: null,
                ConcurrentMessageLimit: options.ConsumerConcurrency,
                Durable: true);

            verifyTransport = new KafkaTransport().BootstrapServers(bootstrapServers);
            verifyTransport.DefaultPartitionCount = PartitionCount;
            verifyTransport.ConsumerGroupPrefix = $"load.verify.{Guid.NewGuid():N}.";
            await verifyTransport.Start("kafka", cancellationToken).ConfigureAwait(false);
            await verifyTransport.Provisioner.Provision(verifyEndpoint, cancellationToken).ConfigureAwait(false);

            var services = new ServiceCollection();
            services.AddAsterMessaging(m =>
            {
                m.AddTransport<KafkaTransport>("kafka", t =>
                {
                    t.BootstrapServers(bootstrapServers);
                    t.DefaultPartitionCount = PartitionCount;
                    t.ConsumerGroupPrefix = $"load.pub.{Guid.NewGuid():N}.";
                    LoadCapabilities.ApplyKafkaOptions(t, options);
                });
                m.AddMessageContract<LoadTestMessage>();
            });

            publisherProvider = services.BuildServiceProvider();
            await LoadScenarioExecution.StartHostedServicesAsync(publisherProvider, includeOutboxDispatcher: false, cancellationToken)
                .ConfigureAwait(false);

            static string PartitionKeyFor(long seq) => (seq % 64).ToString(CultureInfo.InvariantCulture);
            var padding = LoadPayloadHelper.CreatePadding(options.PayloadBytes);

            if (options.Warmup > 0)
            {
                var warmupRunId = $"w-{Guid.NewGuid():N}";
                await LoadScenarioExecution.PublishMessagesAsync(
                    publisherProvider,
                    options,
                    options.Warmup,
                    warmupRunId,
                    padding,
                    PartitionKeyFor,
                    publishLatencyTracker: null,
                    cancellationToken).ConfigureAwait(false);
            }

            var measuredRunId = $"m-{Guid.NewGuid():N}";
            var tracker = new LoadCorrectnessTracker(options.Messages);
            var snapshot = LoadRunContext.BeginMeasurement();

            await LoadScenarioExecution.PublishMessagesAsync(
                publisherProvider,
                options,
                options.Messages,
                measuredRunId,
                padding,
                PartitionKeyFor,
                publishLatencyTracker: tracker,
                cancellationToken).ConfigureAwait(false);

            var delta = LoadRunContext.EndMeasurement(snapshot, options.Messages);
            var latency = tracker.GetLatencySummaryMs();

            await LoadScenarioExecution.VerifyTransportDeliveryAsync(
                verifyTransport,
                verifyEndpoint,
                measuredRunId,
                options.Messages,
                tracker,
                cancellationToken).ConfigureAwait(false);

            return LoadCorrectnessTracker.EvaluateResult(
                "kafka.publish",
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
            await LoadScenarioExecution.StopHostedServicesQuietlyAsync(publisherProvider).ConfigureAwait(false);
            if (publisherProvider is not null)
            {
                await LoadContainerHelpers.DisposeQuietlyAsync(publisherProvider).ConfigureAwait(false);
            }

            if (verifyTransport is not null)
            {
                try
                {
                    await verifyTransport.Stop(CancellationToken.None).ConfigureAwait(false);
                }
                catch
                {
                    // Best-effort stop during cleanup.
                }

                await LoadContainerHelpers.DisposeQuietlyAsync(verifyTransport).ConfigureAwait(false);
            }

            await LoadContainerHelpers.DisposeQuietlyAsync(container).ConfigureAwait(false);
        }
    }
}
