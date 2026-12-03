using Aster.LoadHarness.Reporting;
using Aster.Messaging;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.RabbitMQ;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.LoadHarness.Scenarios.RabbitMq;

/// <summary>
/// <c>rabbitmq.publish</c>: P producers calling Publish (or PublishBatch), followed by broker queue drain verification (ADR-025, §3.2).
/// </summary>
[LoadScenario("rabbitmq.publish")]
public sealed class RabbitMqPublishScenario : ILoadScenario
{
    public async Task<LoadRunResult> RunAsync(LoadOptions options, LoadRunContext context, CancellationToken cancellationToken)
    {
        LoadCapabilities.EnsurePublishModeSupported(
            options.PublishMode,
            requireNativeRabbitMqBatch: options.PublishMode == PublishMode.Batch);

        var container = LoadContainerHelpers.BuildRabbitMqContainer();
        context.RegisterForDisposal(container);

        ServiceProvider? publisherProvider = null;
        RabbitMqTransport? verifyTransport = null;

        try
        {
            await container.StartAsync(cancellationToken).ConfigureAwait(false);
            var uri = container.GetConnectionString();
            var imageInfo = await LoadContainerHelpers.ResolveImageWithDigestAsync(
                LoadContainerHelpers.RabbitMqImage,
                cancellationToken).ConfigureAwait(false);

            var verifyEpName = $"load-rmq-pub-verify-{Guid.NewGuid():N}";
            var contractId = new MessageContractId("aster.load.message", 1);
            var verifyEndpoint = new EndpointDefinition(
                verifyEpName,
                "rmq",
                [contractId],
                PrefetchCount: options.Prefetch,
                ConcurrentMessageLimit: options.ConsumerConcurrency,
                Durable: true);

            // Provision the verification queue before publishing so all published messages are retained on the broker.
            verifyTransport = new RabbitMqTransport().ConnectionString(uri);
            await verifyTransport.Start("rmq", cancellationToken).ConfigureAwait(false);
            await verifyTransport.Provisioner.Provision(verifyEndpoint, cancellationToken).ConfigureAwait(false);

            var services = new ServiceCollection();
            services.AddAsterMessaging(m =>
            {
                m.AddTransport<RabbitMqTransport>("rmq", t =>
                {
                    t.ConnectionString(uri);
                    t.PublisherConfirms = true;
                    if (options.RabbitPublisherChannels is { } pubChannels)
                    {
                        t.PublisherChannelCount = pubChannels;
                    }
                });
                m.AddMessageContract<LoadTestMessage>();
            });

            publisherProvider = services.BuildServiceProvider();
            await LoadScenarioExecution.StartHostedServicesAsync(publisherProvider, includeOutboxDispatcher: false, cancellationToken)
                .ConfigureAwait(false);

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
                    partitionKeySelector: null,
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
                partitionKeySelector: null,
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
                "rabbitmq.publish",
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
