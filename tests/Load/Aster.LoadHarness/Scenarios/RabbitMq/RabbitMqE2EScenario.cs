using Aster.LoadHarness.Reporting;
using Aster.Messaging;
using Aster.Messaging.Transport.RabbitMQ;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.LoadHarness.Scenarios.RabbitMq;

/// <summary>
/// <c>rabbitmq.e2e</c>: end-to-end publish to consume with configured prefetch and consumer concurrency (§3.2).
/// </summary>
[LoadScenario("rabbitmq.e2e")]
public sealed class RabbitMqE2EScenario : ILoadScenario
{
    public async Task<LoadRunResult> RunAsync(LoadOptions options, LoadRunContext context, CancellationToken cancellationToken)
    {
        LoadCapabilities.EnsurePublishModeSupported(
            options.PublishMode,
            requireNativeRabbitMqBatch: options.PublishMode == PublishMode.Batch);

        var container = LoadContainerHelpers.BuildRabbitMqContainer();
        context.RegisterForDisposal(container);

        ServiceProvider? provider = null;
        try
        {
            await container.StartAsync(cancellationToken).ConfigureAwait(false);
            var uri = container.GetConnectionString();
            var imageInfo = await LoadContainerHelpers.ResolveImageWithDigestAsync(
                LoadContainerHelpers.RabbitMqImage,
                cancellationToken).ConfigureAwait(false);

            var router = new LoadTrackerRouter();
            var epName = $"load-rmq-e2e-{Guid.NewGuid():N}";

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
                    if (options.RabbitPrefetchBudgetBytes is { } budgetBytes)
                    {
                        t.ConsumerPrefetchMemoryBudgetBytes = budgetBytes == 0 ? null : budgetBytes;
                    }
                    if (options.RabbitMaxMessageBytes is { } maxMsgBytes)
                    {
                        t.MaxMessageSizeBytes = maxMsgBytes;
                    }
                });
                m.AddConsumer<LoadTestConsumer>();
                m.ConfigureEndpoint<LoadTestConsumer>(e =>
                {
                    e.Name = epName;
                    e.Transport = "rmq";
                    e.PrefetchCount = options.RabbitAutoPrefetch ? null : options.Prefetch;
                    e.ConcurrentMessageLimit = options.ConsumerConcurrency;
                });
            });

            provider = services.BuildServiceProvider();
            await LoadScenarioExecution.StartHostedServicesAsync(provider, includeOutboxDispatcher: false, cancellationToken)
                .ConfigureAwait(false);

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
                        partitionKeySelector: null,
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
                    partitionKeySelector: null,
                    publishLatencyTracker: null,
                    cancellationToken);

                await Task.WhenAll(publishTask, tracker.AllUniqueReceivedTask).ConfigureAwait(false);
                var delta = LoadRunContext.EndMeasurement(snapshot, options.Messages);
                var latency = tracker.GetLatencySummaryMs();

                return LoadCorrectnessTracker.EvaluateResult(
                    "rabbitmq.e2e",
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
