using Aster.LoadHarness.Reporting;
using Aster.Messaging;
using Aster.Messaging.Transport.RabbitMQ;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.LoadHarness.Scenarios.Soak;

/// <summary>
/// <c>soak.rabbitmq.e2e</c>: long-duration (~50% max throughput) RabbitMQ E2E soak test with per-minute RSS/GC/handle/channel leak checks.
/// </summary>
[LoadScenario("soak.rabbitmq.e2e")]
public sealed class SoakRabbitMqE2EScenario : ILoadScenario
{
    private const double DefaultTargetRateMsgPerSec = 10_000.0;

    public async Task<LoadRunResult> RunAsync(LoadOptions options, LoadRunContext context, CancellationToken cancellationToken)
    {
        LoadCapabilities.EnsurePublishModeSupported(
            options.PublishMode,
            requireNativeRabbitMqBatch: options.PublishMode == PublishMode.Batch);

        var container = LoadContainerHelpers.BuildRabbitMqContainer(exposeManagement: true);
        context.RegisterForDisposal(container);

        ServiceProvider? provider = null;
        try
        {
            await container.StartAsync(cancellationToken).ConfigureAwait(false);
            var uri = container.GetConnectionString();
            var amqpPort = container.GetMappedPublicPort(5672);
            var mgmtPort = container.GetMappedPublicPort(15672);
            var imageInfo = await LoadContainerHelpers.ResolveImageWithDigestAsync(
                LoadContainerHelpers.RabbitMqImage,
                cancellationToken).ConfigureAwait(false);

            var router = new LoadTrackerRouter();
            var epName = $"soak-rmq-e2e-{Guid.NewGuid():N}";
            var prefetch = options.PrefetchSpecified ? options.Prefetch : 1024;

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

            return await SoakSharedRunner.RunBrokerSoakAsync(
                "soak.rabbitmq.e2e",
                options,
                context,
                DefaultTargetRateMsgPerSec,
                provider,
                router,
                [amqpPort],
                container.Hostname,
                mgmtPort,
                imageInfo,
                partitionKeySelector: null,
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
