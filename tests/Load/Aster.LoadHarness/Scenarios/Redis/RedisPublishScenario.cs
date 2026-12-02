using Aster.LoadHarness.Reporting;
using Aster.Messaging;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.Redis;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.LoadHarness.Scenarios.Redis;

/// <summary>
/// <c>redis.publish</c>: P producers calling Publish (or PublishBatch), followed by stream group drain verification (§3.2).
/// </summary>
[LoadScenario("redis.publish")]
public sealed class RedisPublishScenario : ILoadScenario
{
    public async Task<LoadRunResult> RunAsync(LoadOptions options, LoadRunContext context, CancellationToken cancellationToken)
    {
        LoadCapabilities.EnsurePublishModeSupported(options.PublishMode);
        if (options.PublishMode == PublishMode.Batch)
        {
            await using var probe = new RedisTransport();
            if (probe.Publisher is not ITransportBatchPublisher)
            {
                throw new NotImplementedException("Redis batch publishing requires ITransportBatchPublisher.");
            }
        }

        var container = RedisLoadHelpers.BuildRedisContainer();
        context.RegisterForDisposal(container);

        ServiceProvider? publisherProvider = null;
        RedisTransport? verifyTransport = null;

        try
        {
            await container.StartAsync(cancellationToken).ConfigureAwait(false);
            var endpointAddress = RedisLoadHelpers.GetEndpointAddress(container);
            var imageInfo = await LoadContainerHelpers.ResolveImageWithDigestAsync(
                RedisLoadHelpers.RedisImage,
                cancellationToken).ConfigureAwait(false);

            var verifyEpName = $"load-redis-pub-verify-{Guid.NewGuid():N}";
            var contractId = new MessageContractId("aster.load.message", 1);
            var verifyEndpoint = new EndpointDefinition(
                verifyEpName,
                "redis",
                [contractId],
                PrefetchCount: Math.Max(64, options.Prefetch),
                ConcurrentMessageLimit: Math.Max(4, options.ConsumerConcurrency),
                Durable: true);

            verifyTransport = new RedisTransport()
                .EndPoints(endpointAddress);
            await verifyTransport.Start("redis", cancellationToken).ConfigureAwait(false);
            await verifyTransport.Provisioner.Provision(verifyEndpoint, cancellationToken).ConfigureAwait(false);

            var services = new ServiceCollection();
            services.AddAsterMessaging(m =>
            {
                m.AddTransport<RedisTransport>("redis", t =>
                {
                    t.EndPoints(endpointAddress);
                    t.MaxMessageBytes = 4_250_000;
                });
            });

            publisherProvider = services.BuildServiceProvider();
            await LoadScenarioExecution.StartHostedServicesAsync(publisherProvider, includeOutboxDispatcher: false, cancellationToken)
                .ConfigureAwait(false);

            var padding = LoadPayloadHelper.CreatePadding(options.PayloadBytes);

            if (options.Warmup > 0)
            {
                var warmupRunId = $"warmup-{Guid.NewGuid():N}";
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

            var measuredRunId = $"run-{Guid.NewGuid():N}";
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
                "redis.publish",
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
                }

                await LoadContainerHelpers.DisposeQuietlyAsync(verifyTransport).ConfigureAwait(false);
            }

            await LoadContainerHelpers.DisposeQuietlyAsync(container).ConfigureAwait(false);
        }
    }
}
