using Aster.LoadHarness.Reporting;
using Aster.Messaging;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.Redis;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.LoadHarness.Scenarios.Redis;

/// <summary>
/// <c>redis.e2e</c>: end-to-end Redis Streams publish to consume with configured prefetch and concurrency (§3.2).
/// </summary>
[LoadScenario("redis.e2e")]
public sealed class RedisE2EScenario : ILoadScenario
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

        ServiceProvider? provider = null;
        try
        {
            await container.StartAsync(cancellationToken).ConfigureAwait(false);
            var endpointAddress = RedisLoadHelpers.GetEndpointAddress(container);
            var imageInfo = await LoadContainerHelpers.ResolveImageWithDigestAsync(
                RedisLoadHelpers.RedisImage,
                cancellationToken).ConfigureAwait(false);

            var router = new LoadTrackerRouter();
            var epName = $"load-redis-e2e-{Guid.NewGuid():N}";

            var services = new ServiceCollection();
            services.AddSingleton(router);
            services.AddAsterMessaging(m =>
            {
                m.AddTransport<RedisTransport>("redis", t =>
                {
                    t.EndPoints(endpointAddress);
                    t.MaxMessageBytes = 4_250_000;
                });
                m.AddConsumer<LoadTestConsumer>();
                m.ConfigureEndpoint<LoadTestConsumer>(e =>
                {
                    e.Name = epName;
                    e.PrefetchCount = options.Prefetch;
                    e.ConcurrentMessageLimit = options.ConsumerConcurrency;
                });
            });

            provider = services.BuildServiceProvider();
            await LoadScenarioExecution.StartHostedServicesAsync(provider, includeOutboxDispatcher: false, cancellationToken)
                .ConfigureAwait(false);

            var padding = LoadPayloadHelper.CreatePadding(options.PayloadBytes);

            if (options.Warmup > 0)
            {
                var warmupRunId = $"warmup-{Guid.NewGuid():N}";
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
                    await warmupTracker.AllUniqueReceivedTask.WaitAsync(options.MaxDuration, cancellationToken)
                        .ConfigureAwait(false);
                }
                finally
                {
                    router.Unregister(warmupRunId);
                }
            }

            var measuredRunId = $"run-{Guid.NewGuid():N}";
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

                await Task.WhenAll(publishTask, tracker.AllUniqueReceivedTask.WaitAsync(options.MaxDuration, cancellationToken))
                    .ConfigureAwait(false);

                var delta = LoadRunContext.EndMeasurement(snapshot, options.Messages);
                var latency = tracker.GetLatencySummaryMs();

                return LoadCorrectnessTracker.EvaluateResult(
                    "redis.e2e",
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
