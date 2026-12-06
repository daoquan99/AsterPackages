using System.Globalization;
using Aster.LoadHarness.Reporting;
using Aster.Messaging;
using Aster.Messaging.Transport.Redis;
using Microsoft.Extensions.DependencyInjection;

namespace Aster.LoadHarness.Scenarios.Chaos;

/// <summary>
/// <c>chaos.redis.e2e</c>: live Redis Streams E2E load with CLIENT KILL, 30s container pause, and AOF-backed restart.
/// </summary>
[LoadScenario("chaos.redis.e2e")]
public sealed class ChaosRedisE2EScenario : ILoadScenario
{
    private const double DefaultChaosRateMsgPerSec = 250.0;

    public async Task<LoadRunResult> RunAsync(LoadOptions options, LoadRunContext context, CancellationToken cancellationToken)
    {
        var container = await LoadContainerHelpers.StartWithFixedPortRetryAsync(
            port => LoadContainerHelpers.BuildRedisContainer(fixedHostPort: port, appendOnly: true),
            context,
            cancellationToken).ConfigureAwait(false);

        ServiceProvider? provider = null;
        var router = new LoadTrackerRouter();
        var runId = $"chaos-redis-{Guid.NewGuid():N}";
        var tracker = new SoakSequenceTracker();
        router.Register(runId, tracker);

        try
        {
            var endpointAddress = $"{container.Hostname}:{container.GetMappedPublicPort(6379)}";
            var imageInfo = await LoadContainerHelpers.ResolveImageWithDigestAsync(
                LoadContainerHelpers.RedisImage,
                cancellationToken).ConfigureAwait(false);

            var epName = $"chaos-redis-e2e-{Guid.NewGuid():N}";
            var prefetch = options.PrefetchSpecified ? options.Prefetch : 64;

            var services = new ServiceCollection();
            services.AddSingleton(router);
            services.AddAsterMessaging(m =>
            {
                m.AddTransport<RedisTransport>("redis", t =>
                {
                    t.EndPoints(endpointAddress);
                });
                m.AddConsumer<LoadTestConsumer>();
                m.ConfigureEndpoint<LoadTestConsumer>(e =>
                {
                    e.Name = epName;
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
                "chaos.redis.e2e",
                "broker(redis)",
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
                            await ChaosDockerHelpers.KillRedisConnectionsAsync(container, ct).ConfigureAwait(false);
                            return "redis-cli CLIENT KILL TYPE normal";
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
