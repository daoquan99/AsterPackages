using System.Collections.Concurrent;
using System.Globalization;
using Aster.Messaging;
using Aster.Messaging.Transport;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;

namespace Aster.LoadHarness.Reporting;

/// <summary>
/// Routes consumed <see cref="LoadTestMessage"/> instances by <c>RunId</c> to the active
/// <see cref="LoadCorrectnessTracker"/>, enabling warmup and measured runs on a single host.
/// </summary>
public sealed class LoadTrackerRouter
{
    private readonly ConcurrentDictionary<string, LoadCorrectnessTracker> _trackers = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, SoakSequenceTracker> _soakTrackers = new(StringComparer.Ordinal);

    public void Register(string runId, LoadCorrectnessTracker tracker)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(runId);
        ArgumentNullException.ThrowIfNull(tracker);
        _trackers[runId] = tracker;
    }

    public void Register(string runId, SoakSequenceTracker tracker)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(runId);
        ArgumentNullException.ThrowIfNull(tracker);
        _soakTrackers[runId] = tracker;
    }

    public void Unregister(string runId)
    {
        _trackers.TryRemove(runId, out _);
        _soakTrackers.TryRemove(runId, out _);
    }

    public bool TryRoute(LoadTestMessage message, bool recordLatency = true)
    {
        if (_trackers.TryGetValue(message.RunId, out var tracker))
        {
            if (recordLatency)
            {
                tracker.RecordDelivery(message.Sequence, message.SentTimestamp);
            }
            else
            {
                tracker.RecordArrivalOnly(message.Sequence);
            }

            return true;
        }

        if (_soakTrackers.TryGetValue(message.RunId, out var soakTracker))
        {
            if (recordLatency)
            {
                soakTracker.RecordDelivery(message.Sequence, message.SentTimestamp);
            }
            else
            {
                soakTracker.RecordArrivalOnly(message.Sequence);
            }

            return true;
        }

        return false;
    }

    public bool TryRouteCompletion(LoadTestMessage message)
    {
        if (_trackers.TryGetValue(message.RunId, out var tracker))
        {
            tracker.RecordTotalDeliveryCompletion(message.SentTimestamp);
            return true;
        }

        return false;
    }
}

/// <summary>
/// Shared ASTER consumer for load harness E2E and outbox drain scenarios.
/// </summary>
public sealed class LoadTestConsumer(LoadTrackerRouter router) : IConsumer<LoadTestMessage>
{
    public Task Consume(ConsumeContext<LoadTestMessage> context)
    {
        router.TryRoute(context.Message);
        return Task.CompletedTask;
    }
}

/// <summary>
/// Shared helpers for concurrent publishing, verification draining, and host lifecycle management.
/// </summary>
public static class LoadScenarioExecution
{
    public static async Task PublishMessagesAsync(
        IServiceProvider serviceProvider,
        LoadOptions options,
        long messageCount,
        string runId,
        string padding,
        Func<long, string?>? partitionKeySelector,
        LoadCorrectnessTracker? publishLatencyTracker,
        CancellationToken cancellationToken)
    {
        if (messageCount <= 0)
        {
            return;
        }

        if (options.PublishMode == PublishMode.Batch)
        {
            var batchEndpoint = serviceProvider.GetRequiredService<IBatchPublishEndpoint>();
            var maxBatchSize = Math.Clamp(options.BatchSize, 1, TransportBatch.MaxItems);
            var totalBatches = (messageCount + maxBatchSize - 1) / maxBatchSize;
            var workerCount = (int)Math.Min(options.Producers, totalBatches);
            long nextStart = 0;

            var workers = new Task[workerCount];
            for (var w = 0; w < workerCount; w++)
            {
                workers[w] = Task.Run(async () =>
                {
                    while (!cancellationToken.IsCancellationRequested)
                    {
                        var start = Interlocked.Add(ref nextStart, maxBatchSize) - maxBatchSize;
                        if (start >= messageCount)
                        {
                            break;
                        }

                        var count = (int)Math.Min(maxBatchSize, messageCount - start);
                        var batch = new LoadTestMessage[count];
                        for (var i = 0; i < count; i++)
                        {
                            batch[i] = LoadPayloadHelper.CreateMessage(runId, start + i, padding);
                        }

                        await batchEndpoint.PublishBatch(
                            batch,
                            m => new PublishOptions
                            {
                                MessageId = string.Create(CultureInfo.InvariantCulture, $"{m.RunId}:{m.Sequence}"),
                                PartitionKey = partitionKeySelector?.Invoke(m.Sequence),
                            },
                            cancellationToken).ConfigureAwait(false);

                        if (publishLatencyTracker is not null)
                        {
                            for (var i = 0; i < count; i++)
                            {
                                publishLatencyTracker.RecordLatencySample(batch[i].SentTimestamp);
                            }
                        }
                    }
                }, cancellationToken);
            }

            await Task.WhenAll(workers).ConfigureAwait(false);
            return;
        }

        var publishEndpoint = serviceProvider.GetRequiredService<IPublishEndpoint>();
        var singleWorkersCount = (int)Math.Min(options.Producers, messageCount);
        long nextSeq = -1;

        var singleWorkers = new Task[singleWorkersCount];
        for (var w = 0; w < singleWorkersCount; w++)
        {
            singleWorkers[w] = Task.Run(async () =>
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    var seq = Interlocked.Increment(ref nextSeq);
                    if (seq >= messageCount)
                    {
                        break;
                    }

                    var msg = LoadPayloadHelper.CreateMessage(runId, seq, padding);
                    await publishEndpoint.Publish(
                        msg,
                        new PublishOptions
                        {
                            MessageId = string.Create(CultureInfo.InvariantCulture, $"{msg.RunId}:{msg.Sequence}"),
                            PartitionKey = partitionKeySelector?.Invoke(seq),
                        },
                        cancellationToken).ConfigureAwait(false);

                    publishLatencyTracker?.RecordLatencySample(msg.SentTimestamp);
                }
            }, cancellationToken);
        }

        await Task.WhenAll(singleWorkers).ConfigureAwait(false);
    }

    public static async Task VerifyTransportDeliveryAsync(
        IMessageTransport verifyTransport,
        EndpointDefinition endpoint,
        string expectedRunId,
        long expectedMessages,
        LoadCorrectnessTracker verifyTracker,
        CancellationToken cancellationToken)
    {
        var serializer = new SystemTextJsonMessageSerializer();
        await using var consumer = verifyTransport.CreateConsumer(
            endpoint,
            (transportMessage, _) =>
            {
                var decoded = (LoadTestMessage)serializer.Deserialize(transportMessage.Envelope.Body, typeof(LoadTestMessage));
                if (string.Equals(decoded.RunId, expectedRunId, StringComparison.Ordinal))
                {
                    verifyTracker.RecordArrivalOnly(decoded.Sequence);
                }

                return Task.CompletedTask;
            });

        await consumer.Start(cancellationToken).ConfigureAwait(false);
        try
        {
            if (expectedMessages > 0)
            {
                await verifyTracker.AllUniqueReceivedTask.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
        }
        finally
        {
            try
            {
                await consumer.Stop(CancellationToken.None).ConfigureAwait(false);
            }
            catch
            {
                // Best-effort consumer shutdown during teardown/cancellation.
            }
        }
    }

    public static async Task StartHostedServicesAsync(
        IServiceProvider services,
        bool includeOutboxDispatcher,
        CancellationToken cancellationToken)
    {
        foreach (var svc in services.GetServices<IHostedService>())
        {
            if (!includeOutboxDispatcher && IsOutboxDispatcher(svc))
            {
                continue;
            }

            await svc.StartAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    public static async Task StartOutboxDispatcherAsync(IServiceProvider services, CancellationToken cancellationToken)
    {
        var dispatcher = services.GetServices<IHostedService>().Single(IsOutboxDispatcher);
        await dispatcher.StartAsync(cancellationToken).ConfigureAwait(false);
    }

    public static async Task StopHostedServicesQuietlyAsync(IServiceProvider? services)
    {
        if (services is null)
        {
            return;
        }

        var hosted = services.GetServices<IHostedService>().ToArray();
        for (var i = hosted.Length - 1; i >= 0; i--)
        {
            try
            {
                await hosted[i].StopAsync(CancellationToken.None).ConfigureAwait(false);
            }
            catch
            {
                // Best-effort stop during finally cleanup.
            }
        }
    }

    private static bool IsOutboxDispatcher(IHostedService service) =>
        string.Equals(service.GetType().FullName, LoadCapabilities.TargetNames.OutboxDispatcher, StringComparison.Ordinal);
}
