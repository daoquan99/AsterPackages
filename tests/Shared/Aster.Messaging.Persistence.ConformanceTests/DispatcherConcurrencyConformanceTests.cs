using System.Collections.Concurrent;
using Aster.Messaging;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Transport;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;

namespace Aster.Messaging.Persistence.ConformanceTests;

/// <summary>
/// Abstract provider conformance contract for end-to-end concurrent outbox dispatch without message loss (tech-design-p10 §5.6).
/// </summary>
public abstract class DispatcherConcurrencyConformanceTests
{
    [AsterMessage("conformance.dispatch-event", 1)]
    public sealed record ConformanceDispatchEvent(string Sequence);

    private sealed record ConformanceDispatchTracker(
        int ExpectedCount,
        ConcurrentBag<string> DeliveredIds,
        TaskCompletionSource AllConsumed);

    private sealed class ConformanceRecordingConsumer(ConformanceDispatchTracker tracker) : IConsumer<ConformanceDispatchEvent>
    {
        public Task Consume(ConsumeContext<ConformanceDispatchEvent> context)
        {
            tracker.DeliveredIds.Add(context.Envelope.MessageId);
            if (tracker.DeliveredIds.Count >= tracker.ExpectedCount)
            {
                tracker.AllConsumed.TrySetResult();
            }

            return Task.CompletedTask;
        }
    }

    protected abstract Task<(IOutboxStore Store, IOutboxBatchStore BatchStore)> CreateStoreAsync(
        CancellationToken cancellationToken = default);

    protected abstract Task SeedAsync(IReadOnlyList<OutboxSeed> seeds, CancellationToken cancellationToken = default);

    protected abstract Task<DeliverySnapshot?> ReadDeliveryAsync(Guid deliveryId, CancellationToken cancellationToken = default);

    [Fact]
    public async Task Dispatcher_ConcurrencyN_EndToEnd_NoLoss()
    {
        const int totalMessages = 60;
        var tracker = new ConformanceDispatchTracker(
            totalMessages,
            new ConcurrentBag<string>(),
            new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));

        var (store, _) = await CreateStoreAsync();

        var services = new ServiceCollection();
        services.AddAsterMessaging(m =>
        {
            m.AddTransport<InMemoryTransport>("mem");
            m.AddConsumer<ConformanceRecordingConsumer>();
            m.ConfigureEndpoint<ConformanceRecordingConsumer>(e =>
            {
                e.Name = "conformance-orders";
                e.ConcurrentMessageLimit = 1;
            });
        });
        services.AddSingleton(tracker);
        services.AddSingleton(store);
        services.AddAsterOutboxDispatcher(o =>
        {
            o.BatchSize = 20;
            o.MaxPublishConcurrency = 8;
            o.PollInterval = TimeSpan.FromMilliseconds(20);
        });

        await using var provider = services.BuildServiceProvider();
        var hosted = provider.GetServices<IHostedService>().ToArray();

        var keys = new[] { "pk-0", "pk-1", "pk-2", null };
        var seeds = Enumerable.Range(0, totalMessages)
            .Select(i => new OutboxSeed
            {
                MessageId = $"disp-{i:D3}-{Guid.NewGuid():N}",
                MessageType = "conformance.dispatch-event",
                SchemaVersion = 1,
                ContentType = "application/json",
                Payload = $$"""{"sequence":"{{i}}"}""",
                TransportName = "mem",
                Destination = "publish:conformance.dispatch-event/v1",
                PartitionKey = keys[i % keys.Length],
                NextAttemptAtUtc = DateTime.UtcNow.AddSeconds(-5),
            })
            .ToArray();

        await SeedAsync(seeds);

        foreach (var h in hosted)
        {
            await h.StartAsync(CancellationToken.None);
        }

        try
        {
            await tracker.AllConsumed.Task.WaitAsync(TimeSpan.FromSeconds(20));

            var deadline = DateTime.UtcNow + TimeSpan.FromSeconds(15);
            while (true)
            {
                var allPublished = true;
                foreach (var seed in seeds)
                {
                    var snap = await ReadDeliveryAsync(seed.DeliveryId);
                    if (snap is null || snap.Status != OutboxDeliveryStatus.Published)
                    {
                        allPublished = false;
                        break;
                    }
                }

                if (allPublished)
                {
                    break;
                }

                if (DateTime.UtcNow >= deadline)
                {
                    throw new TimeoutException("Timed out waiting for all outbox deliveries to transition to Published.");
                }

                await Task.Delay(25);
            }

            Assert.Equal(totalMessages, tracker.DeliveredIds.Distinct(StringComparer.Ordinal).Count());
            Assert.Equal(totalMessages, tracker.DeliveredIds.Count);
        }
        finally
        {
            foreach (var h in hosted.Reverse())
            {
                await h.StopAsync(CancellationToken.None);
            }
        }
    }
}
