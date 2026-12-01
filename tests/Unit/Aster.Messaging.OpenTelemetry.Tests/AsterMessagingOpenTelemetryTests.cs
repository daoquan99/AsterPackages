using System.Collections.Concurrent;
using System.Diagnostics;
using Aster.Messaging.Persistence;
using Aster.Messaging.Persistence.EntityFrameworkCore;
using Aster.Messaging.Transport.InMemory;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using OpenTelemetry;
using OpenTelemetry.Metrics;
using OpenTelemetry.Trace;

namespace Aster.Messaging.OpenTelemetry.Tests;

[CollectionDefinition(Name, DisableParallelization = true)]
public sealed class TelemetryTestGroup
{
    public const string Name = "Telemetry";
}

[Collection(TelemetryTestGroup.Name)]
public sealed class AsterMessagingOpenTelemetryTests
{
    private const string Sentinel = "ASTER-SECRET-SENTINEL";

    [Fact]
    public void Extensions_NullBuilder_Throws()
    {
        Assert.Throws<ArgumentNullException>(() =>
            AsterMessagingTracerProviderBuilderExtensions.AddAsterMessagingInstrumentation(null!));
        Assert.Throws<ArgumentNullException>(() =>
            AsterMessagingMeterProviderBuilderExtensions.AddAsterMessagingInstrumentation(null!));
    }

    [Fact]
    public async Task OTelExtension_AddsBothSourcesAndMeters()
    {
        var activities = new ConcurrentQueue<Activity>();
        var metrics = new ConcurrentQueue<(string Name, double Value, KeyValuePair<string, object?>[] Tags)>();

        using var tracerProvider = Sdk.CreateTracerProviderBuilder()
            .AddAsterMessagingInstrumentation()
            .AddProcessor(new SimpleActivityExportProcessor(new InMemoryActivityExporter(activities)))
            .Build();

        using var meterProvider = Sdk.CreateMeterProviderBuilder()
            .AddAsterMessagingInstrumentation()
            .AddReader(new PeriodicExportingMetricReader(new InMemoryMetricExporter(metrics)))
            .Build();

        var originalActivity = new Activity("enqueue-parent").SetIdFormat(ActivityIdFormat.W3C).Start();
        var originalTraceParent = originalActivity.Id!;
        var originalTraceId = originalActivity.TraceId;
        var originalSpanId = originalActivity.SpanId;
        originalActivity.Stop();

        var consumed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var msgId = Guid.NewGuid().ToString("N");
        var outboxStore = new SingleShotOutboxStore(new ClaimedOutboxDelivery(
            DeliveryId: Guid.NewGuid(),
            LeaseToken: Guid.NewGuid(),
            AttemptCount: 1,
            TransportName: "mem",
            Destination: "publish:otel.ping/v1",
            RoutingKey: null,
            Envelope: new MessageEnvelope(
                MessageId: msgId,
                MessageType: "otel.ping",
                SchemaVersion: 1,
                ContentType: "application/json",
                CreatedAtUtc: DateTimeOffset.UtcNow,
                CorrelationId: "corr-otel-1",
                CausationId: null,
                TraceParent: originalTraceParent,
                TenantId: Sentinel,
                PartitionKey: Sentinel,
                Headers: new Dictionary<string, string> { ["x-user"] = Sentinel },
                Body: System.Text.Encoding.UTF8.GetBytes($$"""{"text":"{{Sentinel}}"}"""))));
        var cleanupStore = new FixedCleanupStore(outboxDeleted: 2, inboxDeleted: 3);

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddSingleton(consumed);
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddConsumer<PingConsumer>();
                });
                services.AddSingleton<IOutboxStore>(outboxStore);
                services.AddSingleton<IOutboxAdmin>(outboxStore);
                services.AddAsterOutboxDispatcher(o =>
                {
                    o.Enabled = false; // driven deterministically via RunOnceAsync in unit test
                    o.StatisticsInterval = TimeSpan.FromSeconds(5);
                });
                services.AddSingleton<IMessagingCleanupStore>(cleanupStore);
                services.AddAsterMessagingCleanup(o =>
                {
                    o.Enabled = false; // driven deterministically via RunOnceAsync
                });
            })
            .Build();

        await host.StartAsync();
        try
        {
            var publisher = host.Services.GetRequiredService<IPublishEndpoint>();
            await publisher.Publish(new PingMessage(Sentinel));
            await consumed.Task.WaitAsync(TimeSpan.FromSeconds(10));

            // Trigger persistence telemetry (Aster.Messaging.Persistence ActivitySource + Meter).
            var dispatcher = host.Services.GetServices<IHostedService>()
                .Single(s => s.GetType().Name == "OutboxDispatcher");
            var runDispatcher = dispatcher.GetType().GetMethod("RunOnceAsync", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
            var processed = await (Task<int>)runDispatcher.Invoke(dispatcher, [CancellationToken.None])!;
            Assert.Equal(1, processed);

            var refreshStats = dispatcher.GetType().GetMethod("RefreshStatisticsAsync", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
            await (Task)refreshStats.Invoke(dispatcher, [CancellationToken.None])!;

            var cleanup = host.Services.GetServices<IHostedService>()
                .Single(s => s.GetType().Name == "MessagingCleanupService");
            var runCleanup = cleanup.GetType().GetMethod("RunOnceAsync", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
            var deleted = await (Task<int>)runCleanup.Invoke(cleanup, [CancellationToken.None])!;
            Assert.Equal(5, deleted);

            // Trigger observable gauge refresh via StatisticsInterval test or direct Flush.
            tracerProvider.ForceFlush();
            meterProvider.ForceFlush();
        }
        finally
        {
            await host.StopAsync();
        }

        // Verify spans from BOTH sources (Aster.Messaging and Aster.Messaging.Persistence).
        var spanSources = activities.Select(a => a.Source.Name).Distinct(StringComparer.Ordinal).ToHashSet();
        Assert.Contains(AsterTelemetry.MessagingSourceName, spanSources);
        Assert.Contains(AsterTelemetry.PersistenceSourceName, spanSources);

        var outboxSpan = Assert.Single(activities, a => a.Source.Name == AsterTelemetry.PersistenceSourceName);
        Assert.Equal("outbox dispatch mem", outboxSpan.DisplayName);
        Assert.Equal(ActivityKind.Producer, outboxSpan.Kind);
        var link = Assert.Single(outboxSpan.Links);
        Assert.Equal(originalTraceId, link.Context.TraceId);
        Assert.Equal(originalSpanId, link.Context.SpanId);

        // Verify metrics from BOTH meters.
        var metricNames = metrics.Select(m => m.Name).Distinct(StringComparer.Ordinal).ToHashSet();
        Assert.Contains("messaging.client.sent.messages", metricNames);
        Assert.Contains("messaging.client.consumed.messages", metricNames);
        Assert.Contains("aster.messaging.outbox.dispatched", metricNames);
        Assert.Contains("aster.messaging.outbox.pending", metricNames);
        Assert.Contains("aster.messaging.outbox.oldest_pending_age", metricNames);
        Assert.Contains("aster.messaging.cleanup.deleted", metricNames);

        // Sentinel must never appear in any activity or metric tag.
        foreach (var activity in activities)
        {
            Assert.DoesNotContain(Sentinel, activity.DisplayName, StringComparison.Ordinal);
            foreach (var tag in activity.TagObjects)
            {
                Assert.DoesNotContain(Sentinel, tag.Value?.ToString() ?? string.Empty, StringComparison.Ordinal);
            }
        }

        foreach (var metric in metrics)
        {
            foreach (var tag in metric.Tags)
            {
                Assert.DoesNotContain(Sentinel, tag.Value?.ToString() ?? string.Empty, StringComparison.Ordinal);
            }
        }
    }

    [Fact]
    public async Task OTelExtension_TelemetryDisabled_SuppressesBothDispatcherAndEfCoreSourcesAndMeters()
    {
        var activities = new ConcurrentQueue<Activity>();
        var metrics = new ConcurrentQueue<(string Name, double Value, KeyValuePair<string, object?>[] Tags)>();

        using var tracerProvider = Sdk.CreateTracerProviderBuilder()
            .AddAsterMessagingInstrumentation()
            .AddProcessor(new SimpleActivityExportProcessor(new InMemoryActivityExporter(activities)))
            .Build();

        using var meterProvider = Sdk.CreateMeterProviderBuilder()
            .AddAsterMessagingInstrumentation()
            .AddReader(new PeriodicExportingMetricReader(new InMemoryMetricExporter(metrics)))
            .Build();

        var outboxStore = new SingleShotOutboxStore(new ClaimedOutboxDelivery(
            DeliveryId: Guid.NewGuid(),
            LeaseToken: Guid.NewGuid(),
            AttemptCount: 1,
            TransportName: "mem",
            Destination: "publish:otel.ping/v1",
            RoutingKey: null,
            Envelope: new MessageEnvelope(
                MessageId: Guid.NewGuid().ToString("N"),
                MessageType: "otel.ping",
                SchemaVersion: 1,
                ContentType: "application/json",
                CreatedAtUtc: DateTimeOffset.UtcNow,
                CorrelationId: null,
                CausationId: null,
                TraceParent: null,
                TenantId: null,
                PartitionKey: null,
                Headers: new Dictionary<string, string>(StringComparer.Ordinal),
                Body: "{}"u8.ToArray())));
        var cleanupStore = new FixedCleanupStore(outboxDeleted: 1, inboxDeleted: 1);

        using var host = Host.CreateDefaultBuilder()
            .ConfigureServices(services =>
            {
                services.AddAsterMessaging(m =>
                {
                    m.AddTransport<InMemoryTransport>("mem");
                    m.AddMessageContract<PingMessage>();
                    m.Telemetry.Enabled = false;
                });
                services.AddSingleton<IOutboxStore>(outboxStore);
                services.AddSingleton<IOutboxAdmin>(outboxStore);
                services.AddAsterOutboxDispatcher(o =>
                {
                    o.Enabled = false;
                    o.StatisticsInterval = TimeSpan.FromSeconds(5);
                });
                services.AddSingleton<IMessagingCleanupStore>(cleanupStore);
                services.AddAsterMessagingCleanup(o => o.Enabled = false);
            })
            .Build();

        await host.StartAsync();
        try
        {
            var dispatcher = host.Services.GetServices<IHostedService>()
                .Single(s => s.GetType().Name == "OutboxDispatcher");
            var runDispatcher = dispatcher.GetType().GetMethod("RunOnceAsync", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
            Assert.Equal(1, await (Task<int>)runDispatcher.Invoke(dispatcher, [CancellationToken.None])!);

            var cleanup = host.Services.GetServices<IHostedService>()
                .Single(s => s.GetType().Name == "MessagingCleanupService");
            var runCleanup = cleanup.GetType().GetMethod("RunOnceAsync", System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic)!;
            Assert.Equal(2, await (Task<int>)runCleanup.Invoke(cleanup, [CancellationToken.None])!);

            tracerProvider.ForceFlush();
            meterProvider.ForceFlush();
        }
        finally
        {
            await host.StopAsync();
        }

        Assert.DoesNotContain(activities, a => a.Source.Name == AsterTelemetry.PersistenceSourceName);
        Assert.DoesNotContain(metrics, m => m.Name.StartsWith("aster.messaging.outbox.", StringComparison.Ordinal)
            || m.Name.StartsWith("aster.messaging.cleanup.", StringComparison.Ordinal));
    }

    [AsterMessage("otel.ping", 1)]
    public sealed record PingMessage(string Text);

    private sealed class PingConsumer(TaskCompletionSource consumed) : IConsumer<PingMessage>
    {
        public Task Consume(ConsumeContext<PingMessage> context)
        {
            consumed.TrySetResult();
            return Task.CompletedTask;
        }
    }

    private sealed class SingleShotOutboxStore(ClaimedOutboxDelivery delivery) : IOutboxStore, IOutboxAdmin
    {
        private int _claimed;

        public Task<IReadOnlyList<ClaimedOutboxDelivery>> Claim(
            int batchSize,
            TimeSpan leaseDuration,
            IReadOnlyCollection<string> transportNames,
            CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<ClaimedOutboxDelivery>>(
                Interlocked.Exchange(ref _claimed, 1) == 0 ? [delivery] : []);

        public Task<bool> MarkPublished(Guid deliveryId, Guid leaseToken, CancellationToken cancellationToken = default) =>
            Task.FromResult(true);

        public Task<bool> Reschedule(Guid deliveryId, Guid leaseToken, TimeSpan delay, string error, CancellationToken cancellationToken = default) =>
            Task.FromResult(true);

        public Task<bool> MarkDeadLettered(Guid deliveryId, Guid leaseToken, string error, CancellationToken cancellationToken = default) =>
            Task.FromResult(true);

        public Task<bool> ReleaseLease(Guid deliveryId, Guid leaseToken, CancellationToken cancellationToken = default) =>
            Task.FromResult(true);

        public Task<OutboxStatistics> GetStatistics(CancellationToken cancellationToken = default) =>
            Task.FromResult(new OutboxStatistics(3, 1, 0, TimeSpan.FromSeconds(12)));

        public Task<IReadOnlyList<OutboxDeadLetteredDelivery>> GetDeadLettered(int maxCount, CancellationToken cancellationToken = default) =>
            Task.FromResult<IReadOnlyList<OutboxDeadLetteredDelivery>>([]);

        public Task<int> Replay(IReadOnlyCollection<Guid> deliveryIds, CancellationToken cancellationToken = default) =>
            Task.FromResult(0);

        public Task<bool> CancelScheduled(string messageId, CancellationToken cancellationToken = default) =>
            Task.FromResult(false);
    }

    private sealed class FixedCleanupStore(int outboxDeleted, int inboxDeleted) : IMessagingCleanupStore
    {
        private int _outboxCalls;
        private int _inboxCalls;

        public Task<int> DeletePublishedOlderThan(TimeSpan age, int batchSize, CancellationToken cancellationToken = default) =>
            Task.FromResult(Interlocked.Increment(ref _outboxCalls) == 1 ? outboxDeleted : 0);

        public Task<int> DeleteProcessedInboxOlderThan(TimeSpan age, int batchSize, CancellationToken cancellationToken = default) =>
            Task.FromResult(Interlocked.Increment(ref _inboxCalls) == 1 ? inboxDeleted : 0);
    }

    private sealed class InMemoryActivityExporter(ConcurrentQueue<Activity> activities) : BaseExporter<Activity>
    {
        public override ExportResult Export(in Batch<Activity> batch)
        {
            foreach (var activity in batch)
            {
                activities.Enqueue(activity);
            }

            return ExportResult.Success;
        }
    }

    private sealed class InMemoryMetricExporter(ConcurrentQueue<(string Name, double Value, KeyValuePair<string, object?>[] Tags)> metrics) : BaseExporter<Metric>
    {
        public override ExportResult Export(in Batch<Metric> batch)
        {
            foreach (var metric in batch)
            {
                foreach (ref readonly var point in metric.GetMetricPoints())
                {
                    var tags = new List<KeyValuePair<string, object?>>();
                    foreach (var tag in point.Tags)
                    {
                        tags.Add(tag);
                    }

                    var value = metric.MetricType switch
                    {
                        MetricType.LongSum or MetricType.LongSumNonMonotonic => point.GetSumLong(),
                        MetricType.LongGauge => point.GetGaugeLastValueLong(),
                        MetricType.DoubleSum or MetricType.DoubleSumNonMonotonic => point.GetSumDouble(),
                        MetricType.DoubleGauge => point.GetGaugeLastValueDouble(),
                        MetricType.Histogram => point.GetHistogramSum(),
                        _ => 0d,
                    };

                    metrics.Enqueue((metric.Name, value, tags.ToArray()));
                }
            }

            return ExportResult.Success;
        }
    }
}
